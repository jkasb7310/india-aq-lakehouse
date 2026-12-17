"""
PySpark batch job: clean CPCB hourly station data and apply data quality rules.

Runs the same way locally and on Dataproc Serverless:
  spark-submit src/clean_station_hour.py <input_dir> <output_dir>
  input_dir  holds station_hour.csv and stations.csv (local path or gs://)
  output_dir receives curated/, quarantine/ and dq_report/ (local path or gs://)

Data quality rules (each row is checked against every rule):
  R1 all_pollutants_null   every pollutant reading is empty        -> quarantine row
  R2 orphan_station        StationId missing from the station list -> quarantine row
  R3 duplicate_reading     same station and hour seen twice        -> keep first, quarantine rest
  R4 aqi_out_of_scale      AQI above 500 (CPCB scale tops at 500)  -> set AQI to null, keep row
  R5 sensor_saturated      reading sits exactly at the instrument
                           ceiling (PM 1000, gases 500)            -> set value to null, keep row
  R6 bucket_mismatch       AQI_Bucket disagrees with CPCB bands    -> recompute bucket, keep row
"""
import json
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

POLLUTANTS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2",
              "O3", "Benzene", "Toluene", "Xylene"]
CEILING = {p: 500.0 for p in POLLUTANTS}
CEILING.update({"PM2.5": 1000.0, "PM10": 1000.0})


def safe(name: str) -> str:
    """Column names BigQuery accepts (no dots)."""
    return name.lower().replace(".", "_")


def cpcb_bucket(aqi_col):
    return (F.when(aqi_col.isNull(), None)
            .when(aqi_col <= 50, "Good")
            .when(aqi_col <= 100, "Satisfactory")
            .when(aqi_col <= 200, "Moderate")
            .when(aqi_col <= 300, "Poor")
            .when(aqi_col <= 400, "Very Poor")
            .otherwise("Severe"))


def main(input_dir: str, output_dir: str) -> None:
    spark = (SparkSession.builder.appName("aq-clean-station-hour")
             # CPCB timestamps are Indian local time; keep the wall clock as is
             .config("spark.sql.session.timeZone", "UTC")
             # BigQuery-friendly timestamp encoding
             .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
             .getOrCreate())

    schema = StructType(
        [StructField("StationId", StringType()), StructField("Datetime", StringType())]
        + [StructField(p, DoubleType()) for p in POLLUTANTS]
        + [StructField("AQI", DoubleType()), StructField("AQI_Bucket", StringType())]
    )
    raw = spark.read.csv(f"{input_dir}/station_hour.csv", header=True, schema=schema)
    stations = (spark.read.csv(f"{input_dir}/stations.csv", header=True)
                .select("StationId", "StationName", "City", "State"))

    df = raw.withColumn("reading_ts", F.to_timestamp("Datetime", "yyyy-MM-dd HH:mm:ss"))
    total = df.count()

    # R1, R2, R3: row-level rules that send rows to quarantine
    df = df.join(F.broadcast(stations), "StationId", "left")
    w = Window.partitionBy("StationId", "reading_ts").orderBy(F.lit(1))
    df = (df
          .withColumn("r1_all_null", F.coalesce(*[F.col(f"`{p}`") for p in POLLUTANTS]).isNull())
          .withColumn("r2_orphan", F.col("City").isNull())
          .withColumn("r3_dupe", F.row_number().over(w) > 1))
    df = df.withColumn(
        "quarantine_reason",
        F.when(F.col("r1_all_null"), "all_pollutants_null")
         .when(F.col("r2_orphan"), "orphan_station")
         .when(F.col("r3_dupe"), "duplicate_reading"))
    df = df.cache()

    # R4, R5, R6: value-level rules that fix values and keep the row
    good = df.filter(F.col("quarantine_reason").isNull())
    good = good.withColumn("r4_aqi_out_of_scale", F.col("AQI") > 500)
    saturated_flags = []
    for p in POLLUTANTS:
        flag = f"sat_{safe(p)}"
        good = good.withColumn(flag, F.col(f"`{p}`") >= CEILING[p])
        good = good.withColumn(p, F.when(F.col(flag), None).otherwise(F.col(f"`{p}`")))
        saturated_flags.append(flag)
    good = good.withColumn("AQI", F.when(F.col("r4_aqi_out_of_scale"), None).otherwise(F.col("AQI")))
    good = good.withColumn("aqi_bucket_clean", cpcb_bucket(F.col("AQI")))
    good = good.withColumn(
        "r6_bucket_mismatch",
        F.col("AQI_Bucket").isNotNull() & F.col("aqi_bucket_clean").isNotNull()
        & (F.col("AQI_Bucket") != F.col("aqi_bucket_clean")))
    good = good.withColumn("dq_saturated_count",
                           sum(F.coalesce(F.col(f), F.lit(False)).cast("int") for f in saturated_flags))
    good = good.cache()

    curated = good.select(
        F.col("StationId").alias("station_id"),
        F.col("StationName").alias("station_name"),
        F.col("City").alias("city"),
        F.col("State").alias("state"),
        F.col("reading_ts").alias("reading_ts_ist"),
        *[F.col(f"`{p}`").alias(safe(p)) for p in POLLUTANTS],
        F.col("AQI").alias("aqi"),
        F.col("aqi_bucket_clean").alias("aqi_bucket"),
        F.coalesce(F.col("r4_aqi_out_of_scale"), F.lit(False)).alias("dq_aqi_fixed"),
        "dq_saturated_count",
        F.year("reading_ts").alias("year"),
    )
    (curated.repartition("year").write.mode("overwrite")
     .partitionBy("year").parquet(f"{output_dir}/curated/station_hour"))

    quarantine = (df.filter(F.col("quarantine_reason").isNotNull())
                  .select(F.col("StationId").alias("station_id"),
                          F.col("reading_ts").alias("reading_ts_ist"), "quarantine_reason"))
    quarantine.write.mode("overwrite").parquet(f"{output_dir}/quarantine/station_hour")

    q_counts = {r["quarantine_reason"]: r["count"]
                for r in quarantine.groupBy("quarantine_reason").count().collect()}
    fix = good.agg(
        F.sum(F.col("r4_aqi_out_of_scale").cast("int")).alias("aqi_out_of_scale"),
        F.sum("dq_saturated_count").alias("sensor_saturated_values"),
        F.sum(F.col("r6_bucket_mismatch").cast("int")).alias("bucket_mismatch"),
        F.count("*").alias("curated_rows"),
    ).collect()[0].asDict()

    report = {
        "input_rows": total,
        "curated_rows": fix["curated_rows"],
        "quarantined_rows": sum(q_counts.values()),
        "R1_all_pollutants_null": q_counts.get("all_pollutants_null", 0),
        "R2_orphan_station": q_counts.get("orphan_station", 0),
        "R3_duplicate_reading": q_counts.get("duplicate_reading", 0),
        "R4_aqi_out_of_scale_fixed": fix["aqi_out_of_scale"] or 0,
        "R5_sensor_saturated_values_nulled": fix["sensor_saturated_values"] or 0,
        "R6_bucket_mismatch_recomputed": fix["bucket_mismatch"] or 0,
    }
    assert report["input_rows"] == report["curated_rows"] + report["quarantined_rows"], "row count leak"
    spark.createDataFrame([(json.dumps(report),)], ["report"]).coalesce(1) \
        .write.mode("overwrite").text(f"{output_dir}/dq_report")
    print("DQ_REPORT " + json.dumps(report, indent=2))
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
