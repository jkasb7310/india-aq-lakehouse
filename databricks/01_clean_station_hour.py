# Databricks notebook source
# MAGIC %md
# MAGIC # India Air Quality: bronze to silver with data quality rules
# MAGIC Runs on Databricks Free Edition (serverless). Medallion layout in Unity Catalog:
# MAGIC - **bronze**: raw CSVs loaded as Delta tables, untouched
# MAGIC - **silver**: cleaned hourly readings after 6 data quality rules
# MAGIC - **quarantine**: rows rejected, with the reason
# MAGIC - **dq_report**: one row per run with every rule's count
# MAGIC
# MAGIC Run cell 1 first, upload `station_hour.csv` and `stations.csv` into the `raw` volume it creates, then Run all.

# COMMAND ----------

# Cell 1: Unity Catalog schema and a volume for the raw files
CATALOG, SCHEMA = "workspace", "aq"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
EXPORT = f"{RAW}/export_for_bigquery"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"
print("Upload the two CSVs to:", RAW)

# COMMAND ----------

# Cell 2: bronze, raw CSVs as Delta tables with an explicit schema
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark.conf.set("spark.sql.session.timeZone", "UTC")  # keep CPCB's Indian wall clock unchanged

POLLUTANTS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2",
              "O3", "Benzene", "Toluene", "Xylene"]
CEILING = {p: 500.0 for p in POLLUTANTS}
CEILING.update({"PM2.5": 1000.0, "PM10": 1000.0})
safe = lambda c: c.lower().replace(".", "_")

schema = StructType(
    [StructField("StationId", StringType()), StructField("Datetime", StringType())]
    + [StructField(p, DoubleType()) for p in POLLUTANTS]
    + [StructField("AQI", DoubleType()), StructField("AQI_Bucket", StringType())]
)
bronze = spark.read.csv(f"{RAW}/station_hour.csv", header=True, schema=schema)
bronze = bronze.toDF(*[safe(c) for c in bronze.columns])  # Delta-safe column names
bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("bronze_station_hour"))

(spark.read.csv(f"{RAW}/stations.csv", header=True)
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("bronze_stations")))
print("bronze rows:", spark.table(T("bronze_station_hour")).count())

# COMMAND ----------

# Cell 3: silver, apply the 6 data quality rules
P = [safe(p) for p in POLLUTANTS]
CEIL = {safe(k): v for k, v in CEILING.items()}

df = spark.table(T("bronze_station_hour")).withColumn(
    "reading_ts_ist", F.to_timestamp("datetime", "yyyy-MM-dd HH:mm:ss"))
stations = spark.table(T("bronze_stations")).select(
    F.col("StationId").alias("stationid"), "StationName", "City", "State")
df = df.join(F.broadcast(stations), "stationid", "left")

w = Window.partitionBy("stationid", "reading_ts_ist").orderBy(F.lit(1))
df = df.withColumn(
    "quarantine_reason",
    F.when(F.coalesce(*[F.col(p) for p in P]).isNull(), "all_pollutants_null")     # R1
     .when(F.col("City").isNull(), "orphan_station")                                # R2
     .when(F.row_number().over(w) > 1, "duplicate_reading"))                        # R3

(df.filter(F.col("quarantine_reason").isNotNull())
   .select(F.col("stationid").alias("station_id"), "reading_ts_ist", "quarantine_reason")
   .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("quarantine_station_hour")))

good = df.filter(F.col("quarantine_reason").isNull())
good = good.withColumn("dq_aqi_fixed", F.coalesce(F.col("aqi") > 500, F.lit(False)))     # R4
good = good.withColumn("aqi", F.when(F.col("dq_aqi_fixed"), None).otherwise(F.col("aqi")))
sat = []
for p in P:                                                                               # R5
    good = good.withColumn(f"sat_{p}", F.coalesce(F.col(p) >= CEIL[p], F.lit(False)))
    good = good.withColumn(p, F.when(F.col(f"sat_{p}"), None).otherwise(F.col(p)))
    sat.append(F.col(f"sat_{p}").cast("int"))
bucket = (F.when(F.col("aqi").isNull(), None).when(F.col("aqi") <= 50, "Good")           # R6
          .when(F.col("aqi") <= 100, "Satisfactory").when(F.col("aqi") <= 200, "Moderate")
          .when(F.col("aqi") <= 300, "Poor").when(F.col("aqi") <= 400, "Very Poor")
          .otherwise("Severe"))
good = (good.withColumn("dq_bucket_mismatch",
                        F.coalesce(F.col("aqi_bucket") != bucket, F.lit(False)))
            .withColumn("aqi_bucket", bucket)
            .withColumn("dq_saturated_count", sum(sat)))

(good.select(
    F.col("stationid").alias("station_id"), F.col("StationName").alias("station_name"),
    F.col("City").alias("city"), F.col("State").alias("state"), "reading_ts_ist",
    *P, "aqi", "aqi_bucket", "dq_aqi_fixed", "dq_saturated_count", "dq_bucket_mismatch")
 .write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(T("silver_station_hour")))
# Liquid clustering so city and station filters skip files, then compact
spark.sql(f"ALTER TABLE {T('silver_station_hour')} CLUSTER BY (city, station_id)")
spark.sql(f"OPTIMIZE {T('silver_station_hour')}")

# COMMAND ----------

# Cell 4: data quality report and row reconciliation (fails the run on any leak)
import json
bronze_n = spark.table(T("bronze_station_hour")).count()
silver = spark.table(T("silver_station_hour"))
q = {r["quarantine_reason"]: r["count"] for r in
     spark.table(T("quarantine_station_hour")).groupBy("quarantine_reason").count().collect()}
fix = silver.agg(F.count("*").alias("n"),
                 F.sum(F.col("dq_aqi_fixed").cast("int")).alias("r4"),
                 F.sum("dq_saturated_count").alias("r5"),
                 F.sum(F.col("dq_bucket_mismatch").cast("int")).alias("r6")).first()
report = {
    "input_rows": bronze_n, "curated_rows": fix["n"], "quarantined_rows": sum(q.values()),
    "R1_all_pollutants_null": q.get("all_pollutants_null", 0),
    "R2_orphan_station": q.get("orphan_station", 0),
    "R3_duplicate_reading": q.get("duplicate_reading", 0),
    "R4_aqi_out_of_scale_fixed": fix["r4"] or 0,
    "R5_sensor_saturated_values_nulled": fix["r5"] or 0,
    "R6_bucket_mismatch_recomputed": fix["r6"] or 0,
}
assert report["input_rows"] == report["curated_rows"] + report["quarantined_rows"], "row count leak"
(spark.createDataFrame([report]).withColumn("run_ts", F.current_timestamp())
 .write.mode("append").option("mergeSchema", "true").saveAsTable(T("dq_report")))
print(json.dumps(report, indent=2))

# COMMAND ----------

# Cell 5: export silver as one Parquet file for the BigQuery load
# Timestamp sent as a string so BigQuery reads it as DATETIME without timezone surprises
(silver.withColumn("reading_ts_ist", F.date_format("reading_ts_ist", "yyyy-MM-dd HH:mm:ss"))
 .coalesce(1).write.mode("overwrite").parquet(EXPORT))
files = [f.path for f in dbutils.fs.ls(EXPORT) if f.path.endswith(".parquet")]
print("Download this file from Catalog > workspace > aq > raw > export_for_bigquery:")
print(files)
