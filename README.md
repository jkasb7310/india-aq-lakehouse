# India Air Quality Lakehouse on GCP

A batch data pipeline that turns 2.59 million raw hourly air quality readings from India's Central Pollution Control Board (CPCB) into clean, tested, analytics-ready tables in BigQuery.

It runs at zero cost: Spark on **Databricks Free Edition** (Delta Lake, Unity Catalog, medallion layers) and analytics on the **BigQuery sandbox** with **dbt**. A paid path on Dataproc Serverless and Cloud Composer is included too.

```mermaid
flowchart LR
    A[CPCB hourly CSVs<br/>2.59M rows, 110 stations] --> B[Unity Catalog volume]
    B --> C[bronze Delta tables<br/>raw, untouched]
    C --> D[PySpark: 6 DQ rules]
    D --> E[silver Delta table<br/>liquid clustered by city]
    D --> F[quarantine table<br/>+ dq_report table]
    E --> G[Parquet export]
    G --> H[BigQuery aq_raw.station_hour<br/>clustered by city, station]
    H --> I[dbt: 4 models + 11 data tests<br/>aq_analytics]
```

## Verified run (Dec 2026)

| Stage | Platform | Result |
| --- | --- | --- |
| Bronze, silver, quarantine, DQ report | Databricks Free Edition (serverless) | 2,589,083 in, 2,319,535 curated, 269,548 quarantined; reconciliation passed |
| Load + dbt build | BigQuery sandbox (asia-south1) | 15 of 15 passed (4 models, 11 data tests) in 13 s |
| Marts | BigQuery | 28,108 city-days, 911 city-months, 26 cities |

## Data

[Air Quality Data in India (2015 to 2020)](https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india), compiled from CPCB's public monitoring data. The pipeline uses `station_hour.csv` (hourly readings) and `stations.csv` (station to city mapping).

| Fact | Value |
| --- | --- |
| Raw hourly rows | 2,589,083 |
| Stations with data | 110 (of 230 listed) |
| Cities / states | 26 / 21 |
| Time span | Jan 2015 to Jul 2020 |
| Most incomplete column | Xylene, 80.1% missing |

## Data quality rules (PySpark job)

Every row is checked against 6 rules. Rows that cannot be used go to a quarantine table with a reason; fixable values are corrected and flagged. The job fails if `input rows != curated rows + quarantined rows`, so no row can silently disappear.

| Rule | What it catches | Action | Rows / values hit |
| --- | --- | --- | --- |
| R1 all_pollutants_null | Hour with no pollutant readings at all | Quarantine | 269,548 rows (10.4%) |
| R2 orphan_station | Station not in the station list | Quarantine | 0 |
| R3 duplicate_reading | Same station and hour twice | Quarantine extras | 0 |
| R4 aqi_out_of_scale | AQI above 500 (CPCB scale maximum) | Set AQI to null, flag | 43,349 values |
| R5 sensor_saturated | Reading stuck at instrument ceiling (PM 1000, gases 500) | Set to null, flag | 2,945 values |
| R6 bucket_mismatch | AQI category disagrees with CPCB bands | Recompute | 0 |

Result: 2,319,535 curated rows.

## Analytics models (dbt)

| Model | Grain | Rows |
| --- | --- | --- |
| `stg_station_hour` | station x hour | 2,319,535 |
| `fct_city_daily` | city x day | 28,108 |
| `city_monthly_ranking` | city x month, ranked by AQI | 911 |
| `station_data_coverage` | station | 110 |

11 dbt data tests run on every build: not-null keys, accepted AQI categories, one row per city per day, AQI within 0 to 500, no saturated values left, unique stations.

The same dbt project runs on DuckDB locally (`--target local`) and on BigQuery in production (`--target prod`).

## Findings

- Ahmedabad has the highest average AQI (278) and ranked most polluted city in 24 months. But it has a single station (GJ001), whose average CO reading (22.0 mg/m3) is 12x the next highest city (1.84). Its AQI is driven by CO, which points to a sensor or calibration issue rather than truly the worst air. A good candidate for a seventh DQ rule.
- On PM2.5, the pollutant that matters most for health, Delhi is worst (110.7 µg/m3 average), then Lucknow (109.6) and Gurugram (104.9).
- Average PM2.5 coverage per station is 87.6%; 2 stations report AQI for under half their hours.

## Run it locally

```bash
pip install -r requirements.txt          # needs Java 11+ for PySpark
python -c "import kagglehub; print(kagglehub.dataset_download('rohanrao/air-quality-data-in-india'))"
# copy station_hour.csv and stations.csv into data/raw/
python src/profile_data.py                                   # first look
spark-submit src/clean_station_hour.py data/raw data/out     # clean + DQ (about 1 min)
cd dbt && dbt build --profiles-dir . --target local          # models + tests
```

## Deploy for free (Databricks Free Edition + BigQuery sandbox)

No credit card or billing account needed.

1. **Databricks:** sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition). Import `databricks/01_clean_station_hour.py` as a notebook. Run cell 1, upload `station_hour.csv` and `stations.csv` into the `workspace.aq.raw` volume, then Run all. You get bronze, silver, quarantine and dq_report Delta tables, plus one Parquet file in `raw/export_for_bigquery/`. Download that file.
2. **BigQuery:** open [BigQuery Studio](https://console.cloud.google.com/bigquery) to enable the sandbox on a project. Open Cloud Shell, upload this repo and the Parquet file, then:

```bash
gcloud config set project YOUR_PROJECT_ID
bash scripts/deploy_bigquery_sandbox.sh ~/part-00000-*.parquet
```

Sandbox note: BigQuery sandbox partitions expire 60 days after their partition date, so the table is clustered (city, station) but not time-partitioned. On a billed project, `scripts/deploy_gcp_paid_dataproc.sh` runs the Spark job on Dataproc Serverless and partitions by month.

## Repo map

| Path | What it does |
| --- | --- |
| `src/profile_data.py` | Row counts, missing values, suspicious values |
| `databricks/01_clean_station_hour.py` | Databricks notebook: bronze, silver, quarantine, dq_report Delta tables |
| `src/clean_station_hour.py` | Same job as a standalone PySpark script (local or Dataproc) |
| `dbt/` | Staging view, 3 marts, 11 data tests, DuckDB and BigQuery targets |
| `airflow/dags/` | Composer DAG: Dataproc batch, BigQuery load, dbt build |
| `scripts/deploy_bigquery_sandbox.sh` | Free path: BigQuery load + dbt build |
| `scripts/deploy_gcp_paid_dataproc.sh` | Paid path: Dataproc Serverless + partitioned BigQuery |

## Interview notes: questions to be ready for

1. **Why quarantine instead of drop?** Dropped rows are invisible; quarantined rows can be counted, audited and replayed if a rule turns out wrong.
2. **Why null out AQI above 500 instead of capping at 500?** Capping invents a value. CPCB's scale ends at 500, so anything above is a calculation or sensor fault, not a real reading.
3. **Why clustering, and why no partitioning in the sandbox?** Most queries filter on a city, so clustering by city and station sorts the data and lets BigQuery skip blocks. On a billed project you would also partition by month; the sandbox expires partitions 60 days after their date, which would delete this 2015 to 2020 data on arrival.
4. **What is the medallion layout?** Bronze keeps raw data exactly as received so any bug can be replayed; silver holds cleaned, validated data; gold (here the dbt marts in BigQuery) holds business-ready aggregates.
5. **Why Parquet between Databricks and BigQuery?** Columnar, compressed (220 MB CSV became 48 MB) and carries its own schema, so the load needs no schema file.
6. **Why keep timestamps as IST wall clock?** The source is local Indian time. The Spark session runs in UTC so values are written unchanged, and the column is named `reading_ts_ist` to make that explicit.
7. **What would you add next?** Incremental loads instead of full overwrite, Dataplex data quality scans, a streaming path (Pub/Sub to Dataflow) and an AI agent over the marts.
