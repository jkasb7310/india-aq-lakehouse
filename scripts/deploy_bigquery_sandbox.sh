#!/usr/bin/env bash
# Free path: load the Databricks silver export into the BigQuery sandbox and run dbt.
# No billing account needed. Run in Google Cloud Shell from the repo root:
#   bash scripts/deploy_bigquery_sandbox.sh path/to/part-00000-....parquet
set -euo pipefail

PARQUET="${1:?Pass the Parquet file exported by the Databricks notebook}"
PROJECT="$(gcloud config get-value project 2>/dev/null)"
[[ -n "${PROJECT}" ]] || { echo "Run: gcloud config set project YOUR_PROJECT_ID"; exit 1; }
LOCATION="asia-south1"

echo "== 1/4 Dataset aq_raw in ${LOCATION}"
bq --location="${LOCATION}" show aq_raw >/dev/null 2>&1 || bq --location="${LOCATION}" mk -d aq_raw

echo "== 2/4 Load silver Parquet into BigQuery, clustered by city and station"
# Sandbox note: no time partitioning, because sandbox partitions expire 60 days
# after their partition date, which would delete 2015 to 2020 data on arrival.
bq --location="${LOCATION}" load --replace --source_format=PARQUET \
  --clustering_fields=city,station_id \
  aq_raw.station_hour "${PARQUET}"

echo "== 3/4 dbt models and data tests in BigQuery"
pip install --quiet --user dbt-bigquery
export PATH="${HOME}/.local/bin:${PATH}"
( cd dbt && GCP_PROJECT="${PROJECT}" dbt build --profiles-dir . --target prod )

echo "== 4/4 Run summary"
bq --location="${LOCATION}" query --use_legacy_sql=false --format=pretty '
select
  (select count(*) from aq_raw.station_hour)                     as curated_rows,
  (select count(*) from aq_analytics.fct_city_daily)             as city_days,
  (select count(*) from aq_analytics.city_monthly_ranking)       as city_months,
  (select count(distinct city) from aq_analytics.fct_city_daily) as cities'
echo "Done. Screenshot from the dbt 'Done.' line down and send it back."
