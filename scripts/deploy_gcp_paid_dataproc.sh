#!/usr/bin/env bash
# One-shot deploy of the air quality lakehouse to Google Cloud.
# Run in Google Cloud Shell from the repo root:  bash scripts/deploy_gcp.sh
set -euo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
if [[ -z "${PROJECT}" ]]; then
  echo "No project set. Run: gcloud config set project YOUR_PROJECT_ID"; exit 1
fi
REGION="asia-south1"
BUCKET="gs://${PROJECT}-aq-lake"
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT}" --format='value(projectNumber)')"
COMPUTE_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

echo "== 1/7 Enabling APIs"
gcloud services enable dataproc.googleapis.com bigquery.googleapis.com \
  storage.googleapis.com compute.googleapis.com

echo "== 2/7 Network and permissions for Dataproc Serverless"
gcloud compute networks subnets update default --region="${REGION}" \
  --enable-private-ip-google-access --quiet
for ROLE in roles/dataproc.worker roles/storage.objectAdmin; do
  gcloud projects add-iam-policy-binding "${PROJECT}" \
    --member="serviceAccount:${COMPUTE_SA}" --role="${ROLE}" --quiet >/dev/null
done

echo "== 3/7 Lake bucket and raw data"
gsutil ls "${BUCKET}" >/dev/null 2>&1 || gsutil mb -l "${REGION}" "${BUCKET}"
pip install --quiet --user kagglehub dbt-bigquery
RAW_DIR="$(python3 -c "import kagglehub; print(kagglehub.dataset_download('rohanrao/air-quality-data-in-india'))")"
gsutil -m cp "${RAW_DIR}/station_hour.csv" "${RAW_DIR}/stations.csv" "${BUCKET}/raw/"
gsutil cp src/clean_station_hour.py "${BUCKET}/code/"

echo "== 4/7 PySpark clean + data quality job on Dataproc Serverless"
# 1 driver + 2 executors x 4 vCPU = 12 vCPU, fits the free-trial CPU quota
gcloud dataproc batches submit pyspark "${BUCKET}/code/clean_station_hour.py" \
  --region="${REGION}" --version=2.2 \
  --properties=spark.executor.instances=2,spark.dynamicAllocation.enabled=false \
  -- "${BUCKET}/raw" "${BUCKET}/lake"
gsutil cat "${BUCKET}/lake/dq_report/part-*"

echo "== 5/7 Load curated Parquet into BigQuery (partitioned by month, clustered by city)"
bq --location="${REGION}" show aq_raw >/dev/null 2>&1 || bq --location="${REGION}" mk -d aq_raw
bq --location="${REGION}" load --replace --source_format=PARQUET \
  --time_partitioning_field=reading_ts_ist --time_partitioning_type=MONTH \
  --clustering_fields=city,station_id \
  aq_raw.station_hour "${BUCKET}/lake/curated/station_hour/*/*.parquet"

echo "== 6/7 dbt models and data tests in BigQuery"
export PATH="${HOME}/.local/bin:${PATH}"
( cd dbt && GCP_PROJECT="${PROJECT}" dbt build --profiles-dir . --target prod )

echo "== 7/7 Run summary"
bq --location="${REGION}" query --use_legacy_sql=false --format=pretty '
select
  (select count(*) from aq_raw.station_hour)                as curated_rows,
  (select count(*) from aq_analytics.fct_city_daily)       as city_days,
  (select count(*) from aq_analytics.city_monthly_ranking) as city_months,
  (select count(distinct city) from aq_analytics.fct_city_daily) as cities'
echo "Done. Copy everything from the DQ report down and send it back."
