"""
Daily orchestration of the air quality lakehouse on Cloud Composer (Airflow 2).

raw CSVs in GCS
  -> PySpark clean + DQ job on Dataproc Serverless
  -> load curated Parquet into BigQuery (aq_raw.station_hour)
  -> dbt build (models + data tests) into aq_analytics

Set Airflow variables: gcp_project, gcp_region, lake_bucket (without gs://).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator

PROJECT = Variable.get("gcp_project", default_var="your-project")
REGION = Variable.get("gcp_region", default_var="asia-south1")
BUCKET = Variable.get("lake_bucket", default_var="your-project-aq-lake")

default_args = {"retries": 2, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="aq_lakehouse_daily",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    default_args=default_args,
    tags=["air-quality", "lakehouse"],
) as dag:

    clean = DataprocCreateBatchOperator(
        task_id="spark_clean_and_dq",
        project_id=PROJECT,
        region=REGION,
        batch_id="aq-clean-{{ ds_nodash }}-{{ macros.time.time() | int }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{BUCKET}/code/clean_station_hour.py",
                "args": [f"gs://{BUCKET}/raw", f"gs://{BUCKET}/lake"],
            },
            "runtime_config": {
                "version": "2.2",
                "properties": {
                    "spark.executor.instances": "2",
                    "spark.dynamicAllocation.enabled": "false",
                },
            },
        },
    )

    load = BigQueryInsertJobOperator(
        task_id="load_curated_to_bigquery",
        project_id=PROJECT,
        location=REGION,
        configuration={
            "load": {
                "sourceUris": [f"gs://{BUCKET}/lake/curated/station_hour/*/*.parquet"],
                "sourceFormat": "PARQUET",
                "destinationTable": {"projectId": PROJECT, "datasetId": "aq_raw", "tableId": "station_hour"},
                "writeDisposition": "WRITE_TRUNCATE",
                "timePartitioning": {"type": "MONTH", "field": "reading_ts_ist"},
                "clustering": {"fields": ["city", "station_id"]},
            }
        },
    )

    dbt_build = BashOperator(
        task_id="dbt_build_models_and_tests",
        bash_command=(
            "cd /home/airflow/gcs/dags/dbt && "
            f"GCP_PROJECT={PROJECT} dbt build --profiles-dir . --target prod"
        ),
    )

    clean >> load >> dbt_build
