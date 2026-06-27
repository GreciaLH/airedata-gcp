"""DAG batch: lanza un batch de Dataproc Serverless que procesa los
datos de calidad del aire y los carga en BigQuery, y luego valida."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)

PROJECT_ID = "airedata-gcp-grecia"
REGION = "europe-southwest1"
BUCKET = "airedata-gcp-grecia-lake"
SA_DATAPROC = f"sa-dataproc@{PROJECT_ID}.iam.gserviceaccount.com"

BATCH_CONFIG = {
    "pyspark_batch": {
        "main_python_file_uri": f"gs://{BUCKET}/code/transform_air_quality.py",
        "args": [
            f"gs://{BUCKET}/historico/*.csv.gz",
            "air_quality.measurements_raw",
            BUCKET,
        ],
    },
}

QUALITY_SQL = """
ASSERT (
  SELECT COUNT(*) FROM `air_quality.measurements_raw`
  WHERE station_id IS NULL OR value IS NULL
) = 0 AS 'Hay mediciones con campos nulos';
"""

default_args = {"retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="air_quality_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["airedata", "gcp"],
) as dag:

    procesar = DataprocCreateBatchOperator(
        task_id="procesar_con_spark",
        project_id=PROJECT_ID,
        region=REGION,
        batch=BATCH_CONFIG,
        batch_id="airedata-batch-{{ ts_nodash | lower }}",
    )

    validar = BigQueryInsertJobOperator(
        task_id="validar_calidad",
        configuration={
            "query": {"query": QUALITY_SQL, "useLegacySql": False}
        },
        location=REGION,
    )

    procesar >> validar