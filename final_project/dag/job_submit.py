from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ID = "prashant3622"
REGION = "us-east1"
CLUSTER_NAME = "pyspark-small"

DRIVER_URI = (
    "gs://prahsant-spark-jobs/project_1/driver.py"
)

WHEEL_URI = (
    "gs://prahsant-spark-jobs/project_1/"
    "pyspark_data_quality-1.0.0-py3-none-any.whl"
)

INPUT_URI = (
    "gs://prashant-process/work/cust_new_project_data.csv"
)

OUTPUT_URI = (
    "gs://prashant-process/output/New_project"
)

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dataproc_pyspark_quality_bash_dag",
    default_args=default_args,
    description="Submit PySpark job using BashOperator",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["dataproc", "pyspark", "bash"],
) as dag:

    submit_pyspark_job = BashOperator(
        task_id="submit_pyspark_job",
        bash_command=f"""
        set -euo pipefail

        gcloud dataproc jobs submit pyspark \
          {DRIVER_URI} \
          --project={PROJECT_ID} \
          --region={REGION} \
          --cluster={CLUSTER_NAME} \
          --py-files={WHEEL_URI} \
          --properties=spark.eventLog.enabled=true,spark.eventLog.dir=gs://prahsant-spark-jobs/spark-event-logs/ \
          -- \
          --input {INPUT_URI} \
          --output {OUTPUT_URI}
        """,
    )
