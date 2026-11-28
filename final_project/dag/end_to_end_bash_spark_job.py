from airflow.models import DAG
from datetime import datetime, timedelta
from airflow.operators.dummy import DummyOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator, 
    DataprocDeleteClusterOperator
)
from airflow.utils.dates import days_ago
from airflow.operators.bash import BashOperator

PROJECT_ID = "prashant3622"
REGION = "us-east1"
CLUSTER_NAME = 'spark-job-submit'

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
    "project_id" : "prashant3622",
    "region" : "us-east1",
    "start_date" : days_ago(1),
    "retries":1,
    "retry_delay" : timedelta(minutes=5)
}

with DAG(
    dag_id = "spark-submit-test",
    default_args = default_args,
    schedule_interval=timedelta(days=1),
    catchup=False
) as dag:

    start_task = DummyOperator(
        task_id = 'start_job'
    )

    create_cluster = DataprocCreateClusterOperator(
        task_id = "create_cluster",
        cluster_name = 'spark-job-submit',
        cluster_config = {
            "master_config" : {
            "num_instances" : 1,
            "machine_type_uri" : "n2-standard-2",
            "disk_config" : {"boot_disk_type":"pd-standard", "boot_disk_size_gb" : 100},
        },
        "worker_config" : {
            "num_instances" : 2,
            "machine_type_uri" : "n2-standard-2",
            "disk_config" : {"boot_disk_type":"pd-standard", "boot_disk_size_gb" : 100},
        } }
    )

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

    delete_cluster = DataprocDeleteClusterOperator(
        task_id = 'delete_cluster',
        cluster_name = 'spark-job-submit',
        trigger_rule = 'all_done'
    )

    end_task = DummyOperator(
            task_id = 'end_job'
        )

start_task >> create_cluster >> submit_pyspark_job >> delete_cluster >> end_task