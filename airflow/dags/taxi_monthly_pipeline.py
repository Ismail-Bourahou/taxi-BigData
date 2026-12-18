"""Pipeline mensuel TLC : contrôle -> Kafka -> Bronze -> Silver -> Gold."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from taxi_airflow_helpers import SPARK_CONF, SPARK_PACKAGES, bootstrap_minio, publish_source, validate_source

with DAG(
    dag_id="taxi_monthly_pipeline",
    description="Valide un Parquet TLC puis alimente les couches Bronze, Silver et Gold.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "taxi-bigdata", "retries": 1, "retry_delay": timedelta(minutes=3)},
    params={"source_month": Param("2026-01", type="string", pattern=r"^20\d{2}-(0[1-9]|1[0-2])$")},
    tags=["taxi", "spark", "monthly", "bronze-silver-gold"],
) as dag:
    month = "{{ params.source_month }}"
    source_path = f"/workspace/data/raw/yellow_tripdata_{month}.parquet"

    prepare_minio = PythonOperator(task_id="prepare_minio", python_callable=bootstrap_minio)
    check_source = PythonOperator(
        task_id="validate_source_parquet",
        python_callable=validate_source,
        op_kwargs={"month": month, "path": source_path},
    )
    send_kafka = PythonOperator(
        task_id="publish_source_to_kafka",
        python_callable=publish_source,
        op_kwargs={"path": source_path},
    )
    bronze = SparkSubmitOperator(
        task_id="kafka_to_bronze",
        conn_id="spark_default",
        application="/opt/airflow/jobs/bronze_ingest.py",
        application_args=["--month", month],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-bronze-{{ params.source_month }}",
        pool="spark_pool",
        verbose=True,
    )
    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        conn_id="spark_default",
        application="/opt/airflow/jobs/silver_transform.py",
        application_args=["--month", month],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-silver-{{ params.source_month }}",
        pool="spark_pool",
        verbose=True,
    )
    gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        conn_id="spark_default",
        application="/opt/airflow/jobs/gold_aggregate.py",
        application_args=["--month", month],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-gold-{{ params.source_month }}",
        pool="spark_pool",
        verbose=True,
    )

    check_source >> prepare_minio >> send_kafka >> bronze >> silver >> gold
