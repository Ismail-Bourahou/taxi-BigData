"""Entraîne les modèles ML sur Silver, de façon séquentielle pour limiter Spark."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from taxi_airflow_helpers import SPARK_CONF, SPARK_PACKAGES


with DAG(
    dag_id="taxi_model_refresh",
    description="Entraîne les régressions durée/tarif et le K-Means des zones depuis Silver.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "taxi-bigdata", "retries": 0, "retry_delay": timedelta(minutes=3)},
    params={
        "selected_dates": Param(
            "2026-01-01,2026-01-02,2026-01-03",
            type="string",
            description="Au moins 3 dates du même mois, format AAAA-MM-JJ séparées par des virgules.",
        )
    },
    tags=["taxi", "spark", "machine-learning"],
) as dag:
    dates = "{{ params.selected_dates }}"

    duration = SparkSubmitOperator(
        task_id="train_duration_regression",
        conn_id="spark_default",
        application="/opt/airflow/jobs/train_regression.py",
        application_args=["--target", "duration", "--dates", dates, "--run-id", "{{ run_id }}_duration"],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-duration-regression",
        pool="spark_pool",
        verbose=True,
    )
    fare = SparkSubmitOperator(
        task_id="train_fare_regression",
        conn_id="spark_default",
        application="/opt/airflow/jobs/train_regression.py",
        application_args=["--target", "fare", "--dates", dates, "--run-id", "{{ run_id }}_fare"],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-fare-regression",
        pool="spark_pool",
        verbose=True,
    )
    kmeans = SparkSubmitOperator(
        task_id="train_zone_kmeans",
        conn_id="spark_default",
        application="/opt/airflow/jobs/train_kmeans.py",
        application_args=["--dates", dates, "--run-id", "{{ run_id }}_kmeans"],
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        deploy_mode="client",
        name="taxi-zone-kmeans",
        pool="spark_pool",
        verbose=True,
    )

    duration >> fare >> kmeans
