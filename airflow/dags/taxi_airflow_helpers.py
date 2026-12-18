"""Fonctions partagées par les DAGs Taxi."""

import os
import subprocess

from airflow.exceptions import AirflowException


SPARK_PACKAGES = (
    "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,"
    "org.apache.hadoop:hadoop-aws:3.3.4"
)
SPARK_CONF = {
    "spark.driver.host": "airflow-scheduler",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.port": "7078",
    "spark.blockManager.port": "7079",
    "spark.executor.cores": "1",
    "spark.executor.memory": "1g",
    "spark.cores.max": "2",
    "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "{{ env_var('MINIO_ROOT_USER') }}",
    "spark.hadoop.fs.s3a.secret.key": "{{ env_var('MINIO_ROOT_PASSWORD') }}",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
}


def _run(script, *args):
    command = ["python", f"/opt/airflow/jobs/{script}", *[str(arg) for arg in args]]
    result = subprocess.run(command, check=False)
    if result.returncode:
        raise AirflowException(f"Échec de {script} (code {result.returncode})")


def bootstrap_minio():
    _run("bootstrap_minio.py")


def validate_source(month, path):
    _run("validate_source.py", "--month", month, "--path", path)


def publish_source(path):
    _run("publish_to_kafka.py", "--path", path)
