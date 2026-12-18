"""Crée les buckets requis et charge le CSV des zones TLC s'il manque."""

import os
from pathlib import Path

from minio import Minio
from minio.error import S3Error


def main():
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    if "://" in endpoint:
        endpoint = endpoint.split("://", 1)[1]
    client = Minio(
        endpoint,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    for bucket in ["bronze", "silver", "gold", "checkpoints", "reference", "models"]:
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
            print(f"Bucket créé : {bucket}")

    lookup = Path("/workspace/data/reference/taxi_zone_lookup.csv")
    if not lookup.is_file():
        raise FileNotFoundError(f"Fichier de référence absent : {lookup}")
    try:
        client.stat_object("reference", "taxi_zone_lookup.csv")
    except S3Error as exc:
        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
            raise
        client.fput_object("reference", "taxi_zone_lookup.csv", str(lookup), content_type="text/csv")
    print("Buckets requis et lookup TLC disponibles dans MinIO.")


if __name__ == "__main__":
    main()
