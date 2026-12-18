"""Valide la présence et le schéma d'un fichier TLC avant sa publication Kafka."""

import argparse
import re
from pathlib import Path

import pyarrow.parquet as pq

REQUIRED_COLUMNS = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--path", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", args.month):
        raise ValueError(f"Mois invalide : {args.month}. Format attendu : AAAA-MM.")

    source = Path(args.path)
    if not source.is_file() or source.stat().st_size == 0:
        raise FileNotFoundError(f"Fichier absent ou vide : {source}")
    if source.name != f"yellow_tripdata_{args.month}.parquet":
        raise ValueError(f"Le nom doit être yellow_tripdata_{args.month}.parquet")

    parquet = pq.ParquetFile(source)
    missing = sorted(REQUIRED_COLUMNS - set(parquet.schema_arrow.names))
    if missing:
        raise ValueError(f"Colonnes TLC manquantes : {missing}")
    print(f"Source valide : {source.name} | lignes={parquet.metadata.num_rows:,} | octets={source.stat().st_size:,}")


if __name__ == "__main__":
    main()
