"""Publie un fichier TLC en messages Kafka avec un identifiant déterministe."""

import argparse
import hashlib
import json
import math
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def json_safe(record):
    clean = {}
    for key, value in record.items():
        if isinstance(value, (datetime, date)):
            value = value.isoformat()
        elif isinstance(value, float) and not math.isfinite(value):
            value = None
        clean[key] = value
    return clean


def ensure_topic(brokers, topic):
    admin = KafkaAdminClient(bootstrap_servers=brokers, client_id="taxi-airflow-topic-admin")
    try:
        if topic not in admin.list_topics():
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=3, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", required=True)
    parser.add_argument("--topic", default="trajets")
    parser.add_argument("--brokers", default="kafka:9092")
    parser.add_argument("--batch-size", type=int, default=5000)
    args = parser.parse_args()
    source = Path(args.path)
    if not source.is_file():
        raise FileNotFoundError(source)

    ensure_topic(args.brokers, args.topic)
    producer = KafkaProducer(
        bootstrap_servers=args.brokers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=8,
        compression_type="gzip",
        batch_size=65536,
        linger_ms=20,
        max_in_flight_requests_per_connection=1,
    )
    sent = 0
    started = time.time()
    try:
        parquet = pq.ParquetFile(source)
        for batch in parquet.iter_batches(batch_size=args.batch_size):
            futures = []
            for row in batch.to_pylist():
                trip_id = hashlib.sha256(f"{source.name}:{sent}".encode("utf-8")).hexdigest()
                event = json_safe(row)
                event.update(
                    trip_id=trip_id,
                    source_file=source.name,
                    source_row=sent,
                    ingestion_timestamp=datetime.now(timezone.utc).isoformat(),
                )
                futures.append(producer.send(args.topic, key=trip_id, value=event))
                sent += 1
            for future in futures:
                future.get(timeout=120)
            producer.flush()
            print(f"{source.name} : {sent:,}/{parquet.metadata.num_rows:,} messages confirmés", flush=True)
    finally:
        producer.flush()
        producer.close(timeout=60)

    print(f"Publication terminée : {sent:,} trajets en {time.time() - started:.1f} s")
    if sent != parquet.metadata.num_rows:
        raise RuntimeError(f"Nombre publié {sent} différent du nombre source {parquet.metadata.num_rows}")


if __name__ == "__main__":
    main()
