"""Draine les messages Kafka disponibles vers Bronze puis termine le job Spark."""

import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

from spark_common import create_spark, validate_month


BRONZE_PATH = "s3a://bronze/trips/"
CHECKPOINT_PATH = "s3a://checkpoints/kafka_to_bronze/"
TRIP_SCHEMA = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", LongType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", LongType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("payment_type", LongType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("Airport_fee", DoubleType(), True),
    StructField("cbd_congestion_fee", DoubleType(), True),
    StructField("trip_id", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_row", LongType(), True),
    StructField("ingestion_timestamp", StringType(), True),
])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--topic", default="trajets")
    parser.add_argument("--brokers", default="kafka:9092")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=50000)
    args = parser.parse_args()
    validate_month(args.month)

    spark = create_spark(f"Taxi-Kafka-to-Bronze-{args.month}")
    spark.sparkContext.setLogLevel("WARN")
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.brokers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "true")
        .load()
    )
    parsed = stream.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("data"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    bronze = (
        parsed.select("data.*", "raw_value", "kafka_key", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .withColumn("_corrupt_record", F.when(F.col("trip_id").isNull(), F.col("raw_value")))
        .withColumn("bronze_ingestion_timestamp", F.current_timestamp())
        .withColumn("source_month", F.regexp_extract("source_file", r"(\d{4}-\d{2})\.parquet$", 1))
        .withColumn("source_month", F.when(F.col("source_month") == "", F.lit("unknown")).otherwise(F.col("source_month")))
    )

    query = None
    try:
        query = (
            bronze.writeStream.format("parquet")
            .outputMode("append")
            .option("path", BRONZE_PATH)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .option("compression", "snappy")
            .partitionBy("source_month")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        count = (
            spark.read.parquet(BRONZE_PATH)
            .filter(F.col("source_month") == args.month)
            .filter(F.col("_corrupt_record").isNull())
            .count()
        )
        if count == 0:
            raise RuntimeError(f"Aucun événement exploitable dans Bronze pour {args.month}")
        print(f"Bronze terminé : {count:,} lignes valides pour {args.month}")
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
