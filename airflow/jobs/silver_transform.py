"""Nettoie un mois Bronze, enrichit les zones et écrit la table Hudi Silver."""

import argparse

from pyspark.sql import functions as F

from spark_common import create_spark, validate_month


BRONZE_PATH = "s3a://bronze/trips/"
SILVER_PATH = "s3a://silver/trips/"
REFERENCE_PATH = "s3a://reference/taxi_zone_lookup.csv"
RAW_COLUMNS = [
    "trip_id", "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "Airport_fee", "cbd_congestion_fee",
    "total_amount", "ingestion_timestamp",
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    validate_month(args.month)
    spark = create_spark(f"Taxi-Bronze-to-Silver-{args.month}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = spark.read.parquet(f"{BRONZE_PATH}source_month={args.month}/")
        missing = [column for column in RAW_COLUMNS if column not in bronze.columns]
        if missing:
            raise ValueError(f"Colonnes Bronze manquantes : {missing}")

        trips = (
            bronze.filter(F.col("trip_id").isNotNull() & F.col("_corrupt_record").isNull())
            .select(*RAW_COLUMNS)
            .dropDuplicates(["trip_id"])
            .withColumn("pickup_datetime", F.expr("try_cast(tpep_pickup_datetime AS TIMESTAMP_LTZ)"))
            .withColumn("dropoff_datetime", F.expr("try_cast(tpep_dropoff_datetime AS TIMESTAMP_LTZ)"))
            .drop("tpep_pickup_datetime", "tpep_dropoff_datetime")
            .withColumn(
                "duration_minutes",
                F.expr("timestampdiff(SECOND, pickup_datetime, dropoff_datetime) / 60.0"),
            )
            .withColumn("pickup_date", F.to_date("pickup_datetime"))
            .withColumn("pickup_hour", F.hour("pickup_datetime"))
            .withColumn("pickup_day", F.dayofweek("pickup_datetime"))
            .withColumn("is_weekend", F.col("pickup_day").isin(1, 7).cast("int"))
            .withColumn("source_month", F.lit(args.month))
        )
        month_start = F.to_date(F.lit(f"{args.month}-01"))
        trips = trips.filter(
            (F.col("pickup_date") >= month_start)
            & (F.col("pickup_date") < F.add_months(month_start, 1))
        )

        zones = (
            spark.read.option("header", True).option("inferSchema", True).csv(REFERENCE_PATH)
            .select(
                F.col("LocationID").cast("int").alias("LocationID"),
                F.col("Borough").alias("lookup_borough"),
                F.col("Zone").alias("lookup_zone"),
            )
        )
        pickup_zones = zones.select(
            F.col("LocationID").alias("PULocationID"),
            F.col("lookup_borough").alias("pickup_borough"),
            F.col("lookup_zone").alias("pickup_zone"),
        )
        dropoff_zones = zones.select(
            F.col("LocationID").alias("DOLocationID"),
            F.col("lookup_borough").alias("dropoff_borough"),
            F.col("lookup_zone").alias("dropoff_zone"),
        )
        trips = (
            trips.join(F.broadcast(pickup_zones), "PULocationID", "left")
            .join(F.broadcast(dropoff_zones), "DOLocationID", "left")
            .filter(F.col("pickup_zone").isNotNull() & ~F.col("PULocationID").isin(264, 265))
            .withColumn("valid_duration", F.coalesce(F.col("duration_minutes").between(1, 180), F.lit(False)))
            .withColumn(
                "valid_distance",
                F.coalesce((F.col("trip_distance") > 0) & (F.col("trip_distance") <= 100), F.lit(False)),
            )
            .withColumn("valid_fare", F.coalesce(F.col("fare_amount").between(0, 500), F.lit(False)))
            .withColumn("valid_total", F.coalesce(F.col("total_amount").between(0, 600), F.lit(False)))
            .withColumn("record_version", F.expr("unix_micros(to_timestamp(ingestion_timestamp))"))
            .drop("ingestion_timestamp")
        )
        count = trips.count()
        if count == 0:
            raise RuntimeError(f"Aucun trajet valide à écrire dans Silver pour {args.month}")

        hudi_options = {
            "hoodie.table.name": "silver_trips",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "upsert",
            "hoodie.datasource.write.recordkey.field": "trip_id",
            "hoodie.datasource.write.precombine.field": "record_version",
            "hoodie.datasource.write.partitionpath.field": "pickup_date",
            "hoodie.datasource.write.hive_style_partitioning": "true",
            "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
            "hoodie.upsert.shuffle.parallelism": "8",
            "hoodie.parquet.compression.codec": "zstd",
            "hoodie.clean.automatic": "true",
            "hoodie.datasource.hive_sync.enable": "false",
        }
        (
            trips.write.format("hudi")
            .options(**hudi_options)
            .mode("append")
            .save(SILVER_PATH)
        )
        print(f"Silver écrit pour {args.month} : {count:,} trajets")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
