"""Construit Gold horaire et journalier depuis Silver pour un mois."""

import argparse

from pyspark.sql import functions as F

from spark_common import create_spark, validate_month


SILVER_PATH = "s3a://silver/trips/"
GOLD_HOUR_PATH = "s3a://gold/demand_by_zone_hour/"
GOLD_DAY_PATH = "s3a://gold/demand_by_zone_day/"


def write_gold(frame, table_name, path, key_field):
    hudi_options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": key_field,
        "hoodie.datasource.write.precombine.field": "record_version",
        "hoodie.datasource.write.partitionpath.field": "source_month",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.upsert.shuffle.parallelism": "4",
        "hoodie.parquet.compression.codec": "zstd",
        "hoodie.clean.automatic": "true",
        "hoodie.datasource.hive_sync.enable": "false",
    }
    (
        frame.withColumn("record_version", F.expr("unix_micros(current_timestamp())"))
        .write.format("hudi").options(**hudi_options).mode("append").save(path)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    validate_month(args.month)
    spark = create_spark(f"Taxi-Silver-to-Gold-{args.month}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        silver = (
            spark.read.format("hudi").load(SILVER_PATH)
            .filter(F.col("source_month") == args.month)
        )
        if silver.limit(1).count() == 0:
            raise RuntimeError(f"Aucune ligne Silver pour {args.month}")

        hourly = (
            silver.groupBy(
                "pickup_date", "pickup_hour", "pickup_day", "is_weekend", "source_month",
                "PULocationID", "pickup_zone", "pickup_borough",
            )
            .agg(
                F.count(F.lit(1)).alias("trip_count"),
                F.sum(F.when(F.col("valid_duration"), F.col("duration_minutes"))).alias("sum_duration"),
                F.sum(F.col("valid_duration").cast("int")).alias("count_valid_duration"),
                F.sum(F.when(F.col("valid_distance"), F.col("trip_distance"))).alias("sum_distance"),
                F.sum(F.col("valid_distance").cast("int")).alias("count_valid_distance"),
                F.sum(F.when(F.col("valid_fare"), F.col("fare_amount"))).alias("sum_fare"),
                F.sum(F.col("valid_fare").cast("int")).alias("count_valid_fare"),
                F.sum(F.when(F.col("valid_total"), F.col("total_amount"))).alias("sum_total"),
                F.sum(F.col("valid_total").cast("int")).alias("count_valid_total"),
            )
            .withColumnRenamed("PULocationID", "zone_id")
            .withColumnRenamed("pickup_zone", "zone_name")
            .withColumnRenamed("pickup_borough", "borough")
            .withColumn("avg_duration", F.when(F.col("count_valid_duration") > 0, F.col("sum_duration") / F.col("count_valid_duration")))
            .withColumn("avg_distance", F.when(F.col("count_valid_distance") > 0, F.col("sum_distance") / F.col("count_valid_distance")))
            .withColumn("avg_fare", F.when(F.col("count_valid_fare") > 0, F.col("sum_fare") / F.col("count_valid_fare")))
            .withColumn("avg_total", F.when(F.col("count_valid_total") > 0, F.col("sum_total") / F.col("count_valid_total")))
            .withColumn("aggregation_id", F.concat_ws("_", "pickup_date", "zone_id", "pickup_hour"))
        )
        write_gold(hourly, "demand_by_zone_hour", GOLD_HOUR_PATH, "aggregation_id")

        gold_hour = spark.read.format("hudi").load(GOLD_HOUR_PATH).filter(F.col("source_month") == args.month)
        daily = (
            gold_hour.groupBy(
                "pickup_date", "pickup_day", "is_weekend", "source_month", "zone_id", "zone_name", "borough"
            )
            .agg(
                F.sum("trip_count").alias("trip_count"),
                F.sum("sum_duration").alias("sum_duration"),
                F.sum("count_valid_duration").alias("count_valid_duration"),
                F.sum("sum_distance").alias("sum_distance"),
                F.sum("count_valid_distance").alias("count_valid_distance"),
                F.sum("sum_fare").alias("sum_fare"),
                F.sum("count_valid_fare").alias("count_valid_fare"),
                F.sum("sum_total").alias("sum_total"),
                F.sum("count_valid_total").alias("count_valid_total"),
            )
            .withColumn("avg_duration", F.when(F.col("count_valid_duration") > 0, F.col("sum_duration") / F.col("count_valid_duration")))
            .withColumn("avg_distance", F.when(F.col("count_valid_distance") > 0, F.col("sum_distance") / F.col("count_valid_distance")))
            .withColumn("avg_fare", F.when(F.col("count_valid_fare") > 0, F.col("sum_fare") / F.col("count_valid_fare")))
            .withColumn("avg_total", F.when(F.col("count_valid_total") > 0, F.col("sum_total") / F.col("count_valid_total")))
            .withColumn("aggregation_id", F.concat_ws("_", "pickup_date", "zone_id"))
        )
        write_gold(daily, "demand_by_zone_day", GOLD_DAY_PATH, "aggregation_id")

        silver_trips = silver.count()
        hour_trips = gold_hour.agg(F.sum("trip_count").alias("n")).first()["n"]
        day_trips = (
            spark.read.format("hudi").load(GOLD_DAY_PATH)
            .filter(F.col("source_month") == args.month)
            .agg(F.sum("trip_count").alias("n")).first()["n"]
        )
        if int(hour_trips or 0) != silver_trips or int(day_trips or 0) != silver_trips:
            raise RuntimeError(
                f"Contrôle Gold échoué pour {args.month}: Silver={silver_trips}, "
                f"Gold horaire={hour_trips}, Gold journalier={day_trips}"
            )
        print(f"Gold validé pour {args.month} : {silver_trips:,} départs dans les deux tables")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
