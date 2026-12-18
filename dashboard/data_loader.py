from pyspark.sql import functions as F

SILVER_PATH = "s3a://silver/trips/"


def load_silver_data(spark):
    """Charge Silver et normalise les types utilisés par les visualisations."""
    df = spark.read.format("hudi").load(SILVER_PATH)

    required_columns = [
        "source_month", "pickup_date", "pickup_hour", "pickup_day",
        "pickup_borough", "duration_minutes", "trip_distance", "total_amount",
    ]
    missing = [column for column in required_columns if column not in df.columns]
    if missing:
        raise ValueError(f"Colonnes manquantes dans Silver : {missing}")

    casts = {
        "pickup_date": "date",
        "pickup_hour": "int",
        "pickup_day": "int",
        "duration_minutes": "double",
        "trip_distance": "double",
        "total_amount": "double",
    }
    if "fare_amount" in df.columns:
        casts["fare_amount"] = "double"
    if "is_weekend" in df.columns:
        casts["is_weekend"] = "int"
    for column, data_type in casts.items():
        df = df.withColumn(column, F.col(column).cast(data_type))
    return df
