"""Entraîne et compare régression linéaire et Random Forest sur Silver."""

import argparse
import re

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from spark_common import create_spark


SILVER_PATH = "s3a://silver/trips/"


def parse_dates(raw):
    dates = [value.strip() for value in raw.split(",") if value.strip()]
    if len(dates) < 3 or len(set(dates)) != len(dates):
        raise ValueError("Fournissez au moins trois dates différentes, séparées par des virgules.")
    if any(not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) for value in dates):
        raise ValueError("Les dates doivent respecter le format AAAA-MM-JJ.")
    if len({value[:7] for value in dates}) != 1:
        raise ValueError("Toutes les dates d'un entraînement doivent appartenir au même mois.")
    return sorted(dates)


def safe_run_id(value):
    value = re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_")
    return value[:100] or "manual_run"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=["duration", "fare"], required=True)
    parser.add_argument("--dates", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    dates = parse_dates(args.dates)
    run_id = safe_run_id(args.run_id)

    target = "duration_minutes" if args.target == "duration" else "fare_amount"
    valid_flag = "valid_duration" if args.target == "duration" else "valid_fare"
    target_low, target_high = (1.0, 180.0) if args.target == "duration" else (0.0, 500.0)
    model_root = f"s3a://models/nyc-taxi-{args.target}/runs/{run_id}"

    spark = create_spark(f"Taxi-Regression-{args.target}-{run_id}")
    spark.sparkContext.setLogLevel("WARN")
    train = test = None
    try:
        silver = spark.read.format("hudi").load(SILVER_PATH)
        required = [
            "source_month", "pickup_date", target, valid_flag, "valid_distance", "PULocationID",
            "DOLocationID", "trip_distance", "pickup_hour", "pickup_day", "passenger_count",
        ]
        missing = [column for column in required if column not in silver.columns]
        if missing:
            raise ValueError(f"Colonnes Silver manquantes : {missing}")

        data = (
            silver.select(
                F.to_date("pickup_date").alias("pickup_date"),
                F.col(target).cast("double").alias("label"),
                F.col(valid_flag).cast("boolean").alias("valid_target"),
                F.col("valid_distance").cast("boolean").alias("valid_distance"),
                F.col("PULocationID").cast("string").alias("pickup_zone_id"),
                F.col("DOLocationID").cast("string").alias("dropoff_zone_id"),
                F.col("trip_distance").cast("double").alias("trip_distance"),
                F.col("pickup_hour").cast("double").alias("pickup_hour"),
                F.col("pickup_day").cast("double").alias("pickup_day"),
                F.col("passenger_count").cast("double").alias("passenger_count"),
            )
            .filter(F.date_format("pickup_date", "yyyy-MM-dd").isin(dates))
            .filter(F.col("valid_target") & F.col("valid_distance"))
            .filter(F.col("label").between(target_low, target_high))
            .filter(F.col("trip_distance").between(0.01, 100.0))
            .filter(F.col("pickup_hour").between(0.0, 23.0))
            .filter(F.col("pickup_day").between(1.0, 7.0))
            .filter(F.col("passenger_count") > 0)
            .dropna(subset=[
                "pickup_date", "label", "pickup_zone_id", "dropoff_zone_id", "trip_distance",
                "pickup_hour", "pickup_day", "passenger_count",
            ])
        )
        found_dates = {
            row["day"] for row in data.select(F.date_format("pickup_date", "yyyy-MM-dd").alias("day")).distinct().collect()
        }
        missing_dates = sorted(set(dates) - found_dates)
        if missing_dates:
            raise ValueError(f"Aucun trajet cible valide pour ces dates Silver : {missing_dates}")

        train_dates, test_date = dates[:-1], dates[-1]
        train = data.filter(F.date_format("pickup_date", "yyyy-MM-dd").isin(train_dates))
        test = data.filter(F.date_format("pickup_date", "yyyy-MM-dd") == test_date)
        train_count, test_count = train.count(), test.count()
        if train_count == 0 or test_count == 0:
            raise ValueError("Le jeu d'entraînement ou le test chronologique est vide.")

        categorical = ["pickup_zone_id", "dropoff_zone_id"]
        indexers = [
            StringIndexer(inputCol=source, outputCol=output, handleInvalid="keep")
            for source, output in zip(categorical, ["pickup_zone_idx", "dropoff_zone_idx"])
        ]
        encoder = OneHotEncoder(
            inputCols=["pickup_zone_idx", "dropoff_zone_idx"],
            outputCols=["pickup_zone_vec", "dropoff_zone_vec"],
            handleInvalid="keep",
        )
        assembler = VectorAssembler(
            inputCols=["pickup_zone_vec", "dropoff_zone_vec", "trip_distance", "pickup_hour", "pickup_day", "passenger_count"],
            outputCol="features",
            handleInvalid="keep",
        )
        regressors = {
            "LinearRegression": LinearRegression(
                featuresCol="features", labelCol="label", predictionCol="prediction",
                maxIter=50, regParam=0.1, elasticNetParam=0.0,
            ),
            "RandomForest": RandomForestRegressor(
                featuresCol="features", labelCol="label", predictionCol="prediction",
                numTrees=40, maxDepth=8, maxBins=32, featureSubsetStrategy="sqrt", seed=42,
            ),
        }
        evaluators = {
            name: RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName=name)
            for name in ["mae", "rmse", "r2"]
        }
        fitted_models, metric_rows = {}, []
        for model_name, estimator in regressors.items():
            fitted = Pipeline(stages=indexers + [encoder, assembler, estimator]).fit(train)
            scored = fitted.transform(test)
            metrics = {name: float(evaluator.evaluate(scored)) for name, evaluator in evaluators.items()}
            metric_rows.append((model_name, metrics["mae"], metrics["rmse"], metrics["r2"]))
            fitted_models[model_name] = fitted
            print(f"{model_name} | MAE={metrics['mae']:.3f} | RMSE={metrics['rmse']:.3f} | R2={metrics['r2']:.4f}")

        best_name = min(metric_rows, key=lambda row: row[1])[0]
        best_model = fitted_models[best_name]
        metrics_df = spark.createDataFrame(metric_rows, ["model", "MAE", "RMSE", "R2"])
        output = best_model.transform(test)
        predictions = output.select(
            "pickup_date", "pickup_zone_id", "dropoff_zone_id", "trip_distance", "pickup_hour", "label", "prediction"
        )
        best_model.write().overwrite().save(f"{model_root}/model")
        metrics_df.write.mode("overwrite").parquet(f"{model_root}/metrics")
        predictions.write.mode("overwrite").parquet(f"{model_root}/predictions")
        print(
            f"Meilleur modèle={best_name} | cible={target} | train={train_count:,} | test={test_count:,} "
            f"({test_date}) | artefacts={model_root}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
