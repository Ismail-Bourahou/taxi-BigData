"""Segmente les zones selon la moyenne quotidienne des départs sur des dates données."""

import argparse
import re

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F
from pyspark.sql import Window

from spark_common import create_spark


SILVER_PATH = "s3a://silver/trips/"


def parse_dates(raw):
    dates = sorted({value.strip() for value in raw.split(",") if value.strip()})
    if len(dates) < 3 or any(not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) for value in dates):
        raise ValueError("Fournissez au moins trois dates valides au format AAAA-MM-JJ.")
    if len({value[:7] for value in dates}) != 1:
        raise ValueError("Toutes les dates doivent appartenir au même mois.")
    return dates


def safe_run_id(value):
    return re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_")[:100] or "manual_run"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dates", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    dates = parse_dates(args.dates)
    run_id = safe_run_id(args.run_id)
    output_root = f"s3a://models/nyc-taxi-demand-kmeans/runs/{run_id}"
    spark = create_spark(f"Taxi-Zone-Demand-KMeans-{run_id}")
    spark.sparkContext.setLogLevel("WARN")
    scaled = None
    try:
        silver = spark.read.format("hudi").load(SILVER_PATH)
        required = ["pickup_date", "source_month", "PULocationID", "pickup_zone", "pickup_borough"]
        missing = [column for column in required if column not in silver.columns]
        if missing:
            raise ValueError(f"Colonnes Silver manquantes : {missing}")
        trips = (
            silver.filter(F.col("source_month") == dates[0][:7])
            .filter(F.to_date("pickup_date").isin(dates))
            .filter(F.col("PULocationID").isNotNull() & ~F.col("PULocationID").isin(264, 265))
        )
        observed = {row["day"] for row in trips.select(F.date_format("pickup_date", "yyyy-MM-dd").alias("day")).distinct().collect()}
        missing_dates = sorted(set(dates) - observed)
        if missing_dates:
            raise ValueError(f"Aucun départ Silver pour ces dates : {missing_dates}")

        zone_demand = (
            trips.groupBy("PULocationID", "pickup_zone", "pickup_borough")
            .agg(F.count(F.lit(1)).alias("total_trips"))
            .withColumn("avg_daily_trips", F.col("total_trips") / F.lit(float(len(dates))))
            .withColumn("log_avg_daily_trips", F.log1p("avg_daily_trips"))
        )
        zone_count = zone_demand.count()
        if zone_count < 8:
            raise ValueError(f"Il faut au moins 8 zones pour tester K=2..8; trouvé : {zone_count}")

        features = VectorAssembler(
            inputCols=["log_avg_daily_trips"], outputCol="features", handleInvalid="error"
        ).transform(zone_demand)
        scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True)
        scaler_model = scaler.fit(features)
        scaled = scaler_model.transform(features).cache()

        evaluator = ClusteringEvaluator(
            featuresCol="scaled_features", predictionCol="prediction",
            metricName="silhouette", distanceMeasure="squaredEuclidean",
        )
        results, candidates = [], {}
        for k in range(2, 9):
            model = KMeans(
                k=k, seed=42, featuresCol="scaled_features", predictionCol="prediction",
                maxIter=100, tol=1e-4,
            ).fit(scaled)
            scored = model.transform(scaled)
            silhouette = float(evaluator.evaluate(scored))
            wssse = float(model.summary.trainingCost)
            results.append((k, wssse, silhouette))
            candidates[k] = model
            print(f"K={k} | WSSSE={wssse:.2f} | Silhouette={silhouette:.4f}")

        best_k = max(results, key=lambda row: row[2])[0]
        final_model = candidates[best_k]
        clustered = final_model.transform(scaled).withColumnRenamed("prediction", "cluster")
        labels = (
            clustered.groupBy("cluster")
            .agg(F.avg("avg_daily_trips").alias("mean_daily_demand"))
            .withColumn("demand_level_rank", F.dense_rank().over(Window.orderBy("mean_daily_demand")))
            .withColumn("demand_level", F.concat(F.lit("Niveau "), F.col("demand_level_rank").cast("string")))
            .select("cluster", "demand_level")
        )
        assignments = clustered.join(labels, "cluster").select(
            F.col("PULocationID").alias("PULocationID"),
            F.col("pickup_borough").alias("borough"),
            F.col("pickup_zone").alias("zone_name"),
            "cluster", "demand_level", "total_trips", "avg_daily_trips", "log_avg_daily_trips",
        )

        final_eval = ClusteringEvaluator(
            featuresCol="scaled_features", predictionCol="cluster",
            metricName="silhouette", distanceMeasure="squaredEuclidean",
        )
        final_silhouette = float(final_eval.evaluate(clustered))
        final_model.write().overwrite().save(f"{output_root}/model")
        scaler_model.write().overwrite().save(f"{output_root}/scaler")
        assignments.write.mode("overwrite").parquet(f"{output_root}/zone_clusters")
        spark.createDataFrame(results, ["k", "wssse", "silhouette"]).write.mode("overwrite").parquet(
            f"{output_root}/k_metrics"
        )
        print(f"K retenu={best_k} | Silhouette final={final_silhouette:.4f} | zones={zone_count} | artefacts={output_root}")
    finally:
        if scaled is not None:
            scaled.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
