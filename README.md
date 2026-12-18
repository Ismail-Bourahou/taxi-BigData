# NYC Taxi Analytics Big Data

I built a local data pipeline to answer two questions about New York City yellow taxis: **Where do passengers start their trips, and when is demand highest?** I replayed three months of historical trip records through Kafka, processed them with PySpark, and built hourly and daily demand tables in Apache Hudi.

The January–March 2026 run started with **11,077,206 source rows**. After deduplication and filtering, **11,059,964 trips** contributed to the demand analysis.

## What the data showed

The [Spark SQL analysis](notebooks/08_gold_aggregation.ipynb) found that:

- **6–7 p.m.** was the busiest pickup hour across the quarter, with 802,011 trips. The next busiest was 5–6 p.m., with 748,144.
- **Upper East Side South** led all pickup zones with 479,825 trips, followed by Upper East Side North with 449,683.
- The average valid fare was **$18.11 in Manhattan** and **$48.55 in Queens**, grouped by pickup borough.

Here, demand means recorded pickups. The data cannot tell us how many people tried to hail a taxi and never got one.

## How the pipeline works

```mermaid
flowchart LR
    A[Monthly Parquet files] -->|PyArrow producer| B[Kafka: trajets]
    B -->|Spark Structured Streaming| C[Bronze: Parquet]
    C -->|Monthly PySpark jobs| D[Silver: Hudi trips]
    Z[Taxi zone lookup] --> D
    D -->|Spark SQL| E[Gold: hourly demand]
    E -->|Daily rollup| F[Gold: daily demand]
```

Kafka carries events replayed from historical files. Spark streams those events into Bronze, then processes Silver and Gold in monthly batches. MinIO stores the three layers and the streaming checkpoints.

| Layer | MinIO path | Contents | Partition |
| --- | --- | --- | --- |
| Bronze | `s3a://bronze/trips/` | Received events, source file and row, Kafka partition and offset | Source month |
| Silver | `s3a://silver/trips/` | Deduplicated trips, zone names, time features and quality flags | Pickup date |
| Gold hourly | `s3a://gold/demand_by_zone_hour/` | Pickup counts and metric totals by zone, date and hour | Source month |
| Gold daily | `s3a://gold/demand_by_zone_day/` | Daily totals by pickup zone, calculated from the hourly table | Source month |

### Handling retries and incomplete records

The producer hashes the source filename and row number with SHA-256 to create `trip_id`. Replaying the same file in the same order produces the same IDs. This catches repeated deliveries of a source row, but identical trips at different row positions still have distinct IDs.

Bronze keeps every delivery. Silver removes repeated IDs, corrupt records and missing IDs. It keeps pickups within the source month that have a matching pickup zone and excludes location IDs 264 and 265.

A trip with an invalid fare can still count toward demand. Silver flags duration, distance, fare and total amount separately. Gold stores sums and valid observation counts so that each average uses the correct denominator, even when combining hours with very different trip volumes.

## Run locally

### 1. Prepare the inputs

Install Docker with Docker Compose v2. The image includes Spark 3.5.1, Python and JupyterLab. The first run needs internet access to download images, Python packages and Spark connectors.

Download the January, February and March 2026 **Yellow Taxi Trip Records** from the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Place the files under `data/raw/`. The [taxi zone lookup](data/reference/taxi_zone_lookup.csv) is included in the repository.

```text
data/
├── raw/
│   ├── yellow_tripdata_2026-01.parquet
│   ├── yellow_tripdata_2026-02.parquet
│   └── yellow_tripdata_2026-03.parquet
└── reference/
    └── taxi_zone_lookup.csv
```

### 2. Configure and start the services

From the repository root in PowerShell, create a local configuration file if you do not already have one:

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

Set `minio_user` and `minio_psw` in `.env` to your own username and password. Compose passes them to MinIO and Jupyter as `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD`. Git ignores `.env` and the raw datasets.

```powershell
docker compose config --quiet
docker compose build notebook
docker compose up -d
docker compose ps
```

The notebook build creates the `taxi-spark:3.5.1` image shared by Jupyter, the Spark master and the worker.

| Service | Default local address |
| --- | --- |
| JupyterLab | [localhost:8890](http://localhost:8890/lab) |
| Spark master | [localhost:8081](http://localhost:8081) |
| Spark worker | [localhost:8082](http://localhost:8082) |
| Spark application UI | [localhost:4041](http://localhost:4041) while a session is active |
| MinIO console | [localhost:9011](http://localhost:9011) |

Jupyter runs without a token and is bound to localhost. Keep it local. Kafka is available inside the Compose network at `kafka:9092`.

### 3. Run the notebooks

Open `/workspace/notebooks` in JupyterLab. Run the notebooks in stages. The producer includes sample publishes, and the streaming notebook includes stop and recovery tests.

| Notebook | What to do |
| --- | --- |
| [01 · Environment test](notebooks/01_environment_test.ipynb) | Check connectivity and test Spark, Kafka, MinIO, Hudi and MLlib on sample data. |
| [02 · Data exploration](notebooks/02_data_exploration.ipynb) | Compare monthly schemas and examine missing values, duplicates, outliers and pickup patterns. |
| [03 · MinIO setup](notebooks/03_minio_setup.ipynb) | Create the buckets, upload the zone lookup and verify Spark can read and write through S3A. |
| [04 · Kafka ingestion](notebooks/04_kafka_ingestion.ipynb) | Create the three-partition `trajets` topic and publish a small sample. Pause before the large publishes. |
| [05 · Spark configuration](notebooks/05_spark_configuration.ipynb) | Verify Kafka parsing, streaming and Hudi writes on the sample. Stop this Spark session before starting Bronze. |
| [06 · Bronze ingestion](notebooks/06_bronze_ingestion.ipynb) | Start the checkpointed Parquet stream. Follow the full-load steps below. |
| [07 · Silver transformation](notebooks/07_silver_transformation.ipynb) | Process each month and inspect the trip and quality counts. |
| [08 · Gold aggregation](notebooks/08_gold_aggregation.ipynb) | Build both demand tables, compare totals and run the analytical SQL queries. |

**For the full load**, keep notebook 06 open with `bronze_query.isActive` returning `True`. If you ran the recovery test, restart the write stream using the same checkpoint. In notebook 04, run the full publication loop over the three files. Once the producer finishes, return to 06 and run `bronze_query.processAllAvailable()` before stopping the stream. Check the final counts before moving to Silver.

Spark saves its progress at `s3a://checkpoints/kafka_to_bronze/`. Restarting with that checkpoint resumes consumption. Running the producer again publishes additional events.

## Validation

These figures come from the saved notebook outputs. The recorded Bronze run contains **11,177,556 events** and **11,077,206 distinct IDs**. The 100,350 extra deliveries reflect sample and repeat publishes. The event count can vary with the test cells you run.

Both Gold tables reproduce the Silver trip counts for every month. To check this, compare the number of Silver rows with `SUM(trip_count)` in each Gold table. Counting Gold rows measures groups, not trips.

| Month | Silver trips | Hourly Gold trips | Daily Gold trips |
| --- | ---: | ---: | ---: |
| January 2026 | 3,718,952 | 3,718,952 | 3,718,952 |
| February 2026 | 3,394,829 | 3,394,829 | 3,394,829 |
| March 2026 | 3,946,183 | 3,946,183 | 3,946,183 |
| **Total** | **11,059,964** | **11,059,964** | **11,059,964** |

To finish, save the notebooks, stop any active streaming queries and Spark sessions, then run `docker compose stop`. The Kafka and MinIO volumes remain available for the next session.

## Modèles et tableau de bord

Les notebooks complémentaires utilisent les tables Silver pour l'analyse prédictive :

| Notebook | Objectif |
| --- | --- |
| `9_MLlib.ipynb` | Exploration MLlib et segmentation de profils de demande par zone. |
| `10_regression_duree.ipynb` | Comparer une régression linéaire et une forêt aléatoire pour estimer la durée d'un trajet. Le notebook utilise trois jours sélectionnables de janvier 2026. |
| `11_kmeans_zones_demande.ipynb` | Regrouper les zones par niveau moyen de départs avec K-Means sur trois jours sélectionnés de janvier 2026. |
| `12_regression_tarif.ipynb` | Comparer deux modèles de régression pour estimer le tarif (`fare_amount`) sur trois jours sélectionnables de janvier 2026. |

Les notebooks `10` à `12` lisent les données dans `s3a://silver/trips/`. Exécutez d'abord les étapes Bronze et Silver ci-dessus. Les périodes de trois jours sont définies dans `SELECTED_DATES` et peuvent être modifiées dans chaque notebook.

Le dashboard Streamlit propose des filtres interactifs par mois, arrondissement, date, heure et week-end, ainsi que des vues temporelles, géographiques et financières. Dans l’onglet Zones, une carte interactive colore les polygones des zones TLC selon les départs, la durée moyenne ou le revenu. Elle utilise les géométries publiques NYC Open Data, conservées dans `data/reference/taxi_zones.geojson`. Pour le construire et le démarrer :

```powershell
docker compose build dashboard
docker compose up -d dashboard
```

Il est disponible sur [localhost:8501](http://localhost:8501). Le dashboard lit Silver depuis MinIO via Spark.
