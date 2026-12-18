"""Configuration, schémas et helpers partagés par tous les scripts PySpark.

Toutes les constantes sont surchargeables par variables d'environnement, ce qui
permet de lancer le même code depuis Jupyter (réseau Docker) ou depuis l'hôte.
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --------------------------------------------------------------------------- #
# Connexions
# --------------------------------------------------------------------------- #
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")

SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "orders")

# --------------------------------------------------------------------------- #
# Arborescence du Data Lake (cf. énoncé §2.2)
# --------------------------------------------------------------------------- #
LAKE = f"s3a://{LAKE_BUCKET}"
BRONZE = f"{LAKE}/bronze"
SILVER = f"{LAKE}/silver"
GOLD = f"{LAKE}/gold"
CHECKPOINTS = f"{LAKE}/checkpoints"

HISTORY_PATH = f"{BRONZE}/history/orders_history.jsonl"
RESTAURANTS_PATH = f"{BRONZE}/reference/restaurants.json"
ORDERS_RAW = f"{BRONZE}/orders_raw"
ORDERS_HISTORY_PARQUET = f"{SILVER}/orders_history"
ORDERS_CLEAN = f"{SILVER}/orders_clean"
GOLD_KPI = f"{GOLD}/kpi_city_10min"

# Le producteur écrit toujours des timestamps UTC suffixés "Z".
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

# --------------------------------------------------------------------------- #
# Packages Maven (Spark 3.5.0 / Scala 2.12)
# --------------------------------------------------------------------------- #
SPARK_VERSION = "3.5.0"
PACKAGES = {
    "s3": [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ],
    "kafka": [f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"],
    "graphframes": ["graphframes:graphframes:0.8.3-spark3.5-s_2.12"],
    "delta": ["io.delta:delta-spark_2.12:3.2.0"],
}


# --------------------------------------------------------------------------- #
# Schémas explicites (aucune inférence, cf. Partie 3)
# --------------------------------------------------------------------------- #
ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("restaurant_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("city", StringType(), False),
        StructField("status", StringType(), False),
        StructField("amount_mad", DoubleType(), True),
        StructField("items_count", IntegerType(), True),
        StructField("distance_km", DoubleType(), True),
        StructField("courier_id", StringType(), True),
        StructField("event_time", TimestampType(), False),
    ]
)

RESTAURANTS_SCHEMA = StructType(
    [
        StructField("restaurant_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("category", StringType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
    ]
)

# Schéma permissif pour lire restaurants.json quel que soit son format :
# référentiel restaurants OU fichier d'événements (même schéma que orders).
RESTAURANTS_FILE_SCHEMA = StructType(
    list(ORDERS_SCHEMA.fields)
    + [
        StructField("name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
    ]
)


# --------------------------------------------------------------------------- #
# Session Spark
# --------------------------------------------------------------------------- #
def build_spark(
    app_name: str,
    extras: tuple[str, ...] = (),
    delta: bool = False,
    master: str | None = None,
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Crée (ou récupère) une SparkSession connectée au cluster standalone.

    ``extras`` sélectionne les packages Maven à charger : "s3", "kafka",
    "graphframes", "delta". Les jars sont téléchargés dans /tmp/.ivy2, volume
    partagé entre les conteneurs pour ne les télécharger qu'une fois.
    """
    packages: list[str] = []
    for key in extras:
        packages.extend(PACKAGES[key])

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master or SPARK_MASTER)
        .config("spark.jars.ivy", "/tmp/.ivy2")
        # ---- accès S3A vers MinIO ------------------------------------------
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")  # MinIO = path style
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # ---- réglages généraux ---------------------------------------------
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.serializer", "org.apache.spark.serializer.JavaSerializer")
        .config("spark.sql.streaming.schemaInference", "true")
        # ---- alignement Python Driver/Executors -----------------------------
        .config("spark.executorEnv.PYSPARK_PYTHON", os.environ.get("PYSPARK_EXEC_PYTHON", "/usr/bin/python3.8"))
        .config("spark.pyspark.python", os.environ.get("PYSPARK_EXEC_PYTHON", "/usr/bin/python3.8"))
    )

    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    if delta:
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


# --------------------------------------------------------------------------- #
# Lecture des référentiels
# --------------------------------------------------------------------------- #
def read_orders_history(spark: SparkSession) -> DataFrame:
    """Historique batch avec schéma explicite (pas d'inférence)."""
    return spark.read.schema(ORDERS_SCHEMA).option(
        "timestampFormat", TS_FMT
    ).json(HISTORY_PATH)


def read_restaurants(spark: SparkSession) -> DataFrame:
    """Lit le référentiel restaurants en acceptant le schéma présent dans le fichier.

    - si le fichier contient name/category/latitude/longitude : référentiel classique ;
    - sinon (fichier au schéma orders) : on construit une dimension restaurant
      à partir de restaurant_id et city, avec des valeurs par défaut pour les
      champs absents (name = restaurant_id, category = "non_renseignee").
    """
    raw = spark.read.schema(RESTAURANTS_FILE_SCHEMA).json(RESTAURANTS_PATH)
    has_reference_fields = (
        raw.filter(F.col("name").isNotNull() | F.col("category").isNotNull())
        .limit(1)
        .count()
        > 0
    )
    if has_reference_fields:
        return raw.select(
            "restaurant_id", "name", "city", "category", "latitude", "longitude"
        )
    return (
        raw.select(
            "restaurant_id",
            F.col("restaurant_id").alias("name"),
            "city",
            F.lit("non_renseignee").alias("category"),
            "latitude",
            "longitude",
        )
        .dropDuplicates(["restaurant_id"])
    )


def read_silver_orders(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(f"{ORDERS_HISTORY_PARQUET}")


# --------------------------------------------------------------------------- #
# Colonne dérivée distance_band (équivalent Dataframe de l'UDF de la Partie 3)
# --------------------------------------------------------------------------- #
def distance_band_col(alias: str = "distance_band"):
    return (
        F.when(F.col("distance_km") < 2.0, F.lit("court"))
        .when(F.col("distance_km") <= 5.0, F.lit("moyen"))
        .otherwise(F.lit("long"))
        .alias(alias)
    )


# --------------------------------------------------------------------------- #
# Confort d'affichage
# --------------------------------------------------------------------------- #
def banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}\n{title}\n{line}", flush=True)


@contextmanager
def timer(label: str):
    """Mesure une durée d'exécution (déclenche l'action à l'intérieur du bloc)."""
    start = time.perf_counter()
    try:
        yield
    finally:
        print(f"[temps] {label} : {time.perf_counter() - start:.2f} s", flush=True)
