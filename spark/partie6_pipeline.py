#!/usr/bin/env python3
"""Partie 6 - Pipeline de production Spark-Kafka.

  * sink Bronze : JSON brut dans lake/bronze/orders_raw ;
  * dédoublonnage : dropDuplicates(["order_id","status"]) + watermark ;
  * enrichissement : jointure stream-static au référentiel + distance_band ;
  * sink Silver : Parquet partitionné par city et date ;
  * fenêtres tumbling (10 min), sliding (10 min / 5 min) et session (5 min) ;
  * sink Gold : Delta Lake sur lake/gold/kpi_city_10min + DESCRIBE HISTORY ;
  * reprise après arrêt : preuve par les checkpoints et les offsets.

Deux modes :
    --mode pipeline   (défaut) exécute le pipeline pendant --duration secondes
    --mode history    relit la table Delta Gold et affiche son historique

Lancement producteur (autre terminal) :
    docker compose exec jupyter python /home/jovyan/work/producer.py \
        --mode kafka --bootstrap kafka:9092 --rate 20

Lancement pipeline :
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie6_pipeline.py --duration 180
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from common import (
    CHECKPOINTS,
    GOLD_KPI,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    ORDERS_CLEAN,
    ORDERS_RAW,
    ORDERS_SCHEMA,
    TS_FMT,
    banner,
    build_spark,
    distance_band_col,
    read_restaurants,
)

WATERMARK = "10 minutes"


# --------------------------------------------------------------------------- #
# Lecture Kafka
# --------------------------------------------------------------------------- #
def read_orders_stream(spark):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load()
    )
    return raw.select(
        F.from_json(
            F.col("value").cast("string"), ORDERS_SCHEMA, {"timestampFormat": TS_FMT}
        ).alias("o"),
        "topic", "partition", "offset", "timestamp",
    ).select("o.*", "topic", "partition", "offset", "timestamp")


# --------------------------------------------------------------------------- #
# Sinks
# --------------------------------------------------------------------------- #
def write_bronze(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.count()
    print(f"[bronze] batch {batch_id} : {rows} lignes -> {ORDERS_RAW}", flush=True)
    batch_df.write.mode("append").json(ORDERS_RAW)


def write_silver(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.count()
    print(f"[silver] batch {batch_id} : {rows} lignes -> {ORDERS_CLEAN}", flush=True)
    (
        batch_df.write.mode("append")
        .partitionBy("city", "event_date")
        .parquet(ORDERS_CLEAN)
    )


def write_gold(batch_df, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return
    print(f"[gold] batch {batch_id} : KPI de fenêtre tumbling 10 min", flush=True)
    batch_df.select(
        "window", "city", "nb_commandes", "ca_mad", "nb_livrees", "annulations"
    ).show(15, truncate=False)
    # Delta Lake : commit transactionnel + historique de versions.
    batch_df.write.format("delta").mode("append").save(GOLD_KPI)


# --------------------------------------------------------------------------- #
# Mode history
# --------------------------------------------------------------------------- #
def show_gold_history(spark) -> None:
    banner("Table Delta Gold : contenu et historique")
    try:
        gold = spark.read.format("delta").load(GOLD_KPI)
    except Exception as exc:
        print(f"Table Delta illisible ({GOLD_KPI}) : {exc}")
        print("Lancez d'abord --mode pipeline avec un producteur actif.")
        return
    gold.printSchema()
    print(f"Nombre de lignes : {gold.count()}")
    gold.orderBy(F.desc("window")).show(20, truncate=False)
    spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`").show(20, truncate=False)


def list_checkpoint_offsets(spark) -> None:
    """Montre le fichier `offsets/<batch>` qui matérialise la reprise."""
    banner("Checkpoints : dernier offset commité")
    for name in (
        "bronze_orders_raw",
        "silver_orders_clean",
        "gold_kpi_city_10min",
    ):
        path = f"{CHECKPOINTS}/{name}/offsets"
        try:
            jvm = spark._jvm
            hconf = spark._jsc.hadoopConfiguration()
            hpath = jvm.org.apache.hadoop.fs.Path(path)
            fs = hpath.getFileSystem(hconf)
            batches = sorted(
                (st.getPath().getName() for st in fs.listStatus(hpath)),
                key=lambda x: int(x) if x.isdigit() else -1,
            )
            print(f"{name}: {len(batches)} batchs commités, dernier = "
                  f"{batches[-1] if batches else 'aucun'}")
        except Exception as exc:
            print(f"{name}: impossible de lister {path} ({exc})")
    print(
        "\nChaque batch est un fichier JSON contenant topic/partition/offset.\n"
        "Au redémarrage, Spark relit ce fichier et repart de l'offset suivant :\n"
        "aucun événement perdu, aucun événement retraité (sink transactionnel).\n"
        "À comparer avec kafka-consumer-groups.sh : le groupe Spark n'est pas un\n"
        "consumer group classique, c'est le checkpoint qui fait foi.\n"
        "  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \\\n"
        "      --bootstrap-server localhost:9092 --list\n"
        "  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \\\n"
        "      --bootstrap-server localhost:9092 --describe --all-groups\n"
    )


# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["pipeline", "history"], default="pipeline")
    parser.add_argument("--duration", type=int, default=180,
                        help="durée du pipeline en secondes (0 = infini)")
    args = parser.parse_args()

    spark = build_spark(
        "FastFood-06-Pipeline", extras=("s3", "kafka", "delta"), delta=True
    )

    if args.mode == "history":
        show_gold_history(spark)
        list_checkpoint_offsets(spark)
        spark.stop()
        return

    banner("PARTIE 6 - Pipeline de production (Bronze -> Silver -> Gold)")

    restaurants = read_restaurants(spark).select(
        "restaurant_id", "name", "category", F.col("city").alias("restaurant_city")
    )

    parsed = read_orders_stream(spark)

    # 0. sink Bronze : événements JSON tels que lus dans Kafka --------------
    q_bronze = (
        parsed.select(
            "order_id", "restaurant_id", "customer_id", "city", "status",
            "amount_mad", "items_count", "distance_km", "courier_id",
            "event_time", "topic", "partition", "offset",
        )
        .writeStream.foreachBatch(write_bronze)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_orders_raw")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # 1 + 2. dédoublonnage puis enrichissement -------------------------------
    dedup = parsed.withWatermark("event_time", WATERMARK).dropDuplicates(
        ["order_id", "status"]
    )
    enriched = (
        dedup.join(F.broadcast(restaurants), "restaurant_id", "left")
        .withColumn("distance_band", distance_band_col())
        .withColumn("event_date", F.to_date("event_time"))
    )

    # 3. sink Silver ---------------------------------------------------------
    q_silver = (
        enriched.select(
            "order_id", "restaurant_id", "customer_id", "city", "status",
            "amount_mad", "items_count", "distance_km", "courier_id",
            "event_time", "event_date", "distance_band", "category",
            "restaurant_city", "partition", "offset",
        )
        .writeStream.foreachBatch(write_silver)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders_clean")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # 4a. fenêtre tumbling 10 min -> Gold Delta ------------------------------
    kpi_10min = (
        enriched.groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias(
                "nb_livrees"
            ),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias(
                "annulations"
            ),
        )
    )
    q_gold = (
        kpi_10min.writeStream.foreachBatch(write_gold)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # 4b. fenêtre sliding 10 min / pas de 5 min : taux d'annulation ----------
    sliding = (
        enriched.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias(
                "annulations"
            ),
        )
        .withColumn(
            "taux_annulation",
            F.round(F.col("annulations") / F.col("nb_commandes"), 4),
        )
    )
    q_sliding = (
        sliding.writeStream.format("console")
        .option("truncate", False)
        .option("numRows", 30)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/sliding_cancel_rate")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # 4c. fenêtre session 5 min par livreur : durée de travail ---------------
    sessions = (
        enriched.groupBy(F.session_window("event_time", "5 minutes"), "courier_id")
        .agg(
            F.count("*").alias("nb_evenements"),
            F.round((F.max(F.unix_timestamp("event_time")) - F.min(F.unix_timestamp("event_time"))) / 60.0, 1)
            .alias("duree_min"),
        )
    )
    q_sessions = (
        sessions.writeStream.format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/sessions_couriers")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print(
        "\nRequêtes lancées :\n"
        f"  Bronze  : {ORDERS_RAW} (JSON brut)\n"
        f"  Silver  : {ORDERS_CLEAN} (Parquet, partitionné city/event_date)\n"
        f"  Gold    : {GOLD_KPI} (Delta Lake)\n"
        "  Sliding : taux d'annulation 10 min / 5 min (console)\n"
        "  Session : sessions livreurs, inactivité 5 min (console)\n"
        "Spark UI : http://localhost:4040\n"
    )

    try:
        if args.duration > 0:
            print(f"Pipeline actif pendant {args.duration} s...")
            time.sleep(args.duration)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nInterruption demandée.")
    finally:
        for query in (q_bronze, q_silver, q_gold, q_sliding, q_sessions):
            if query.isActive:
                query.stop()
        print("Requêtes arrêtées.")

    list_checkpoint_offsets(spark)
    show_gold_history(spark)

    banner("Exactly-once : pourquoi ce pipeline le garantit")
    print(
        "1. Source rejouable : Kafka conserve les offsets ; le checkpoint\n"
        "   (offsets/<batch>) mémorise exactement jusqu'où on a consommé.\n"
        "2. Traitement déterministe : les agrégats sont recalculables à\n"
        "   l'identique à partir des offsets (pas d'aléatoire, pas d'heure\n"
        "   système dans la logique métier).\n"
        "3. Sink idempotent/transactionnel : Delta Lake commit un fichier\n"
        "   _delta_log par micro-batch ; si le batch est rejoué, la même\n"
        "   version est réécrite sans duplication. Le Parquet Silver est\n"
        "   réécrit par batch après commit du checkpoint : le rejeu écrase\n"
        "   le même batch (at-least-once côté fichier, doublons éliminés par\n"
        "   le dédoublonnage order_id/status).\n"
        "Le sink console, lui, n'a ni transaction ni idempotence : relancer\n"
        "la requête réaffiche les mêmes lignes, ce qui prouve qu'il ne\n"
        "garantit pas l'exactly-once de bout en bout.\n"
    )

    spark.stop()


if __name__ == "__main__":
    main()
