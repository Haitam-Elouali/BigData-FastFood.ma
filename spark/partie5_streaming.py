#!/usr/bin/env python3
"""Partie 5 - Structured Streaming depuis Kafka (première approche).

Quatre requêtes concurrentes sur le topic `orders` :
  q1. flux brut parsé  -> sink console (append) ;
  q2. flux brut        -> lake/bronze/orders_raw (JSON) avec checkpoint dédié ;
  q3. nombre de commandes par ville et par statut -> console (complete) ;
  q4. agrégat fenêtré 10 min avec watermark 10 min -> console (append),
      pour observer ce que devient un événement arrivé en retard.

Lancement (producteur à 20 evt/s dans un autre terminal) :
    docker compose exec jupyter python /home/jovyan/work/producer.py \
        --mode kafka --bootstrap kafka:9092 --rate 20
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie5_streaming.py --duration 120
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from common import (
    CHECKPOINTS,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    ORDERS_RAW,
    ORDERS_SCHEMA,
    TS_FMT,
    banner,
    build_spark,
)

WATERMARK = "10 minutes"


def read_orders_stream(spark):
    """source Kafka -> DataFrame typé (from_json, schéma explicite)."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(
        F.from_json(
            F.col("value").cast("string"), ORDERS_SCHEMA, {"timestampFormat": TS_FMT}
        ).alias("o"),
        "topic",
        "partition",
        "offset",
        "timestamp",
    ).select("o.*", "topic", "partition", "offset", "timestamp")
    return parsed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--duration", type=int, default=90,
        help="durée d'exécution en secondes (0 = jusqu'à Ctrl+C)",
    )
    args = parser.parse_args()

    spark = build_spark("FastFood-05-Streaming", extras=("s3", "kafka"))
    banner("PARTIE 5 - Structured Streaming Kafka -> console / Bronze")

    parsed = read_orders_stream(spark)

    # ------------------------------------------------------------------ q1
    q1 = (
        parsed.select(
            "order_id", "city", "status", "amount_mad", "distance_km",
            "courier_id", "event_time", "partition", "offset",
        )
        .writeStream.format("console")
        .option("truncate", False)
        .option("numRows", 5)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", f"{CHECKPOINTS}/q1_console_raw")
        .start()
    )

    # ------------------------------------------------------------------ q2
    q2 = (
        parsed.select(
            "order_id", "restaurant_id", "customer_id", "city", "status",
            "amount_mad", "items_count", "distance_km", "courier_id",
            "event_time", "topic", "partition", "offset",
        )
        .writeStream.format("json")
        .option("path", ORDERS_RAW)
        .option("checkpointLocation", f"{CHECKPOINTS}/q2_bronze_orders_raw")
        .outputMode("append")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # ------------------------------------------------------------------ q3
    q3 = (
        parsed.withWatermark("event_time", WATERMARK)
        .groupBy("city", "status")
        .count()
        .writeStream.format("console")
        .option("truncate", False)
        .option("numRows", 40)
        .outputMode("complete")
        .option("checkpointLocation", f"{CHECKPOINTS}/q3_city_status")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # ------------------------------------------------------------------ q4
    q4 = (
        parsed.withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
        )
        .writeStream.format("console")
        .option("truncate", False)
        .option("numRows", 30)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINTS}/q4_window_watermark")
        .trigger(processingTime="20 seconds")
        .start()
    )

    print(
        f"\n4 requêtes actives sur le topic '{KAFKA_TOPIC}' :\n"
        "  q1 console append   -> flux typé\n"
        f"  q2 JSON             -> {ORDERS_RAW}\n"
        "  q3 console complete -> nb commandes par ville/statut\n"
        "  q4 console append   -> fenêtre 10 min + watermark 10 min\n"
        "Spark UI : http://localhost:4040 (onglet Structured Streaming).\n"
    )

    try:
        if args.duration > 0:
            print(f"Exécution pendant {args.duration} s...")
            time.sleep(args.duration)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nInterruption demandée.")
    finally:
        for query in (q1, q2, q3, q4):
            if query.isActive:
                query.stop()
        print("Requêtes arrêtées.")

    banner("Ce qu'il faut retenir du watermark")
    print(
        "Le watermark vaut max(event_time vu) - 10 min. Un événement dont\n"
        "l'event_time est antérieur à cette borne est considéré comme trop\n"
        "en retard : il n'est PAS intégré à l'agrégat fenêtré (q4), et l'état\n"
        "des fenêtres entièrement en dessous de la borne est libéré.\n"
        "Avec le producteur, ~5 % des événements arrivent avec 1 à 15 min de\n"
        "retard : ceux dont le retard dépasse 10 min sont ignorés par q4.\n"
        "En mode append, une fenêtre n'est émise qu'une fois définitivement\n"
        "close (watermark passée) : c'est ce qui donne un résultat stable.\n"
    )

    spark.stop()


if __name__ == "__main__":
    main()
