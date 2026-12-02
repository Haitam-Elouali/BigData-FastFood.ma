#!/usr/bin/env python3
"""Partie 2 - Traitement batch avec SparkCore (API RDD).

Lit l'historique JSONL de la couche Bronze et calcule, en RDD :
  1. le chiffre d'affaires des commandes DELIVERED par ville ;
  2. le panier moyen par ville (somme + compteur en UN seul passage) ;
  3. le top 5 des restaurants par nombre de commandes livrées ;
  4. le lineage (toDebugString) et la distinction transformations / actions.

Lancement :
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie2_rdd.py
"""

from __future__ import annotations

import json

from pyspark import StorageLevel

from common import HISTORY_PATH, build_spark, banner, timer


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #
def parse_line(line: str) -> dict | None:
    """Parse une ligne JSON ; ignore les lignes corrompues (robustesse)."""
    try:
        event = json.loads(line)
    except (ValueError, TypeError):
        return None
    if not isinstance(event, dict) or "order_id" not in event:
        return None
    return event


def main() -> None:
    spark = build_spark("FastFood-02-RDD", extras=("s3",))
    sc = spark.sparkContext

    banner("PARTIE 2 - SparkCore (RDD)")

    # 1. Création du RDD : une partition par bloc HDFS/S3 (lazy, aucun job).
    lines = sc.textFile(HISTORY_PATH)
    events = lines.map(parse_line).filter(lambda e: e is not None)

    # 2. Filtrage des commandes livrées.
    delivered = events.filter(lambda e: e.get("status") == "DELIVERED")

    print(f"Nombre d'événements lus      : {events.count()}")
    print(f"Nombre de commandes livrées  : {delivered.count()}")

    cached = delivered.persist(StorageLevel.MEMORY_AND_DISK)
    cached.count()          # matérialise le cache (action)
    print(f"Partitions du RDD delivered  : {cached.getNumPartitions()}")

    # 3. CA total par ville : map + reduceByKey.
    with timer("CA par ville (reduceByKey + collect)"):
        revenue = (
            cached.map(lambda e: (e["city"], float(e.get("amount_mad") or 0.0)))
            .reduceByKey(lambda a, b: a + b)
            .sortBy(lambda kv: kv[1], ascending=False)
        )
        revenue_rows = revenue.collect()

    # 4. Panier moyen en UN seul passage : (somme, nombre) puis division.
    with timer("Panier moyen par ville (aggregateByKey)"):
        totals = (
            cached.map(lambda e: (e["city"], (float(e.get("amount_mad") or 0.0), 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        )
        # Variante équivalente avec aggregateByKey (mêmes combinaisons) :
        _ = (
            cached.map(lambda e: (e["city"], (float(e.get("amount_mad") or 0.0), 1)))
            .aggregateByKey(
                (0.0, 0),
                lambda acc, v: (acc[0] + v[0], acc[1] + v[1]),
                lambda a, b: (a[0] + b[0], a[1] + b[1]),
            )
            .count()
        )
        avg_rows = totals.mapValues(lambda s: s[0] / s[1]).collect()

    avg_by_city = dict(avg_rows)

    banner("Chiffre d'affaires et panier moyen par ville")
    print(f"{'Ville':<14}{'CA (MAD)':>14}{'Panier moyen':>16}")
    print("-" * 44)
    for city, ca in revenue_rows:
        print(f"{city:<14}{ca:>14,.2f}{avg_by_city.get(city, 0):>16,.2f}")
    print("-" * 44)
    print(f"{'TOTAL':<14}{sum(ca for _, ca in revenue_rows):>14,.2f}")

    # 5. Top 5 des restaurants par nombre de commandes livrées.
    with timer("Top 5 restaurants (takeOrdered)"):
        top5 = (
            cached.map(lambda e: (e["restaurant_id"], 1))
            .reduceByKey(lambda a, b: a + b)
            .takeOrdered(5, key=lambda kv: (-kv[1], kv[0]))
        )
        # Variante demandée par l'énoncé : sortBy puis take.
        top5_bis = (
            cached.map(lambda e: (e["restaurant_id"], 1))
            .reduceByKey(lambda a, b: a + b)
            .sortBy(lambda kv: (-kv[1], kv[0]))
            .take(5)
        )

    banner("Top 5 des restaurants (commandes livrées)")
    for rank, (restaurant_id, count) in enumerate(top5, start=1):
        print(f"{rank}. {restaurant_id} : {count} commandes")
    assert top5 == top5_bis, "takeOrdered et sortBy+take doivent être cohérents"

    # 6. Lineage : quelles transformations sont paresseuses ?
    banner("Lineage du RDD (toDebugString)")
    print(cached.toDebugString().decode("utf-8") if isinstance(cached.toDebugString(), bytes)
          else cached.toDebugString())

    print(
        "\nTransformations (lazy, aucune donnée traitée) :\n"
        "  textFile, map(parse_line), filter(status), map(...), reduceByKey,\n"
        "  sortBy, takeOrdered, persist.\n"
        "Actions (déclenchent un job) :\n"
        "  count(), collect(), take(), sum(), show().\n"
        "reduceByKey provoque un shuffle : les paires (ville, montant) sont\n"
        "redistribuées par partitionneur hash(city) % nbPartitions, ce qui crée\n"
        "une frontière de stage et donc un nouveau stage par action (voir DAG).\n"
        "Si un Executor tombe, Spark rejoue le lineage depuis la dernière\n"
        "partition disponible (ou le cache) au lieu de relire tout le fichier.\n"
    )

    cached.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
