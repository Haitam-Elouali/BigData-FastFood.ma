#!/usr/bin/env python3
"""Partie 3 - Spark SQL et DataFrames.

  1. lecture JSON avec schéma explicite (StructType, sans inférence) ;
  2. CA par ville en DataFrame, puis en SQL (createOrReplaceTempView) ;
  3. jointure au référentiel restaurants : CA par catégorie et par ville ;
  4. UDF distance_band vs when/otherwise (comparaison de performance) ;
  5. écriture Parquet partitionnée par ville dans lake/silver/orders_history ;
  6. explain(True) sur la jointure (plan logique, plan Catalyst, jointure physique) ;
  7. comparaison RDD / DataFrame / SQL à partir de temps mesurés.

Lancement :
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie3_sql.py
"""

from __future__ import annotations

import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (
    ORDERS_HISTORY_PARQUET,
    build_spark,
    banner,
    distance_band_col,
    read_orders_history,
    read_restaurants,
)


def chrono(label: str, func):
    start = time.perf_counter()
    result = func()
    elapsed = time.perf_counter() - start
    print(f"[temps] {label:<52}: {elapsed:6.2f} s")
    return result, elapsed


@F.udf(StringType())
def distance_band_udf(distance_km):
    """UDF Python : logique métier opaque pour Catalyst."""
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


def main() -> None:
    spark = build_spark("FastFood-03-SQL", extras=("s3",))
    timings: dict[str, float] = {}

    banner("PARTIE 3 - Spark SQL / DataFrames")

    # ------------------------------------------------------------------ 1
    orders = read_orders_history(spark)
    restaurants = read_restaurants(spark)

    print("Schéma explicite des commandes :")
    orders.printSchema()
    print(f"Commandes   : {orders.count()}")
    print(f"Restaurants : {restaurants.count()}")

    delivered = orders.filter(F.col("status") == "DELIVERED").cache()
    delivered.count()

    # ------------------------------------------------------------------ 2
    ca_df = (
        delivered.groupBy("city")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_commandes"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen"),
        )
        .orderBy(F.desc("ca_mad"))
    )

    ca_df_result, timings["DataFrame"] = chrono(
        "CA par ville - API DataFrame", lambda: ca_df.collect()
    )

    delivered.createOrReplaceTempView("orders_delivered")
    ca_sql_query = """
        SELECT city,
               ROUND(SUM(amount_mad), 2) AS ca_mad,
               COUNT(*)                  AS nb_commandes,
               ROUND(AVG(amount_mad), 2) AS panier_moyen
        FROM orders_delivered
        GROUP BY city
        ORDER BY ca_mad DESC
    """
    ca_sql_result, timings["SQL"] = chrono(
        "CA par ville - Spark SQL", lambda: spark.sql(ca_sql_query).collect()
    )

    banner("CA par ville (identique en DataFrame et en SQL)")
    spark.sql(ca_sql_query).show(truncate=False)
    assert [r["city"] for r in ca_df_result] == [r["city"] for r in ca_sql_result]

    # ------------------------------------------------------------------ 3
    restaurants_ref = restaurants.select(
        "restaurant_id",
        "name",
        "category",
        F.col("city").alias("restaurant_city"),
        "latitude",
        "longitude",
    )
    enriched = (
        delivered.join(restaurants_ref, "restaurant_id", "left")
        .withColumn("distance_band", distance_band_col())
        .withColumn("event_date", F.to_date("event_time"))
    )

    banner("CA par catégorie et par ville (jointure au référentiel)")
    ca_category = (
        enriched.groupBy("city", "category")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_commandes"),
            F.round(F.avg("distance_km"), 2).alias("distance_moyenne_km"),
        )
        .orderBy("city", F.desc("ca_mad"))
    )
    ca_category.show(30, truncate=False)

    print("Top 5 catégories toutes villes confondues :")
    (
        enriched.groupBy("category")
        .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"))
        .orderBy(F.desc("ca_mad"))
        .show(5, truncate=False)
    )

    # ------------------------------------------------------------------ 4
    banner("UDF distance_band vs when/otherwise")
    _, t_udf = chrono(
        "Répartition par bande - UDF Python",
        lambda: enriched.select(distance_band_udf("distance_km").alias("bande"))
        .groupBy("bande")
        .count()
        .collect(),
    )
    _, t_when = chrono(
        "Répartition par bande - when/otherwise (Catalyst)",
        lambda: enriched.select(distance_band_col("bande"))
        .groupBy("bande")
        .count()
        .collect(),
    )
    timings["UDF"] = t_udf
    timings["when/otherwise"] = t_when
    print(
        f"\nSurcoût de l'UDF : x{t_udf / t_when:.2f} par rapport à when/otherwise."
        "\nL'UDF Python casse le pipeline Catalyst : chaque valeur doit être"
        "\nsérialisée vers un worker Python puis désérialisée (pas de codegen"
        "\nTungsten, pas de pushdown, pas de vectorisation), alors que"
        "\nwhen/otherwise reste une expression JVM compilée."
    )
    enriched.select("distance_band").groupBy("distance_band").count().orderBy(
        "distance_band"
    ).show()

    # ------------------------------------------------------------------ 5
    banner("Écriture Parquet partitionnée par ville -> lake/silver/orders_history")
    silver_cols = [
        "order_id", "restaurant_id", "customer_id", "city", "status",
        "amount_mad", "items_count", "distance_km", "courier_id",
        "event_time", "event_date", "distance_band", "category", "name",
    ]
    (
        enriched.select(*silver_cols)
        .write.mode("overwrite")
        .partitionBy("city")
        .parquet(ORDERS_HISTORY_PARQUET)
    )
    print(f"Parquet écrit dans {ORDERS_HISTORY_PARQUET}, partitions :")
    (
        spark.read.parquet(ORDERS_HISTORY_PARQUET)
        .groupBy("city")
        .count()
        .orderBy("city")
        .show()
    )

    # ------------------------------------------------------------------ 6
    banner("explain(True) : plan logique, plan Catalyst, plan physique")
    join_query = (
        delivered.join(restaurants_ref, "restaurant_id", "left")
        .groupBy("category")
        .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"))
        .orderBy(F.desc("ca_mad"))
    )
    join_query.explain(True)

    print(
        "\nLecture du plan :\n"
        "  == Parsed Logical Plan ==      : l'arbre tel qu'écrit (non optimisé).\n"
        "  == Analyzed Logical Plan ==    : types et colonnes résolus via le Catalog.\n"
        "  == Optimized Logical Plan ==   : règles Catalyst (pushdown du filtre\n"
        "      status='DELIVERED' sous la jointure, projection pruning, réécriture\n"
        "      des agrégats).\n"
        "  == Physical Plan ==            : BroadcastHashJoin attendu, le\n"
        "      référentiel (200 lignes) étant sous spark.sql.autoBroadcastJoinThreshold\n"
        "      (10 Mo) ; sinon SortMergeJoin avec Exchange+Sort des deux côtés.\n"
        "      AdaptiveSparkPlan isFinalPlan=false : AQE peut encore replanifier."
    )

    # ------------------------------------------------------------------ 7
    banner("Comparaison des temps d'exécution")
    rdd_events = spark.sparkContext.textFile(
        "s3a://lake/bronze/history/orders_history.jsonl"
    )

    def rdd_ca():
        import json

        return (
            rdd_events.map(json.loads)
            .filter(lambda e: e["status"] == "DELIVERED")
            .map(lambda e: (e["city"], float(e["amount_mad"] or 0)))
            .reduceByKey(lambda a, b: a + b)
            .collect()
        )

    _, timings["RDD"] = chrono("CA par ville - API RDD (référence)", rdd_ca)

    print(f"\n{'API':<18}{'Temps (s)':>12}")
    print("-" * 30)
    for api in ("RDD", "DataFrame", "SQL"):
        print(f"{api:<18}{timings[api]:>12.2f}")
    print(
        "\nRDD : objets Python, sérialisation JVM<->Python à chaque étape,\n"
        "      pas d'optimiseur (le graphe est celui écrit par le développeur).\n"
        "DataFrame/SQL : plan optimisé par Catalyst (predicate pushdown,\n"
        "      projection pruning, choix de jointure) et exécution Tungsten\n"
        "      (codegen, format binaire off-heap). D'où un temps plus faible\n"
        "      et surtout une complexité de code bien moindre.\n"
    )

    spark.stop()


if __name__ == "__main__":
    main()
