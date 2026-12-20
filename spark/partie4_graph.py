#!/usr/bin/env python3
"""Partie 4 - Analyse de graphes avec GraphFrames.

Graphe biparti client -> restaurant construit depuis la couche Silver.
Affiche uniquement les validations et les résultats des calculs.
"""

from __future__ import annotations

import warnings

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from common import (
    LAKE,
    ORDERS_HISTORY_PARQUET,
    RESTAURANTS_PATH,
    RESTAURANTS_SCHEMA,
    build_spark,
    banner,
)

EXPECTED_RESTAURANTS = 200
EXPECTED_CITIES = {"Casablanca", "Rabat", "Marrakech", "Tanger"}
EXPECTED_CATEGORIES = {"pizza", "tacos", "sushi", "marocain", "burger", "salade"}


def load_and_validate_restaurants(spark):
    banner("VALIDATION DU REFERENTIEL RESTAURANTS")

    restaurants = spark.read.schema(RESTAURANTS_SCHEMA).json(RESTAURANTS_PATH)

    total = restaurants.count()
    distinct_ids = restaurants.select("restaurant_id").distinct().count()
    duplicate_ids = (
        restaurants.groupBy("restaurant_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    invalid_rows = restaurants.filter(
        F.col("restaurant_id").isNull()
        | F.col("name").isNull()
        | F.col("city").isNull()
        | F.col("category").isNull()
        | F.col("latitude").isNull()
        | F.col("longitude").isNull()
    ).count()

    cities = {r["city"] for r in restaurants.select("city").distinct().collect()}
    categories = {
        r["category"] for r in restaurants.select("category").distinct().collect()
    }

    print(f"Fichier MinIO        : {RESTAURANTS_PATH}")
    print(f"Nombre restaurants   : {total}")
    print(f"Identifiants uniques : {distinct_ids}")
    print(f"Doublons ID          : {duplicate_ids}")
    print(f"Lignes invalides     : {invalid_rows}")
    print(f"Villes               : {sorted(cities)}")
    print(f"Catégories           : {sorted(categories)}")

    errors = []
    if total != EXPECTED_RESTAURANTS:
        errors.append(f"{EXPECTED_RESTAURANTS} restaurants attendus, {total} trouvés")
    if distinct_ids != EXPECTED_RESTAURANTS or duplicate_ids > 0:
        errors.append("Les identifiants des restaurants ne sont pas uniques")
    if invalid_rows > 0:
        errors.append("Le référentiel contient des champs obligatoires vides")
    if cities != EXPECTED_CITIES:
        errors.append("Les villes ne correspondent pas aux quatre villes attendues")
    if categories != EXPECTED_CATEGORIES:
        errors.append("Les catégories ne correspondent pas aux six catégories attendues")

    if errors:
        raise ValueError(
            "Référentiel MinIO invalide :\n- "
            + "\n- ".join(errors)
            + "\nRegénérez data/restaurants.json puis copiez-le dans MinIO."
        )

    print("Statut référentiel : VALIDE")
    return restaurants


def load_and_validate_silver(spark, restaurants):
    banner("VALIDATION DES DONNEES SILVER")

    silver = spark.read.parquet(ORDERS_HISTORY_PARQUET)
    print(f"Source Silver       : {ORDERS_HISTORY_PARQUET}")
    print(f"Nombre total lignes : {silver.count()}")

    required_columns = {
        "order_id", "restaurant_id", "customer_id", "city", "status", "amount_mad"
    }
    missing_columns = required_columns - set(silver.columns)
    if missing_columns:
        raise ValueError(f"Colonnes manquantes dans Silver : {sorted(missing_columns)}")
    if "category" not in silver.columns:
        raise ValueError("Colonne category absente de Silver. Relancez la Partie 3.")

    invalid_categories = silver.filter(
        F.col("category").isNull()
        | (~F.col("category").isin(list(EXPECTED_CATEGORIES)))
    ).count()
    if invalid_categories:
        raise ValueError(
            f"{invalid_categories} lignes Silver ont une catégorie incorrecte. "
            "Mettez à jour le référentiel MinIO puis relancez la Partie 3."
        )

    delivered_raw = silver.filter(F.col("status") == "DELIVERED")
    before_dedup = delivered_raw.count()
    delivered = (
        delivered_raw.dropDuplicates(["order_id", "status"])
        .filter(F.col("customer_id").isNotNull() & F.col("restaurant_id").isNotNull())
        .cache()
    )
    after_dedup = delivered.count()

    print(f"Commandes DELIVERED avant dédoublonnage : {before_dedup}")
    print(f"Commandes DELIVERED après dédoublonnage: {after_dedup}")
    print(f"Doublons supprimés                    : {before_dedup - after_dedup}")

    if after_dedup == 0:
        raise ValueError("Aucune commande DELIVERED disponible dans Silver.")

    reference_ids = restaurants.select("restaurant_id").distinct()
    unknown_count = (
        delivered.select("restaurant_id").distinct()
        .join(reference_ids, "restaurant_id", "left_anti")
        .count()
    )
    reference_cities = restaurants.select(
        "restaurant_id", F.col("city").alias("reference_city")
    )
    city_mismatches = (
        delivered.alias("o")
        .join(reference_cities.alias("r"), "restaurant_id", "inner")
        .filter(F.col("o.city") != F.col("r.reference_city"))
        .count()
    )

    print(f"Restaurants inconnus dans Silver : {unknown_count}")
    print(f"Commandes avec ville incohérente  : {city_mismatches}")

    if unknown_count or city_mismatches:
        delivered.unpersist()
        raise ValueError(
            "Les données Silver ne correspondent pas au référentiel. "
            "Régénérez l'historique et relancez les Parties 2 et 3."
        )

    print("Statut Silver : VALIDE")
    return delivered


def build_graph(delivered, restaurants):
    banner("CONSTRUCTION DU GRAPHE CLIENT -> RESTAURANT")

    client_vertices = delivered.select(
        F.col("customer_id").alias("id"),
        F.lit("client").alias("type"),
        F.lit(None).cast("string").alias("ville"),
        F.lit(None).cast("string").alias("categorie"),
    ).dropDuplicates(["id"])

    restaurant_vertices = restaurants.select(
        F.col("restaurant_id").alias("id"),
        F.lit("restaurant").alias("type"),
        F.col("city").alias("ville"),
        F.col("category").alias("categorie"),
    ).dropDuplicates(["id"])

    vertices = client_vertices.unionByName(restaurant_vertices).cache()

    amount_decimal = F.coalesce(
        F.col("amount_mad").cast(DecimalType(18, 2)),
        F.lit(0).cast(DecimalType(18, 2)),
    )

    edges = (
        delivered.groupBy("customer_id", "restaurant_id")
        .agg(
            F.countDistinct("order_id").alias("nb_commandes"),
            F.sum(amount_decimal).alias("montant_total"),
        )
        .select(
            F.col("customer_id").alias("src"),
            F.col("restaurant_id").alias("dst"),
            "nb_commandes",
            "montant_total",
        )
        .cache()
    )

    client_count = client_vertices.count()
    restaurant_count = restaurant_vertices.count()
    vertex_count = vertices.count()
    edge_count = edges.count()
    duplicate_vertices = (
        vertices.groupBy("id").count().filter(F.col("count") > 1).count()
    )

    print(f"Clients          : {client_count}")
    print(f"Restaurants      : {restaurant_count}")
    print(f"Sommets          : {vertex_count}")
    print(f"Arêtes           : {edge_count}")
    print(f"Identifiants de sommets dupliqués : {duplicate_vertices}")

    if restaurant_count != EXPECTED_RESTAURANTS:
        raise ValueError("Le graphe doit contenir exactement 200 restaurants.")
    if duplicate_vertices:
        raise ValueError("Le graphe contient des identifiants de sommets dupliqués.")

    return GraphFrame(vertices, edges), vertices, edges


def analyze_degrees(graph, restaurants):
    banner("TOP 10 RESTAURANTS PAR NOMBRE DE CLIENTS DISTINCTS (inDegrees)")

    degrees = graph.inDegrees.alias("d")
    restaurant_ref = restaurants.alias("r")
    top_restaurants = (
        degrees.join(
            restaurant_ref,
            F.col("d.id") == F.col("r.restaurant_id"),
            "inner",
        )
        .select(
            F.col("r.restaurant_id").alias("restaurant_id"),
            F.col("r.name").alias("name"),
            F.col("r.city").alias("city"),
            F.col("r.category").alias("category"),
            F.col("d.inDegree").alias("inDegree"),
        )
        .orderBy(F.desc("inDegree"), F.asc("restaurant_id"))
        .limit(10)
    )
    top_restaurants.show(truncate=False)

    banner("TOP 10 CLIENTS FREQUENTANT LE PLUS DE RESTAURANTS (outDegrees)")
    graph.outDegrees.orderBy(
        F.desc("outDegree"), F.asc("id")
    ).limit(10).show(truncate=False)


def analyze_pagerank(graph, restaurants):
    banner("TOP 10 RESTAURANTS SELON PAGERANK")

    ranked = graph.pageRank(
        resetProbability=0.15, maxIter=10
    ).vertices.cache()

    (ranked.filter(F.col("type") == "restaurant").alias("p")
        .join(
            restaurants.alias("r"),
            F.col("p.id") == F.col("r.restaurant_id"),
            "inner",
        )
        .select(
            F.col("r.restaurant_id").alias("restaurant_id"),
            F.col("r.name").alias("name"),
            F.col("r.city").alias("city"),
            F.col("r.category").alias("category"),
            F.round(F.col("p.pagerank"), 4).alias("pagerank"),
        )
        .orderBy(F.desc("pagerank"), F.asc("restaurant_id"))
        .limit(10)
        .show(truncate=False))

    return ranked


def analyze_connected_components(graph):
    banner("COMPOSANTES CONNEXES")

    components = graph.connectedComponents().cache()
    sizes = (
        components.groupBy("component")
        .count()
        .orderBy(F.desc("count"), F.asc("component"))
        .cache()
    )

    component_count = sizes.count()
    top_sizes = sizes.take(2)
    largest = top_sizes[0]["count"] if top_sizes else 0
    second_largest = top_sizes[1]["count"] if len(top_sizes) > 1 else 0

    print(f"Nombre de composantes connexes : {component_count}")
    print(f"Taille de la plus grande       : {largest} sommets")
    print(f"Taille de la deuxième          : {second_largest} sommets")
    sizes.limit(5).show(truncate=False)

    return components


def analyze_motifs(graph, ranked, restaurants):
    banner("MOTIFS : CLIENTS AYANT COMMANDE DANS DEUX RESTAURANTS DE LA MEME CATEGORIE")

    motifs = (
        graph.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
        .filter(
            "c.type = 'client' AND r1.type = 'restaurant' "
            "AND r2.type = 'restaurant'"
        )
        .filter("r1.categorie = r2.categorie AND r1.id < r2.id")
        .select(
            F.col("c.id").alias("client"),
            F.col("r1.categorie").alias("categorie"),
            F.col("r1.id").alias("restaurant_1"),
            F.col("r2.id").alias("restaurant_2"),
        )
        .cache()
    )

    print(f"Nombre de motifs trouvés : {motifs.count()}")
    motifs.limit(10).show(truncate=False)

    preferences = motifs.select("client", "categorie").distinct().alias("p")
    visited = graph.edges.select(
        F.col("src").alias("v_client"),
        F.col("dst").alias("v_restaurant"),
    ).distinct().alias("v")
    ranked_restaurants = (
        ranked.filter(F.col("type") == "restaurant")
        .select(
            F.col("id").alias("rec_restaurant"),
            F.col("pagerank").alias("score"),
        )
        .alias("pr")
    )

    candidates = (
        preferences.join(
            restaurants.alias("r"),
            F.col("p.categorie") == F.col("r.category"),
            "inner",
        )
        .join(
            ranked_restaurants,
            F.col("r.restaurant_id") == F.col("pr.rec_restaurant"),
            "inner",
        )
        .join(
            visited,
            (F.col("p.client") == F.col("v.v_client"))
            & (F.col("r.restaurant_id") == F.col("v.v_restaurant")),
            "left_anti",
        )
        .select(
            F.col("p.client").alias("client"),
            F.col("p.categorie").alias("categorie"),
            F.col("r.restaurant_id").alias("restaurant_id"),
            F.col("r.name").alias("name"),
            F.col("r.city").alias("city"),
            F.col("pr.score").alias("pagerank"),
        )
    )

    recommendation_window = Window.partitionBy("client").orderBy(
        F.desc("pagerank"), F.asc("restaurant_id")
    )
    recommendations = (
        candidates.withColumn("rang", F.row_number().over(recommendation_window))
        .filter(F.col("rang") == 1)
        .select(
            "client", "categorie", "restaurant_id", "name", "city",
            F.round("pagerank", 4).alias("pagerank"),
        )
        .orderBy("client")
    )

    banner("RECOMMANDATIONS")
    recommendations.limit(10).show(truncate=False)
    motifs.unpersist()


def analyze_aggregate_messages(graph, restaurants):
    banner("AGGREGATEMESSAGES : CA TOTAL PAR RESTAURANT")

    ca_messages = graph.aggregateMessages(
        F.sum(AM.msg).alias("ca_recu"),
        sendToDst=AM.edge["montant_total"],
    ).select("id", "ca_recu")

    ca_groupby = (
        graph.edges.groupBy(F.col("dst").alias("id"))
        .agg(F.sum("montant_total").alias("ca_groupby"))
    )

    zero = F.lit(0).cast(DecimalType(38, 2))
    comparison = (
        ca_messages.join(ca_groupby, "id", "full_outer")
        .withColumn("ca_recu", F.coalesce(F.col("ca_recu"), zero))
        .withColumn("ca_groupby", F.coalesce(F.col("ca_groupby"), zero))
        .withColumn(
            "ecart",
            F.abs(F.col("ca_recu") - F.col("ca_groupby")),
        )
    )

    ecarts = comparison.filter(F.col("ecart") > F.lit(0.01).cast(DecimalType(38, 2)))
    mismatch_count = ecarts.count()
    print(f"Restaurants avec un écart > 0.01 : {mismatch_count}")
    if mismatch_count > 0:
        ecarts.show(30, truncate=False)

    banner("TOP 10 RESTAURANTS PAR CHIFFRE D'AFFAIRES")
    (comparison.alias("c")
        .join(
            restaurants.alias("r"),
            F.col("c.id") == F.col("r.restaurant_id"),
            "inner",
        )
        .select(
            F.col("r.restaurant_id").alias("restaurant_id"),
            F.col("r.name").alias("name"),
            F.col("r.city").alias("city"),
            F.round(F.col("c.ca_recu"), 2).alias("ca_recu"),
            F.round(F.col("c.ca_groupby"), 2).alias("ca_groupby"),
        )
        .orderBy(F.desc("ca_recu"))
        .limit(10)
        .show(truncate=False))


def main():
    spark = build_spark(
        "FastFood-04-GraphFrames",
        extras=("s3", "graphframes"),
    )

    delivered = vertices = edges = ranked = components = None
    try:
        warnings.filterwarnings(
            "ignore", message="DataFrame.sql_ctx is an internal property.*", category=UserWarning
        )
        warnings.filterwarnings(
            "ignore", message="DataFrame constructor is internal.*", category=UserWarning
        )
        spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graph")
        spark.sparkContext.setLogLevel("ERROR")

        banner("PARTIE 4 - GRAPHX / GRAPHFRAMES")

        restaurants = load_and_validate_restaurants(spark)
        delivered = load_and_validate_silver(spark, restaurants)
        graph, vertices, edges = build_graph(delivered, restaurants)

        analyze_degrees(graph, restaurants)
        ranked = analyze_pagerank(graph, restaurants)
        components = analyze_connected_components(graph)
        analyze_motifs(graph, ranked, restaurants)
        analyze_aggregate_messages(graph, restaurants)

        banner("PARTIE 4 TERMINEE")

    finally:
        for dataframe in (delivered, vertices, edges, ranked, components):
            if dataframe is not None:
                dataframe.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
