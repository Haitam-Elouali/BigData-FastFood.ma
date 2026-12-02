#!/usr/bin/env python3
"""Partie 4 - Analyse de graphes avec GraphFrames.

Graphe biparti client -> restaurant construit depuis la couche Silver (Partie 3) :
  * sommets : clients et restaurants (colonne `id` obligatoire) ;
  * arêtes  : un lien par couple (client, restaurant), agrégé en nombre de
              commandes et montant total (colonnes `src` / `dst` obligatoires).

Au programme : degrés, PageRank, composantes connexes, recherche de motifs,
aggregateMessages (modèle Pregel).

Lancement :
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie4_graph.py
"""

from __future__ import annotations

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (
    LAKE,
    ORDERS_HISTORY_PARQUET,
    read_restaurants,
    build_spark,
    banner,
)


def main() -> None:
    spark = build_spark("FastFood-04-GraphFrames", extras=("s3", "graphframes"))
    sc = spark.sparkContext

    # GraphFrames (PageRank, connectedComponents) utilise le checkpointing pour
    # couper le lineage devenu très long : indispensable sur un lac S3.
    sc.setCheckpointDir(f"{LAKE}/checkpoints/graph")
    spark.sparkContext.setLogLevel("ERROR")

    banner("PARTIE 4 - GraphX / GraphFrames")

    silver = spark.read.parquet(ORDERS_HISTORY_PARQUET)
    delivered = silver.filter(F.col("status") == "DELIVERED").cache()
    restaurants = read_restaurants(spark).select(
        "restaurant_id", "name", "city", "category"
    )

    # ------------------------------------------------------------- 1. graphe
    client_vertices = (
        delivered.select(
            F.col("customer_id").alias("id"),
            F.lit("client").alias("type"),
            F.col("city").alias("ville"),
            F.lit(None).cast("string").alias("categorie"),
            ).dropDuplicates(["id"])
    )
    restaurant_vertices = (
        restaurants.select(
            F.col("restaurant_id").alias("id"),
            F.lit("restaurant").alias("type"),
            F.col("city").alias("ville"),
            F.col("category").alias("categorie"),
        )
        .distinct()
    )
    vertices = client_vertices.unionByName(restaurant_vertices).cache()

    edges = (
        delivered.groupBy("customer_id", "restaurant_id")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("montant_total"),
        )
        .select(
            F.col("customer_id").alias("src"),
            F.col("restaurant_id").alias("dst"),
            "nb_commandes",
            "montant_total",
        )
        .cache()
    )

    g = GraphFrame(vertices, edges)
    print(f"Sommets : {vertices.count()}  (clients : {client_vertices.count()}, "
          f"restaurants : {restaurant_vertices.count()})")
    print(f"Arêtes  : {edges.count()} couples (client, restaurant) distincts")

    # ------------------------------------------------------------- 2. degrés
    banner("Top 10 restaurants par nombre de clients distincts (inDegrees)")
    top_restaurants = (
        g.inDegrees.join(
            restaurants, g.inDegrees["id"] == restaurants["restaurant_id"]
        )
        .select(
            "restaurant_id", "name",
            F.col("city").alias("city"),
            "category", "inDegree",
        )
        .orderBy(F.desc("inDegree"))
        .limit(10)
    )
    top_restaurants.show(truncate=False)

    banner("Top 10 clients fréquentant le plus de restaurants (outDegrees)")
    top_clients = (
        g.outDegrees.orderBy(F.desc("outDegree")).limit(10)
    )
    top_clients.show(truncate=False)

    # ------------------------------------------------------------- 3. PageRank
    banner("PageRank (resetProbability=0.15, maxIter=10)")
    pr = g.pageRank(resetProbability=0.15, maxIter=10)
    ranked = pr.vertices.cache()
    top_pagerank_restaurants = (
        ranked.filter(F.col("type") == "restaurant")
        .join(restaurants, ranked["id"] == restaurants["restaurant_id"])
        .select(
            "restaurant_id", "name", "city", "category",
            F.round("pagerank", 4).alias("pagerank"),
        )
        .orderBy(F.desc("pagerank"))
        .limit(10)
    )
    top_pagerank_restaurants.show(truncate=False)

    print("Comparaison avec le top 5 de la Partie 2 (volume de commandes) :")
    print(
        "  Le top 5 par volume mesure la POPULARITÉ BRUTE ; le PageRank mesure\n"
        "  l'INFLUENCE dans le graphe : un restaurant est bien classé s'il est\n"
        "  fréquenté par des clients eux-mêmes très connectés (donc avec un grand\n"
        "  outDegree). Un restaurant de quartier commandé 300 fois par 5 clients\n"
        "  fidèles est populaire mais peu influent ; un restaurant du centre\n"
        "  commandé par 200 clients différents est mieux classé par PageRank.\n"
        "  L'écart entre les deux classements est donc attendu et informatif.\n"
    )

    # --------------------------------------------- 4. composantes connexes
    banner("Composantes connexes")
    components = g.connectedComponents()
    components.cache()
    sizes = (
        components.groupBy("component")
        .count()
        .orderBy(F.desc("count"))
    )
    print(f"Nombre de composantes connexes : {sizes.count()}")
    print(f"Taille de la plus grande       : {sizes.first()['count']} sommets")
    print("Taille de la 2e plus grande    : "
          f"{sizes.take(2)[-1]['count'] if sizes.count() > 1 else 'n/a'} sommets")
    sizes.limit(5).show()

    # ---------------------------------------------- 5. motifs et reco simple
    banner("Recherche de motifs : clients ayant commandé dans 2 restaurants "
           "de la même catégorie")
    motifs = (
        g.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
        .filter(
            "c.type = 'client' AND r1.type = 'restaurant' AND r2.type = 'restaurant'"
        )
        .filter("r1.categorie = r2.categorie AND r1.id < r2.id")
        .select(
            F.col("c.id").alias("client"),
            F.col("c.ville").alias("ville"),
            F.col("r1.categorie").alias("categorie"),
            F.col("r1.id").alias("restaurant_1"),
            F.col("r2.id").alias("restaurant_2"),
        )
    )
    print(f"Nombre de motifs trouvés : {motifs.count()}")
    motifs.limit(10).show(truncate=False)

    # Recommandation : pour chaque client, le restaurant le mieux classé
    # (PageRank) dans la catégorie qu'il aime déjà mais où il n'est jamais allé.
    visited = g.edges.select(
        F.col("src").alias("v_client"), F.col("dst").alias("v_restaurant")
    )
    preferences = (
        motifs.groupBy("client", "categorie")
        .count()
        .withColumnRenamed("count", "nb_restaurants_meme_categorie")
    )
    ranked_restaurants = (
        ranked.filter(F.col("type") == "restaurant")
        .select(F.col("id").alias("rec_restaurant"), "pagerank")
    )
    recommendations = (
        preferences.join(
            restaurants, F.col("categorie") == F.col("category")
        )
        .join(
            ranked_restaurants,
            F.col("restaurant_id") == F.col("rec_restaurant"),
        )
        .join(
            visited,
            (F.col("client") == F.col("v_client"))
            & (F.col("restaurant_id") == F.col("v_restaurant")),
            "left_anti",
        )
        .withColumn(
            "rang",
            F.row_number().over(
                Window.partitionBy("client").orderBy(F.desc("pagerank"))
            ),
        )
        .filter(F.col("rang") == 1)
        .select(
            "client", "categorie", "restaurant_id",
            F.round("pagerank", 4).alias("pagerank"),
        )
        .orderBy("client")
    )
    print("Recommandation (1 restaurant par client, jamais commandé, meilleur PageRank) :")
    recommendations.limit(10).show(truncate=False)

    # ------------------------------------------------- 6. aggregateMessages
    banner("aggregateMessages : CA total reçu par chaque restaurant")
    ca_messages = g.aggregateMessages(
        F.sum(AM.msg).alias("ca_recu"),
        sendToDst=AM.edge["montant_total"],
    )
    ca_groupby = (
        g.edges.groupBy(F.col("dst").alias("id"))
        .agg(F.round(F.sum("montant_total"), 2).alias("ca_groupby"))
    )
    comparison = ca_messages.join(ca_groupby, "id", "full_outer").cache()
    ecarts = comparison.filter(
        F.abs(
            F.coalesce(F.col("ca_recu"), F.lit(0.0))
            - F.coalesce(F.col("ca_groupby"), F.lit(0.0))
        ) > 0.01
    )
    print(f"Restaurants avec un écart > 0.01 entre Pregel et groupBy : {ecarts.count()}")
    (
        comparison.join(restaurants, comparison["id"] == restaurants["restaurant_id"])
        .select("restaurant_id", "name", "city",
                F.round("ca_recu", 2).alias("ca_recu"),
                F.round("ca_groupby", 2).alias("ca_groupby"))
        .orderBy(F.desc("ca_recu"))
        .limit(10)
        .show(truncate=False)
    )

    print(
        "\nPregel (principe) : calcul itératif en super-étapes\n"
        "  1. chaque sommet envoie un message à ses voisins (ici le montant de\n"
        "     l'arête est envoyé vers la destination) ;\n"
        "  2. chaque sommet agrège les messages reçus (sum, min, max...) avec\n"
        "     aggregateMessages ;\n"
        "  3. on répète jusqu'à convergence ou maxIter (PageRank : 10 itérations).\n"
        "GraphX = API RDD en Scala (Graph[VD, ED], Pregel, pas d'optimiseur) ;\n"
        "GraphFrames = API DataFrame (Catalyst + Tungsten), motifs `find`,\n"
        "et donc seul utilisable en PySpark."
    )

    spark.stop()


if __name__ == "__main__":
    main()
