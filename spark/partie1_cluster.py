#!/usr/bin/env python3
"""Partie 1 - Mise en place du cluster et positionnement.

Vérifie que le Driver (ce conteneur Jupyter) voit le cluster standalone
(spark-master + 2 workers) et que le stockage S3A (MinIO) est accessible.

Prérequis (une seule fois) :
    docker compose up -d
    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --create --topic orders \
        --partitions 3 --replication-factor 1

Lancement :
    docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
        /home/jovyan/work/spark/partie1_cluster.py
"""

from __future__ import annotations

from common import LAKE, SPARK_MASTER, build_spark, banner


def main() -> None:
    banner("PARTIE 1 - Connexion du Driver au cluster Spark")

    spark = build_spark("FastFood-01-Cluster", extras=("s3",))
    sc = spark.sparkContext

    print(f"Version de Spark          : {spark.version}")
    print(f"Master                    : {sc.master}")
    print(f"appName                   : {sc.appName}")
    print(f"Application ID            : {sc.applicationId}")
    print(f"UI du Driver              : {sc.uiWebUrl}")

    # Un petit job force l'enregistrement des Executors auprès du Driver :
    # defaultParallelism n'est définitif qu'une fois le cluster sollicité.
    total = sc.parallelize(range(200_000), 8).map(lambda x: x * 2).sum()
    print(f"Job de vérification       : somme = {total}")

    print(f"sc.defaultParallelism     : {sc.defaultParallelism}")
    print(f"Cœurs visibles            : {sc.defaultParallelism}")

    # Nombre d'Executors enregistrés (hors Driver).
    try:
        registered = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        print(f"Executors enregistrés     : {registered}")
    except Exception as exc:  # pragma: no cover - dépend de la version py4j
        print(f"Executors enregistrés     : information indisponible ({exc})")

    banner("Vérification de l'accès S3A vers MinIO")
    smoke_path = f"{LAKE}/_smoke/cluster_check"
    (
        spark.createDataFrame([(1, "ok"), (2, "ok")], "id INT, statut STRING")
        .write.mode("overwrite")
        .parquet(smoke_path)
    )
    back = spark.read.parquet(smoke_path)
    print(f"Fichiers écrits dans {smoke_path}, relecture : {back.count()} lignes")
    back.show()

    print(
        "\nRôle des composants dans ce déploiement :\n"
        "  - Driver        : le conteneur Jupyter ; il crée la SparkSession, "
        "construit le DAG et planifie les tâches.\n"
        "  - Cluster Manager : le Master standalone (spark://spark-master:7077), "
        "qui alloue les Executors.\n"
        "  - Executors     : les 2 workers (2 cœurs / 2 Go chacun), qui exécutent "
        "les tâches et stockent les partitions en mémoire.\n"
        "  - SparkContext  : pont Driver <-> cluster ; il porte la configuration, "
        "le scheduler et les RDD.\n"
        "  Vérifier l'UI http://localhost:8080 : 2 workers ALIVE.\n"
    )

    spark.stop()


if __name__ == "__main__":
    main()
