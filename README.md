# FastFood.ma — Real-Time Big Data Pipeline

Projet **Écosystème Big Data 2** (5ᵉ année EMSI) : pipeline Big Data de traitement
des commandes de livraison de restaurants au Maroc. Les commandes sont générées
par un producteur Python, transportées par Apache Kafka, traitées par Apache
Spark (batch et streaming) et stockées dans un Data Lake MinIO organisé en
couches **Bronze → Silver → Gold**.

> Les données traitées sont **simulées** par `producer.py`. Ce ne sont pas des
> données de production réelles.

**Flux général :**

```text
producer.py → Kafka → Spark Structured Streaming → MinIO (Bronze → Silver → Gold)
```

## Table des matières

1. [Présentation du projet](#1-présentation-du-projet)
2. [Objectifs du projet](#2-objectifs-du-projet)
3. [Architecture globale](#3-architecture-globale)
4. [Technologies utilisées](#4-technologies-utilisées)
5. [Architecture du Data Lake](#5-architecture-du-data-lake)
6. [Structure du dépôt](#6-structure-du-dépôt)
7. [Prérequis](#7-prérequis)
8. [Installation et démarrage](#8-installation-et-démarrage)
9. [Génération des données](#9-génération-des-données)
10. [Présentation détaillée des six parties](#10-présentation-détaillée-des-six-parties)
11. [Commandes d'exécution récapitulatives](#11-commandes-dexécution-récapitulatives)
12. [Interfaces et outils de vérification](#12-interfaces-et-outils-de-vérification)
13. [Captures d'écran et résultats](#13-captures-décran-et-résultats)
14. [Checkpoints, reprise et limites techniques](#14-checkpoints-reprise-et-limites-techniques)
15. [Dépannage](#15-dépannage)
16. [Conclusion](#16-conclusion)

---

## 1. Présentation du projet

**FastFood.ma** est une plateforme de livraison de repas. Le projet met en place
une chaîne de traitement complète pour suivre en continu l'activité des
commandes par ville :

- ingestion d'un flux d'événements de commandes dans Apache Kafka ;
- traitement batch (RDD, DataFrames/Spark SQL, GraphFrames) et streaming
  (Spark Structured Streaming) ;
- stockage des données dans MinIO, compatible S3, selon une architecture de
  Data Lake en trois couches.

Le pipeline repose sur les composants suivants :

| Composant | Rôle dans le projet |
|---|---|
| Python (`producer.py`) | Génération et publication des commandes |
| Apache Kafka | Transport des événements, topic `orders` avec 3 partitions |
| Apache Spark 3.5 | Traitement distribué, batch et streaming |
| Spark Standalone | 1 Master et 2 Workers |
| Spark Structured Streaming | Traitement des événements en continu |
| MinIO | Stockage objet compatible S3 |
| Parquet | Stockage analytique des données nettoyées |
| Delta Lake | Stockage transactionnel des indicateurs Gold |

## 2. Objectifs du projet

- Mettre en place un cluster Spark Standalone accessible depuis un Driver
  PySpark (conteneur Jupyter).
- Manipuler les trois niveaux d'API Spark : RDD (SparkCore), DataFrames/Spark
  SQL et GraphFrames.
- Ingérer un flux Kafka en continu avec Structured Streaming.
- Construire un pipeline Bronze → Silver → Gold avec nettoyage, enrichissement,
  fenêtres temporelles et stockage Delta Lake.
- Observer la progression des requêtes avec les checkpoints et documenter les
  limites de reprise.

## 3. Architecture globale

```mermaid
flowchart LR
    subgraph HOST["Machine hôte"]
        P["producer.py<br/>(hôte, Kafka 29092 ou conteneur)"]
    end

    subgraph DOCKER["Docker Compose: fastfood-bigdata"]
        K["Kafka KRaft<br/>topic orders, 3 partitions<br/>kafka:9092 / localhost:29092"]
        SM["Spark Master<br/>spark-master:7077<br/>UI :8080"]
        W1["Spark Worker 1<br/>2 cœurs / 2 Go<br/>UI :8081"]
        W2["Spark Worker 2<br/>2 cœurs / 2 Go<br/>UI :8082"]
        J["Jupyter (Driver PySpark)<br/>JupyterLab :8888<br/>Spark UI :4040"]
        M["MinIO<br/>API S3 :9000<br/>Console :9001"]
    end

    subgraph LAKE["Bucket lake (MinIO)"]
        B["bronze/<br/>history, reference, orders_raw"]
        S["silver/<br/>orders_history, orders_clean"]
        G["gold/<br/>kpi_city_10min (Delta)"]
        C["checkpoints/<br/>état des requêtes streaming"]
    end

    P --> K
    J -- "SparkSession" --> SM
    SM --> W1
    SM --> W2
    J -- "Structured Streaming" --> K
    J -- "S3A" --> M
    M --> B
    M --> S
    M --> G
    M --> C
```

Le conteneur `jupyter` est le **Driver** : il crée la `SparkSession`, lit Kafka
et écrit dans MinIO. Les Workers exécutent les tâches et lisent également MinIO
via S3A.

## 4. Technologies utilisées

| Technologie | Version / configuration | Usage |
|---|---|---|
| Python | 3.8 dans le conteneur Jupyter | Producteur et scripts PySpark |
| Apache Kafka | `apache/kafka:3.7.2` (KRaft, sans ZooKeeper) | Topic `orders`, 3 partitions |
| Apache Spark | `apache/spark:3.5.0` | Batch et Structured Streaming |
| Spark Standalone | 1 Master, 2 Workers (2 cœurs / 2 Go chacun) | Cluster de traitement |
| Jupyter | `quay.io/jupyter/pyspark-notebook:spark-3.5.0` | Driver PySpark |
| MinIO | `pgsty/silo:latest` | Stockage objet S3 |
| Client MinIO | `pgsty/mc:latest` | Copie et inspection des fichiers du lake |
| Parquet | format colonne | Silver historique et Silver streaming |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` | Couche Gold |
| GraphFrames | `graphframes:0.8.3-spark3.5-s_2.12` | Analyse de graphes |
| Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.0` | Source Structured Streaming |
| Hadoop AWS | `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` | Accès S3A vers MinIO |
| `kafka-python` | `2.0.2` | Producteur Kafka |

## 5. Architecture du Data Lake

Le bucket MinIO s'appelle `lake`. Son organisation réelle :

```text
lake/
├── bronze/
│   ├── history/
│   │   └── orders_history.jsonl
│   ├── reference/
│   │   └── restaurants.json
│   └── orders_raw/
│
├── silver/
│   ├── orders_history/
│   └── orders_clean/
│
├── gold/
│   └── kpi_city_10min/
│       └── _delta_log/
│
└── checkpoints/
    ├── bronze_orders_raw/
    ├── silver_orders_clean/
    ├── gold_kpi_city_10min/
    ├── sliding_cancel_rate/
    ├── sessions_couriers/
    ├── q1_console_raw/
    ├── q2_bronze_orders_raw/
    ├── q3_city_status/
    ├── q4_window_watermark/
    └── graph/
```

| Couche | Format | Contenu |
|---|---|---|
| Bronze `orders_raw/` | JSON | Événements Kafka bruts (Parties 5 et 6), avec `topic`, `partition`, `offset` |
| Bronze `history/orders_history.jsonl` | JSON Lines | Historique batch simulé (Partie 2) |
| Bronze `reference/restaurants.json` | JSON Lines | Référentiel statique des restaurants |
| Silver `orders_history/` | Parquet partitionné par ville | Commandes livrées enrichies (Partie 3) |
| Silver `orders_clean/` | Parquet partitionné `city` / `event_date` | Flux nettoyé, dédoublonné et enrichi (Partie 6) |
| Gold `kpi_city_10min/` | Delta Lake | KPI par ville sur fenêtre tumbling de 10 minutes (Partie 6) |
| Checkpoints | JSON et fichiers Spark | Progression des requêtes Structured Streaming |

**Différence entre `orders_history.jsonl` et `restaurants.json` :**

- `restaurants.json` est le **référentiel statique** : 200 restaurants répartis
  dans 4 villes (Casablanca, Rabat, Marrakech, Tanger) et 6 catégories (burger,
  marocain, pizza, salade, sushi, tacos). Chaque ligne contient `restaurant_id`,
  `name`, `city`, `category`, `latitude`, `longitude`.
- `orders_history.jsonl` est l'**historique des commandes** au format JSON Lines,
  généré par `producer.py --mode file`. Chaque ligne est un événement de
  commande (10 champs, voir section 9).

## 6. Structure du dépôt

```text
BigData-FastFood.ma/
├── docker-compose.yml          # Kafka, Spark Master/Workers, Jupyter, MinIO, mc
├── producer.py                 # Génération : restaurants, historique, flux Kafka
├── requirements.txt            # kafka-python
├── README.md                   # Cette documentation
├── data/
│   ├── .gitkeep
│   └── restaurants.json        # Référentiel 200 restaurants
├── scripts/
│   └── run.sh                  # Lance un script PySpark dans le Driver
└── spark/
    ├── common.py               # Configuration, schémas, chemins, helpers
    ├── partie1_cluster.py      # Partie 1 — Cluster Spark
    ├── partie2_rdd.py          # Partie 2 — SparkCore / RDD
    ├── partie3_sql.py          # Partie 3 — Spark SQL et DataFrames
    ├── partie4_graph.py        # Partie 4 — GraphFrames
    ├── partie5_streaming.py    # Partie 5 — Structured Streaming Kafka
    └── partie6_pipeline.py     # Partie 6 — Pipeline Bronze → Silver → Gold
```

## 7. Prérequis

- Docker Desktop installé et démarré, avec au moins **6 Go de RAM** alloués.
- Python 3 sur la machine hôte (pour `producer.py` en mode fichier ou restaurants).
- Ports libres : 8080, 8081, 8082, 4040, 8888, 7077, 9000, 9001, 29092.
- Accès Internet au premier lancement pour télécharger les images Docker et les
  packages Maven (volume `spark-ivy`).

Les commandes de ce README sont en **Bash**, exécutées à la racine du projet
(Git Bash sous Windows, terminal Linux ou macOS).

## 8. Installation et démarrage

1. **Cloner le dépôt**

   ```bash
   git clone https://github.com/Haitam-Elouali/BigData-FastFood.ma.git
   cd BigData-FastFood.ma
   ```

2. **Vérifier Docker Desktop**

   ```bash
   docker version
   docker compose version
   ```

3. **Générer le référentiel restaurants (200 lignes)**

   Le fichier `data/restaurants.json` est déjà présent dans le dépôt. Pour le
   régénérer :

   ```bash
   python producer.py --mode restaurants
   ```

4. **Démarrer Docker Compose**

   Le service `minio-init` crée le bucket `lake` et copie `data/restaurants.json`
   vers `lake/bronze/reference/restaurants.json`.

   ```bash
   docker compose up -d
   ```

5. **Vérifier les conteneurs**

   ```bash
   docker compose ps
   ```

   Attendre que Kafka et MinIO soient en bonne santé, et que `spark-master`,
   `spark-worker-1` et `spark-worker-2` soient démarrés.

6. **Créer le topic Kafka `orders` avec 3 partitions**

   L'auto-création des topics est désactivée (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 \
     --create --if-not-exists \
     --topic orders \
     --partitions 3 \
     --replication-factor 1

   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 --describe --topic orders
   ```

7. **Installer les dépendances dans le conteneur Jupyter**

   ```bash
   docker compose exec jupyter pip install -q -r /home/jovyan/work/requirements.txt
   ```

   Les packages Spark (S3A, Kafka, GraphFrames, Delta) sont téléchargés
   automatiquement par Spark dans le volume `spark-ivy` au premier lancement.

8. **Accéder aux interfaces Web**

   | Interface | URL | Remarque |
   |---|---|---|
   | Spark Master UI | <http://localhost:8080> | Affiche les 2 workers ALIVE |
   | Spark Worker 1 UI | <http://localhost:8081> | |
   | Spark Worker 2 UI | <http://localhost:8082> | |
   | JupyterLab | <http://localhost:8888> | Token désactivé dans `docker-compose.yml` |
   | MinIO Console | <http://localhost:9001> | `minioadmin` / `minioadmin` |
   | MinIO API S3 | <http://localhost:9000> | Utilisée par Spark (S3A) |
   | Spark Application UI | <http://localhost:4040> | Uniquement pendant une application |

## 9. Génération des données

`producer.py` comporte trois modes :

| Mode | Commande | Effet |
|---|---|---|
| `restaurants` | `python producer.py --mode restaurants` | Écrit `data/restaurants.json` (200 restaurants) |
| `file` | `python producer.py --mode file --n 50000` | Écrit `data/orders_history.jsonl` (50 000 événements environ) |
| `kafka` | `python producer.py --mode kafka --rate 20` | Publie en continu dans le topic `orders` |

Le mode `file` écrit dans `data/orders_history.jsonl` (exclu de Git par
`.gitignore`) et applique le réalisme : environ 5 % d'événements en retard
(1 à 15 minutes) et environ 2 % de doublons stricts.

**Copie des fichiers vers MinIO :**

```bash
# Référentiel (déjà copié par minio-init au démarrage)
docker compose run --rm mc cp /data/restaurants.json \
  local/lake/bronze/reference/restaurants.json

# Historique batch
docker compose exec jupyter python /home/jovyan/work/producer.py --mode file --n 50000
docker compose run --rm mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl
```

Le service `mc` monte `./data` sur `/data` et possède l'alias `local` vers MinIO
(`MC_HOST_local=http://minioadmin:minioadmin@minio:9000`).

**Format d'un événement de commande** (JSON Lines) :

```json
{
  "order_id": "ORD-0000123",
  "restaurant_id": "R-045",
  "customer_id": "C-08812",
  "city": "Casablanca",
  "status": "DELIVERED",
  "amount_mad": 145.50,
  "items_count": 3,
  "distance_km": 4.2,
  "courier_id": "L-CAS-07",
  "event_time": "2026-11-15T12:34:56Z"
}
```

Ce format correspond aux **commandes**, pas au référentiel des restaurants.
Les statuts générés sont `CREATED`, `PICKED_UP`, `DELIVERED` et `CANCELLED`.

**Publication Kafka :**

```bash
# Depuis un conteneur (ex. Jupyter)
docker compose exec jupyter python /home/jovyan/work/producer.py \
  --mode kafka --bootstrap kafka:9092 --rate 20

# Depuis la machine hôte
python producer.py --mode kafka --bootstrap localhost:29092 --rate 20

# Arrêt après un nombre fini d'événements
docker compose exec jupyter python /home/jovyan/work/producer.py \
  --mode kafka --bootstrap kafka:9092 --rate 20 --n 5000
```

## 10. Présentation détaillée des six parties

Les scripts se lancent depuis le conteneur `jupyter` avec `scripts/run.sh`, qui
fixe la mémoire du Driver (2 Go par défaut, modifiable avec `DRIVER_MEMORY=3g`).

### Partie 1 — Cluster Spark

Script : `spark/partie1_cluster.py`

- Crée la `SparkSession` (`build_spark`, master `spark://spark-master:7077`) et
  affiche version, master, appName, application ID et URL de l'UI.
- Exécute un job de vérification (`parallelize`, `map`, `sum`) pour forcer
  l'enregistrement des Executors.
- Affiche `sc.defaultParallelism` (nombre de cœurs visibles) et le nombre
  d'Executors enregistrés.
- Vérifie la connexion MinIO/S3A : écrit puis relit un petit Parquet dans
  `s3a://lake/_smoke/cluster_check`.
- Rappelle le rôle du Driver (conteneur Jupyter), du Cluster Manager (Master
  standalone), des Executors (2 workers, 2 cœurs / 2 Go chacun) et du
  SparkContext.

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  /home/jovyan/work/spark/partie1_cluster.py
```

### Partie 2 — SparkCore / RDD

Script : `spark/partie2_rdd.py`

- Charge l'historique JSONL depuis `lake/bronze/history/orders_history.jsonl`
  avec `sc.textFile`, puis parse chaque ligne (les lignes corrompues sont ignorées).
- Filtre les commandes `DELIVERED` et met le RDD en cache
  (`MEMORY_AND_DISK`).
- Calcule le chiffre d'affaires par ville avec `map` + `reduceByKey` + `sortBy`.
- Calcule le panier moyen avec un seul passage (`aggregateByKey` / compteur).
- Calcule le top 5 des restaurants avec `takeOrdered` (vérifié par
  `sortBy` + `take`).
- Affiche le lineage avec `toDebugString` et explique les transformations,
  actions, le shuffle et la tolérance aux pannes.
- Illustre le découpage en stages, le DAG et le rôle du cache : Spark rejoue le
  lineage des partitions perdues si un Executor tombe.

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  /home/jovyan/work/spark/partie2_rdd.py
```

### Partie 3 — Spark SQL et DataFrames

Script : `spark/partie3_sql.py`

1. Lecture des commandes avec un schéma explicite `StructType` (`ORDERS_SCHEMA`),
   sans inférence, et lecture du référentiel restaurants.
2. Calcul du CA par ville avec l'API DataFrame (`groupBy`, `agg`).
3. Calcul équivalent en Spark SQL après `createOrReplaceTempView`, avec
   vérification que les deux résultats sont identiques.
4. Jointure avec le référentiel restaurants : CA par catégorie et par ville,
   top 5 des catégories.
5. Comparaison d'une UDF Python (`distance_band_udf`) et de `when/otherwise`
   (`distance_band_col`), avec mesure des temps.
6. Écriture en Parquet partitionné par ville dans
   `s3a://lake/silver/orders_history/`.
7. `explain(True)` sur la requête de jointure : Parsed Logical Plan, Analyzed
   Logical Plan, Optimized Logical Plan (Catalyst) et Physical Plan.
8. Comparaison des performances RDD, DataFrame et SQL sur le même calcul.

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  /home/jovyan/work/spark/partie3_sql.py
```

Vérification de la sortie Parquet :

```bash
docker compose run --rm mc ls --recursive local/lake/silver/orders_history | head
```

### Partie 4 — GraphFrames

Script : `spark/partie4_graph.py`

Prérequis : avoir exécuté les Parties 2 et 3 (le script lit
`lake/silver/orders_history/` et le référentiel dans MinIO).

- Valide le référentiel restaurants (200 restaurants, identifiants uniques,
  4 villes, 6 catégories, aucun champ obligatoire vide) et les données Silver
  (colonnes requises, catégories valides, cohérence des villes, dédoublonnage
  `order_id`/`status`).
- Construit le graphe biparti **client → restaurant** :
  - sommets clients et restaurants (`id`, `type`, `ville`, `categorie`) ;
  - arêtes regroupées par couple client/restaurant avec `nb_commandes` et
    `montant_total`.
- Calcule `inDegrees` (top 10 restaurants) et `outDegrees` (top 10 clients).
- Calcule le PageRank (`resetProbability=0.15`, `maxIter=10`) et le top 10
  restaurants.
- Calcule les composantes connexes.
- Recherche les motifs `(c)-[e1]->(r1); (c)-[e2]->(r2)` où deux restaurants
  partagent la même catégorie, puis produit des recommandations de restaurants
  (restaurant de la catégorie préférée, non visité, avec le meilleur PageRank).
- Calcule le CA par restaurant avec `aggregateMessages` (une super-étape Pregel)
  et le compare à un `groupBy` équivalent.
- Utilise le checkpoint GraphFrames dans `s3a://lake/checkpoints/graph`.

Validations observées lors de l'exécution (elles peuvent varier selon les
données générées) :

| Validation | Valeur observée |
|---|---|
| Restaurants | 200 |
| Clients | 500 |
| Sommets | 700 |
| Arêtes | 9 534 |
| Composantes connexes | 1 |
| Motifs trouvés | 15 059 |
| Écart `aggregateMessages` / `groupBy` | aucun écart supérieur à 0,01 MAD |

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  /home/jovyan/work/spark/partie4_graph.py
```

### Partie 5 — Structured Streaming Kafka

Script : `spark/partie5_streaming.py`

- Lit le topic Kafka `orders` avec `readStream.format("kafka")`
  (`startingOffsets=latest`, `maxOffsetsPerTrigger=2000`).
- Convertit `value` en JSON typé avec `from_json` et le schéma explicite
  `ORDERS_SCHEMA` ; conserve les métadonnées Kafka `topic`, `partition`,
  `offset` et `timestamp`.
- Lance quatre requêtes concurrentes :

| Requête | Traitement | Sink | Mode de sortie | Trigger | Checkpoint |
|---|---|---|---|---|---|
| `q1` | Flux typé (commandes) | Console | `append` | 10 s | `q1_console_raw` |
| `q2` | Flux brut avec métadonnées | Bronze JSON `orders_raw` | `append` | 20 s | `q2_bronze_orders_raw` |
| `q3` | Comptage par ville et statut, watermark 10 min | Console | `complete` | 20 s | `q3_city_status` |
| `q4` | Fenêtre de 10 min + watermark 10 min | Console | `append` | 20 s | `q4_window_watermark` |

**Micro-batch et Continuous Processing**

| | Micro-batch | Continuous Processing |
|---|---|---|
| Trigger | `.trigger(processingTime="10 seconds")` | `.trigger(continuous="1 second")` |
| Modèle | Micro-batchs séquentiels | Tâches longues en pipeline |
| Latence | De l'ordre de quelques secondes | Millisecondes |
| Opérations | Toutes (agrégats avec état, fenêtres, watermark) | Sous-ensemble limité, sans agrégat avec état |
| Sinks | Console, fichiers, Delta, etc. | Kafka et sinks compatibles |
| Garanties | Exactly-once avec source et sink compatibles | Au moins une fois (at-least-once) |

Ce projet utilise le **micro-batch** : le Continuous Processing ne prend pas en
charge les agrégats fenêtrés et le watermark utilisés dans les requêtes q3, q4
et en Partie 6, ni les sinks fichiers/Delta de ce pipeline.

**Les trois modes de sortie**

| Mode | Comportement |
|---|---|
| `append` | Écrit uniquement les nouvelles lignes définitives (une fenêtre n'apparaît qu'une fois fermée par le watermark) |
| `update` | Écrit uniquement les lignes modifiées depuis le dernier déclenchement |
| `complete` | Réécrit l'ensemble de la table de résultats à chaque déclenchement |

Le **trigger** détermine quand un micro-batch est exécuté. Le **mode de sortie**
détermine quelles lignes sont écrites à chaque déclenchement. Ce sont deux
réglages indépendants.

Les événements en retard (environ 5 % du flux, retard de 1 à 15 minutes) dont
l'`event_time` est antérieur au watermark sont ignorés par les agrégats fenêtrés,
mais restent présents dans le Bronze.

**Lancement dans deux terminaux distincts :**

```bash
# Terminal A : producteur temps réel
docker compose exec jupyter python /home/jovyan/work/producer.py \
  --mode kafka --bootstrap kafka:9092 --rate 20
```

```bash
# Terminal B : streaming (120 s puis arrêt automatique)
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie5_streaming.py" --duration 120
```

**Résultats des micro-batches**

Observer la sortie console de `q1` (événements) et les batches de `q2` dans le
Bronze :

```bash
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw | head
```

Les résultats d'agrégation de la console (`q3`, `q4`) servent à la démonstration
du watermark et ne sont pas utilisés comme figures de résultats des micro-batches.

### Partie 6 — Pipeline final Bronze → Silver → Gold

Script : `spark/partie6_pipeline.py`

1. **Lecture Kafka** : même source que la Partie 5 (`orders`, schéma explicite).
2. **Écriture Bronze JSON** : requête `q_bronze` avec `foreachBatch(write_bronze)`
   vers `lake/bronze/orders_raw` (checkpoint `bronze_orders_raw`).
3. **Dédoublonnage avec watermark** :
   `withWatermark("event_time", "10 minutes").dropDuplicates(["order_id", "status"])`.
4. **Jointure stream-static** avec le référentiel restaurants (broadcast).
5. **Enrichissement** : ajout de `restaurant_city`, `event_date` et
   `distance_band` (`court` < 2 km, `moyen` 2 à 5 km, `long` > 5 km).
6. **Écriture Silver Parquet** : requête `q_silver` avec
   `foreachBatch(write_silver)`, partitionnée par `city` et `event_date`, vers
   `lake/silver/orders_clean` (checkpoint `silver_orders_clean`).
7. **Fenêtre tumbling de 10 minutes** : nombre de commandes, CA, livraisons et
   annulations par ville.
8. **Fenêtre sliding 10 minutes / pas de 5 minutes** : taux d'annulation par
   ville (sink console, checkpoint `sliding_cancel_rate`).
9. **Fenêtre session de 5 minutes** par livreur : nombre d'événements et durée
   de la session (sink console, checkpoint `sessions_couriers`).
10. **Écriture Gold Delta Lake** : requête `q_gold` avec `foreachBatch(write_gold)`
    vers `lake/gold/kpi_city_10min` (checkpoint `gold_kpi_city_10min`).
11. **Historique Delta** : mode `--mode history` qui relit la table Gold,
    affiche son contenu et exécute `DESCRIBE HISTORY`.
12. **Checkpoints et offsets** : le script liste les fichiers `offsets/` des
    checkpoints Bronze, Silver et Gold.
13. **Reprise après arrêt** : au redémarrage avec le même checkpoint, Spark
    reprend au dernier batch commité. Les événements produits pendant l'arrêt
    sont consommés.

**Lancement :**

```bash
# Terminal A : producteur
docker compose exec jupyter python /home/jovyan/work/producer.py \
  --mode kafka --bootstrap kafka:9092 --rate 20
```

```bash
# Terminal B : pipeline complet (240 s puis arrêt automatique)
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie6_pipeline.py" --duration 240
```

**Consultation de la table Gold Delta et de son historique :**

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie6_pipeline.py" --mode history
```

**Limites de rejeu des sinks :** le Bronze et le Silver sont écrits en Parquet
avec le mode `append` dans `foreachBatch`, et le Gold est écrit avec le mode
`append` dans `foreachBatch` (Delta Lake assure un commit atomique par batch,
mais n'élimine pas les lignes d'un batch rejoué). Ces sinks ne sont pas
idempotents. Si un batch échoue après l'écriture du sink et avant le commit du
checkpoint, un rejeu peut créer des doublons. Le pipeline assure donc une
reprise fiable après un arrêt normal, mais la garantie de bout en bout est
**at-least-once**, pas exactly-once. Voir la section 14.

## 11. Commandes d'exécution récapitulatives

```bash
# Démarrage
python producer.py --mode restaurants
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic orders --partitions 3 --replication-factor 1
docker compose exec jupyter pip install -q -r /home/jovyan/work/requirements.txt

# Données batch
docker compose exec jupyter python /home/jovyan/work/producer.py --mode file --n 50000
docker compose run --rm mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl

# Parties 1 à 4
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh /home/jovyan/work/spark/partie1_cluster.py
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh /home/jovyan/work/spark/partie2_rdd.py
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh /home/jovyan/work/spark/partie3_sql.py
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh /home/jovyan/work/spark/partie4_graph.py

# Partie 5 (terminal A : producteur, terminal B : streaming)
docker compose exec jupyter python /home/jovyan/work/producer.py \
  --mode kafka --bootstrap kafka:9092 --rate 20
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie5_streaming.py" --duration 120

# Partie 6 (terminal A : producteur, terminal B : pipeline)
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie6_pipeline.py" --duration 240
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
  "/home/jovyan/work/spark/partie6_pipeline.py" --mode history

# Arrêt
docker compose down
```

## 12. Interfaces et outils de vérification

| Outil / interface | Commande ou URL | Vérification |
|---|---|---|
| Spark Master UI | <http://localhost:8080> | 2 workers ALIVE |
| Spark Application UI | <http://localhost:4040> | Jobs, stages, DAG, onglet Structured Streaming |
| JupyterLab | <http://localhost:8888> | Accès aux notebooks et scripts |
| MinIO Console | <http://localhost:9001> | Bucket `lake` et ses couches |
| Client `mc` | `docker compose run --rm mc ls --recursive local/lake` | Arborescence du lake |
| Taille du lake | `docker compose run --rm mc du local/lake` | Volume stocké |
| Topic Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders` | 3 partitions |
| Groupes Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups` | Activité de consommation |

## 13. Captures d'écran et résultats

Aucune image de capture n'est versionnée dans ce dépôt. Les vérifications
reproductibles sont les sorties des scripts et les commandes ci-dessous.

**Résultats observés lors de l'exécution du projet** (données simulées ; les
valeurs peuvent varier selon les données générées) :

- **Partie 1** : 2 workers enregistrés, clé `_smoke/cluster_check` relue avec
  succès.
- **Partie 2** : tableau du CA et du panier moyen par ville (4 villes), top 5
  des restaurants, lineage affiché.
- **Partie 3** : résultats DataFrame et SQL identiques ; temps mesurés
  (exemple observé) : UDF 1,41 s contre `when/otherwise` 0,57 s ; Parquet
  partitionné par ville dans `lake/silver/orders_history`.
- **Partie 4** : 200 restaurants, 500 clients, 700 sommets, 9 534 arêtes,
  1 composante connexe, 15 059 motifs, aucun écart supérieur à 0,01 MAD entre
  `aggregateMessages` et `groupBy`.
- **Partie 5** : micro-batches du sink console et fichiers JSON dans
  `lake/bronze/orders_raw`.
- **Partie 6** : table Delta `lake/gold/kpi_city_10min` avec plusieurs versions
  dans `_delta_log` et historique visible avec `DESCRIBE HISTORY`.

Commandes de vérification des résultats :

```bash
docker compose run --rm mc ls --recursive local/lake
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw | head
docker compose run --rm mc ls --recursive local/lake/silver/orders_clean | head
docker compose run --rm mc ls --recursive local/lake/gold/kpi_city_10min | head
docker compose run --rm mc ls --recursive local/lake/checkpoints | head
```

## 14. Checkpoints, reprise et limites techniques

**Fonctionnement des checkpoints :**

- Chaque requête streaming possède son propre dossier dans `lake/checkpoints/`.
- Le sous-dossier `offsets/<batch>` mémorise les offsets Kafka consommés pour
  chaque batch ; `commits/<batch>` marque la fin du batch.
- Au redémarrage avec le même checkpoint, Spark reprend à l'offset suivant le
  dernier batch commité. Les événements produits pendant l'arrêt sont lus.

**Limites de l'exactly-once :**

- La source Kafka est rejouable : les messages restent disponibles dans le topic.
- Le checkpoint mémorise la progression.
- En revanche, les sinks Bronze Parquet, Silver Parquet et Gold Delta sont
  écrits en `append` dans `foreachBatch` sans clé d'idempotence. Un rejeu d'un
  batch (échec après écriture du sink, avant commit du checkpoint) peut créer
  des doublons. La présence des checkpoints ne suffit donc pas à garantir
  l'exactly-once de bout en bout : la garantie est **at-least-once**.
- Le sink console n'a ni transaction ni idempotence.

**Autres limites :**

- Un seul broker Kafka (`replication-factor=1`) : pas de tolérance à la panne
  du broker.
- Le topic a 3 partitions pour permettre le parallélisme de lecture.
- Le dédoublonnage repose sur un état borné par le watermark de 10 minutes : un
  doublon arrivant plus de 10 minutes après l'original n'est pas éliminé.
- Le mode `complete` (q3) recalcule toute la table à chaque batch.
- Les clusters Spark et MinIO tournent sur une seule machine, avec 2 workers de
  2 cœurs et 2 Go chacun.

## 15. Dépannage

| Symptôme | Cause / solution |
|---|---|
| `Custom HTTP endpoint` / S3A inaccessible | Vérifier `MINIO_ENDPOINT=http://minio:9000` et que le conteneur `minio` est en bonne santé. |
| `Class org.apache.hadoop.fs.s3a.S3AFileSystem not found` | Packages Maven non chargés : vérifier l'accès Internet et le volume `spark-ivy`. |
| Premier lancement lent | Téléchargement des packages Maven dans `spark-ivy` (une seule fois). |
| `Topic 'orders' does not exist` | Auto-création désactivée : créer le topic (section 8, étape 6). |
| `NoBrokersAvailable` côté producteur | Depuis un conteneur : `--bootstrap kafka:9092`. Depuis l'hôte : `localhost:29092`. |
| Producteur : `kafka-python manquant` | `docker compose exec jupyter pip install -q -r /home/jovyan/work/requirements.txt`. |
| Partie 4 : référentiel invalide | Vérifier `lake/bronze/reference/restaurants.json` (200 restaurants, 4 villes, 6 catégories), puis relancer `minio-init`. |
| Partie 4 : colonne `category` absente de Silver | Exécuter la Partie 3 avant la Partie 4. |
| Watermark qui ne se déclenche pas | Vérifier le schéma explicite d'`event_time` et l'arrivée de nouveaux événements. |
| `Unable to connect to spark-master` | Vérifier `docker compose ps` et attendre le démarrage du Master. |
| Executors déconnectés du Driver | Recréer le conteneur Driver : `docker compose up -d --force-recreate jupyter`. |
| `bucket does not exist` | `docker compose run --rm mc mb local/lake` ou relancer `minio-init`. |

## 16. Conclusion

Le projet couvre la chaîne complète d'un pipeline Big Data : génération des
données, ingestion Kafka, traitement Spark batch (RDD, SQL/DataFrames,
GraphFrames) et streaming, puis stockage dans un Data Lake MinIO en couches
Bronze, Silver et Gold. Les données sont simulées ; les résultats présentés
correspondent aux exécutions du projet sur ces données.
