# FastFood.ma — Pipeline temps réel Kafka + Spark + MinIO

Projet **Écosystème Big Data 2** (5ᵉ année EMSI) : ingestion d'un flux de commandes
FastFood.ma dans Kafka, traitement par Spark (RDD, SQL/DataFrames, GraphFrames,
Structured Streaming) et stockage dans un Data Lake MinIO organisé en couches
**Bronze → Silver → Gold**.

```
producer.py ──► Kafka (topic orders, 3 partitions)
                  │
                  ▼
        Spark Structured Streaming (Driver = Jupyter, 2 Workers)
                  │
                  ├─► lake/bronze/orders_raw        (JSON bruts, tels que lus)
                  ├─► lake/silver/orders_clean      (Parquet nettoyé/enrichi)
                  └─► lake/gold/kpi_city_10min      (Delta Lake, KPI fenêtrés)
                        lake/checkpoints/            (reprise exactly-once)
```

## 1. Contenu du dépôt

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka KRaft, Spark Master + 2 Workers, MinIO, Jupyter, client `mc` |
| `producer.py` | Générateur : référentiel restaurants, historique batch, flux Kafka (5 % retard, 2 % doublons) |
| `spark/common.py` | SparkSession (S3A + packages), schémas explicites, chemins du lake, helpers |
| `spark/partie1_cluster.py` | Connexion au cluster, version/master/appName/parallélisme, test S3A |
| `spark/partie2_rdd.py` | SparkCore : filter, map/reduceByKey, aggregateByKey, takeOrdered, lineage |
| `spark/partie3_sql.py` | DataFrames + SQL, jointure, UDF vs when/otherwise, Parquet partitionné, `explain(True)` |
| `spark/partie4_graph.py` | GraphFrames : degrés, PageRank, composantes connexes, motifs, aggregateMessages |
| `spark/partie5_streaming.py` | Kafka → console, Bronze JSON, agrégats, watermark 10 min |
| `spark/partie6_pipeline.py` | Dédoublonnage, enrichissement, Silver, fenêtres tumbling/sliding/session, Gold Delta |
| `RAPPORT.md` | Rapport (à exporter en PDF) répondant aux questions théoriques |
| `scripts/run.sh` | Lance un script PySpark en mode Driver (mémoire driver réglable) |

## 2. Prérequis

* Docker Desktop avec au moins **6 Go de RAM** alloués (Kafka + Spark + MinIO + Jupyter).
* Python 3.10+ sur la machine hôte (uniquement pour `producer.py` en mode fichier).
* Ports libres : 8080 (Spark UI), 7077, 8888 (Jupyter), 9000/9001 (MinIO), 29092 (Kafka).

## 3. Démarrage

```bash
# 1. Référentiel statique (200 restaurants) — avant le premier "up"
python producer.py --mode restaurants

# 2. Cluster complet (le service minio-init crée le bucket lake et copie le référentiel)
docker compose up -d

# 3. Topic Kafka `orders` : 3 partitions
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic orders \
    --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --describe --topic orders

# 4. Dépendances Python du producteur dans le conteneur (une fois)
docker compose exec jupyter pip install -q -r /home/jovyan/work/requirements.txt
```

Interfaces :

* Spark Master UI — <http://localhost:8080> (doit afficher **2 workers ALIVE**)
* Spark UI de l'application — <http://localhost:4040>
* JupyterLab — <http://localhost:8888>
* Console MinIO — <http://localhost:9001> (`minioadmin` / `minioadmin`)

## 4. Exécution, partie par partie

Les scripts se lancent **depuis le conteneur Jupyter**, qui joue le rôle de Driver.
`scripts/run.sh` fixe la mémoire du Driver (2 Go par défaut : `DRIVER_MEMORY=3g` pour changer).

```bash
run() { docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh "/home/jovyan/work/spark/$1"; }
```

### Partie 1 — cluster

```bash
run partie1_cluster.py
```
Affiche version de Spark, master, appName, `sc.defaultParallelism`, le nombre
d'Executors enregistrés et valide l'écriture S3A dans `s3a://lake/_smoke`.

### Partie 2 — SparkCore (RDD)

```bash
# historique de 50 000 événements
docker compose exec jupyter python /home/jovyan/work/producer.py --mode file --n 50000
docker compose run --rm mc cp /data/orders_history.jsonl \
    local/lake/bronze/history/orders_history.jsonl

run partie2_rdd.py
```
Sortie : tableau CA + panier moyen par ville, top 5 restaurants, lineage
(`toDebugString`). Capturer le DAG et le nombre de stages dans <http://localhost:4040>.

### Partie 3 — Spark SQL / DataFrames

```bash
run partie3_sql.py
```
Sortie : CA par ville (DataFrame et SQL, identiques), CA par catégorie et par ville,
temps UDF vs `when/otherwise`, `explain(True)` commenté, Parquet partitionné par
ville dans `lake/silver/orders_history/`.

```bash
docker compose run --rm mc ls --recursive local/lake/silver/orders_history | head
```

### Partie 4 — GraphFrames

```bash
run partie4_graph.py
```
Top 10 restaurants par `inDegree`, top 10 clients par `outDegree`, top 10 PageRank,
nombre de composantes connexes et taille de la plus grande, exemples de motifs +
recommandation, CA par restaurant via `aggregateMessages` vérifié par `groupBy`.

> Le premier lancement télécharge `graphframes:0.8.3-spark3.5-s_2.12` et les jars
> Hadoop-AWS dans le volume `spark-ivy` : compter 1 à 2 minutes.

### Partie 5 — Structured Streaming

```bash
# terminal A : producteur temps réel
docker compose exec jupyter python /home/jovyan/work/producer.py \
    --mode kafka --bootstrap kafka:9092 --rate 20

# terminal B : streaming (120 s puis arrêt automatique)
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
    "/home/jovyan/work/spark/partie5_streaming.py" --duration 120
```
Capturer plusieurs micro-batches du sink console et vérifier le Bronze :

```bash
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw | head
```

### Partie 6 — Pipeline de production

```bash
# terminal A : producteur (laisser tourner)
docker compose exec jupyter python /home/jovyan/work/producer.py \
    --mode kafka --bootstrap kafka:9092 --rate 20

# terminal B : pipeline complet
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
    "/home/jovyan/work/spark/partie6_pipeline.py" --duration 240
```

Relire la table Delta et son historique :

```bash
docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
    "/home/jovyan/work/spark/partie6_pipeline.py" --mode history
```

### Preuve de reprise sans perte ni doublon (Partie 6, étape 6)

1. Lancer le producteur et le pipeline, noter le nombre de lignes Silver :

   ```bash
   docker compose exec jupyter python -c "
import os; os.environ['SPARK_MASTER']='spark://spark-master:7077'
from pyspark.sql import SparkSession
s=SparkSession.builder.getOrCreate(); s.sparkContext.setLogLevel('ERROR')
print(s.read.parquet('s3a://lake/silver/orders_clean').count())"
   ```

2. Arrêter le pipeline (`Ctrl+C`), laisser le producteur tourner ~2 minutes,
   puis le relancer avec la même commande.
3. Les checkpoints `lake/checkpoints/silver_orders_clean/offsets/<n>` montrent le
   dernier offset commité ; le redémarrage reprend à l'offset suivant et le
   comptage augmente uniquement des nouveaux événements.

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
       --bootstrap-server localhost:9092 --describe --all-groups
   ```

### Consulter le lake

```bash
docker compose run --rm mc ls --recursive local/lake
docker compose run --rm mc du local/lake
```

## 5. Organisation du bucket `lake`

```
lake/
├── bronze/
│   ├── history/orders_history.jsonl       # historique batch (Partie 2)
│   ├── reference/restaurants.json         # référentiel statique (200 lignes)
│   └── orders_raw/                        # flux JSON brut (Parties 5 et 6)
├── silver/
│   ├── orders_history/                    # Parquet partitionné par city (Partie 3)
│   └── orders_clean/                      # Parquet partitionné city/event_date (Partie 6)
├── gold/
│   └── kpi_city_10min/                    # Delta Lake, KPI tumbling 10 min
└── checkpoints/                           # un dossier par requête streaming
```

## 6. Dépannage

| Symptôme | Cause / solution |
|---|---|
| `Class org.apache.hadoop.fs.s3a.S3AFileSystem not found` | Les packages Maven n'ont pas été chargés : vérifier `extras=("s3",)` dans `build_spark` et la connexion Internet du conteneur. |
| Première exécution très lente | Téléchargement des jars dans le volume `spark-ivy` (une seule fois). |
| `Unable to connect to spark-master` | `docker compose ps` : attendre que le Master soit démarré, le nom de service doit être `spark-master`. |
| Executors qui ne se connectent pas au Driver | Réseau bridge : le Driver tourne dans `jupyter`. Vérifier `SPARK_LOCAL_IP` et relancer `docker compose up -d --force-recreate jupyter`. |
| `KafkaTimeoutError` côté producteur | Depuis un conteneur, utiliser `--bootstrap kafka:9092` ; depuis l'hôte, `localhost:29092`. |
| `Topic 'orders' does not exist` | L'auto-création est désactivée : créer le topic (étape 3). |
| Watermark qui ne se déclenche jamais | Vérifier que `event_time` est bien un timestamp (schéma explicite) et que de nouveaux événements arrivent. |
| MinIO : `bucket does not exist` | `docker compose run --rm mc mb local/lake` ou relancer `minio-init`. |

## 7. Livrables

* Ce dépôt Git (compose + scripts PySpark + README).
* `RAPPORT.md` exporté en PDF (10 pages max).
* Captures obligatoires : Master UI avec 2 workers, DAG et stages (Parties 2 et 3),
  `explain(True)`, sink console multi-batches (Partie 5), `mc ls --recursive` du lake,
  top 10 PageRank + composantes connexes, `DESCRIBE HISTORY`, `kafka-consumer-groups --describe`.
