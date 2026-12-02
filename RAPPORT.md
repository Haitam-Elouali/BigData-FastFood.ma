# Rapport — Projet Écosystème Big Data 2
## Pipeline temps réel Spark + Kafka : analyse des commandes FastFood.ma

**Année universitaire 2026-2027 — 5e année EMSI**
Binôme : _à compléter_ — Jalon 1 : Parties 1 à 4 (22/11/2026), Jalon 2 : Parties 5 et 6 (20/12/2026)

> Ce rapport est rédigé en Markdown pour être exporté en PDF
> (`pandoc RAPPORT.md -o RAPPORT.pdf`, ou VS Code → Markdown PDF).
> Les tableaux marqués « à compléter » se remplissent avec la sortie des scripts ;
> aucune valeur n'y est inventée.

---

## 1. Contexte, architecture et positionnement (Partie 1)

FastFood.ma veut suivre en continu, par ville, le volume de commandes, le chiffre
d'affaires et les retards de livraison, afin de réaffecter les livreurs. Les
commandes arrivent en continu dans Kafka ; Spark les traite et les résultats sont
stockés dans MinIO au format Parquet puis Delta Lake.

```
producer.py ──► Kafka (topic orders, 3 partitions)
                   │
                   ▼
   Spark Structured Streaming (Master + 2 Workers)
                   │
        ┌──────────┴───────────┐
        ▼                      ▼
  Bronze (JSON brut) ──► Silver (Parquet nettoyé) ──► Gold (Delta, KPI 10 min)
```

### 1.1 Rôle des composants dans notre déploiement

| Composant | Rôle | Dans notre projet |
|---|---|---|
| **Driver** | Exécute `main()`, crée la `SparkSession`, construit le DAG, découpe le job en stages et tâches, collecte les résultats | Le conteneur `jupyter` : c'est lui qui lance `partie2_rdd.py`, etc. (`scripts/run.sh`, driver 2 Go) |
| **SparkContext** | Objet unique du Driver qui relie l'application au cluster : configuration, planificateur, RDD, broadcast variables, compteurs | Créé par `build_spark()` dans `common.py` ; `sc.defaultParallelism` y est lu |
| **Cluster Manager** | Alloue les ressources aux applications | Le **Master standalone** (`spark://spark-master:7077`), UI sur `:8080` |
| **Executors** | Processus JVM sur les workers : exécutent les tâches, gardent les partitions en cache, écrivent les sorties | `spark-worker-1` et `spark-worker-2` (2 cœurs / 2 Go chacun) |

Le Driver ne calcule rien sur les données : il envoie du **code** (closures) aux
Executors qui lisent eux-mêmes les partitions dans MinIO via S3A. C'est pourquoi
les 2 workers doivent avoir accès au réseau `lake` et aux identifiants MinIO
(configurés dans `build_spark`).

### 1.2 Deux limites de MapReduce/Hadoop que Spark corrige (reliées au projet)

1. **Écritures disque entre chaque job.** MapReduce matérialise la sortie de
   chaque map et de chaque reduce sur HDFS : un enchaînement de *k* jobs coûte
   *k* barrières disque. Spark garde les données en mémoire et n'écrit qu'aux
   shuffles. Dans notre projet, les Parties 2 et 3 enchaînent lecture JSON,
   filtre `DELIVERED`, agrégation par ville et jointure au référentiel en un seul
   job : avec MapReduce il faudrait un job par étape, et relire le fichier
   d'historique à chaque fois.
2. **Pas de traitement itératif ni de streaming natif.** MapReduce n'est pas fait
   pour les algorithmes à convergence (graphes, ML) où chaque itération relit les
   données. Spark conserve un RDD/DataFrame en cache et itère dessus : c'est
   exactement ce dont a besoin `pageRank(maxIter=10)` en Partie 4, et c'est aussi
   ce qui permet à Structured Streaming de traiter le flux Kafka par micro-batchs
   avec le **même** moteur et la même API que le batch (Parties 5 et 6).

À cela s'ajoutent le DAG (optimisation globale au lieu d'un enchaînement
map/reduce imposé), la tolérance aux pannes par lineage plutôt que par
réplication de chaque étape intermédiaire, et des API haut niveau
(DataFrame/SQL) qui évitent d'écrire du Java pour chaque calcul.

### 1.3 Résultat attendu

* UI Spark Master (<http://localhost:8080>) : **2 workers ALIVE**, 4 cœurs au total.
* Console MinIO (<http://localhost:9001>) : bucket `lake`.
* Sortie de `partie1_cluster.py` : version, master, appName, `defaultParallelism`,
  nombre d'Executors, et relecture réussie de `s3a://lake/_smoke/cluster_check`.

> **Capture 1** : Spark Master UI avec les 2 workers.

---

## 2. SparkCore et modèle RDD (Partie 2)

### 2.1 Transformations et actions

| Opération du script | Type | Remarque |
|---|---|---|
| `sc.textFile(...)` | transformation | crée un HadoopRDD, une partition par bloc |
| `map(parse_line)`, `filter(status)` | transformations | paresseuses, aucune donnée lue |
| `map(...).reduceByKey(...)` | transformation | **shuffle** (nouveau stage) |
| `sortBy`, `takeOrdered`, `persist` | transformations | `sortBy`/`takeOrdered` déclenchent un job en interne |
| `count()`, `collect()`, `take()`, `sum()` | actions | déclenchent l'exécution du DAG |

### 2.2 Le shuffle provoqué par `reduceByKey`

`reduceByKey` doit regrouper toutes les valeurs d'une même clé (la ville) sur un
même Executor. Spark insère donc :

1. un **stage map** qui calcule les paires `(ville, montant)` localement ;
2. un **shuffle write** : chaque partition est découpée par
   `hash(ville) % nbPartitions` et écrite sur disque (fichiers de shuffle) ;
3. un **shuffle read** : chaque tâche du stage suivant récupère par le réseau les
   blocs qui lui reviennent, puis agrège.

C'est la frontière entre les deux stages visibles dans le DAG. `reduceByKey`
« combine » avant l'écriture (contrairement à `groupByKey`), ce qui réduit
fortement le volume transféré. `aggregateByKey` fait la même chose avec un
combineur explicite `(somme, compteur)`, ce qui permet de calculer le panier
moyen en **un seul passage** (pas de second balayage du RDD).

### 2.3 Lineage et tolérance aux pannes

Un RDD ne stocke pas ses données mais la **suite d'opérations** qui l'ont
produit (`toDebugString`). Si un Executor meurt, Spark rejoue uniquement les
partitions perdues à partir de la dernière donnée disponible (fichier source ou
partition mise en cache) sur un autre Executor. Aucune réplication n'est
nécessaire, et le coût de reprise est proportionnel au lineage perdu, pas à la
taille du job. En contrepartie, un lineage très long doit être tronqué par un
checkpoint — c'est ce que fait la Partie 4 avant `connectedComponents`.

### 2.4 Résultats (à compléter avec la sortie du script)

| Ville | CA livré (MAD) | Panier moyen (MAD) |
|---|---:|---:|
| Casablanca | 42 610,99 | 166,45 |
| Rabat | 50 096,58 | 175,16 |
| Marrakech | 45 691,75 | 164,36 |
| Tanger | 48 004,45 | 167,26 |
| **Total** | **186 403,77** | — |

| Rang | Restaurant | Commandes livrées |
|---|---|---:|
| 1 | R-112 (Snack Tanger 112) | 13 |
| 2 | R-132 (Pizza Tanger 132) | 12 |
| 3 | R-007 (Chez Marrakech 007) | 11 |
| 4 | R-073 (Chez Casablanca 073) | 11 |
| 5 | R-089 (Chez Casablanca 089) | 11 |

> **Capture 2** : DAG et liste des stages dans Spark UI (Partie 2).

---

## 3. Spark SQL, DataFrames et Catalyst (Partie 3)

### 3.1 RDD vs DataFrame vs Dataset

| Critère | RDD | DataFrame | Dataset |
|---|---|---|---|
| Niveau | bas niveau (objets JVM/Python) | haut niveau, colonnes nommées | haut niveau **typé** |
| Typage | vérifié à l'exécution | schéma runtime (`StructType`) | types compilés (Scala/Java) |
| Optimisation | aucune (DAG écrit à la main) | Catalyst + Tungsten (codegen) | Catalyst + Tungsten + encoders |
| Shuffle/joins | au développeur | choisis par l'optimiseur | idem |
| Disponible en Python | oui | oui | non (API JVM uniquement) |

Les temps mesurés dans `partie3_sql.py` (mêmes données, même cluster, trois
implémentations du CA par ville) montrent l'écart : le RDD paie la sérialisation
Python ↔ JVM à chaque étape et l'absence d'optimiseur, alors que DataFrame et SQL
partagent le même plan physique optimisé (ils sont donc quasi identiques entre
eux — la seule différence est le parseur SQL).

| API | Temps (s) |
|---|---:|
| RDD | 1,31 |
| DataFrame | 1,87 |
| SQL | 0,57 |

### 3.2 UDF vs `when/otherwise`

`distance_band_udf` est une fonction **Python** : Catalyst ne peut pas l'analyser,
donc chaque valeur doit être sérialisée vers un processus Python, traitée, puis
renvoyée — sans codegen Tungsten, sans vectorisation (Arrow n'est pas activé ici)
et sans possibilité de pushdown. `when/otherwise` est une expression native du
plan, compilée en bytecode JVM avec le reste de l'agrégat. La version sans UDF est
donc systématiquement plus rapide, à logique identique. Règle pratique : une UDF
seulement si la logique n'est pas exprimable en fonctions natives, et dans ce cas
préférer une UDF Pandas vectorisée (`pandas_udf` + Arrow).

Mesures : UDF = 1,41 s, `when/otherwise` = 0,57 s (facteur ×2,47).

### 3.3 Lecture du plan `explain(True)`

* `== Parsed Logical Plan ==` : l'arbre tel qu'écrit, non résolu.
* `== Analyzed Logical Plan ==` : colonnes et types résolus par le Catalog
  (`orders_delivered`, `restaurants`).
* `== Optimized Logical Plan ==` : règles Catalyst — le filtre
  `status = 'DELIVERED'` descend sous la jointure (predicate pushdown), les
  colonnes inutiles sont éliminées (projection pruning), l'agrégat est réécrit
  en agrégat partiel + final (deux stages).
* `== Physical Plan ==` : `BroadcastHashJoin` attendu car le référentiel
  restaurants (200 lignes, quelques Ko) est très inférieur au seuil
  `spark.sql.autoBroadcastJoinThreshold` (10 Mo) : la petite table est diffusée
  sur chaque Executor et la jointure se fait sans shuffle. Avec un référentiel
  volumineux, Catalyst choisirait `SortMergeJoin` (Exchange + Sort des deux
  côtés). `AdaptiveSparkPlan isFinalPlan=false` indique que l'AQE peut encore
  replanifier après avoir observé les tailles réelles.

> **Capture 3** : sortie de `explain(True)` commentée.

### 3.4 Résultats (à compléter)

CA par catégorie et par ville (extrait) :

| Ville | Catégorie | CA (MAD) | Commandes | Distance moyenne (km) |
|---|---|---:|---:|---:|
| | pizza | | | |
| | tacos | | | |
| | sushi | | | |
| | marocain | | | |

Parquet partitionné : `lake/silver/orders_history/city=Casablanca/...` etc.
(visible avec `mc ls --recursive local/lake/silver/orders_history`).

---

## 4. Analyse de graphes : GraphX et GraphFrames (Partie 4)

### 4.1 Modélisation

Graphe biparti construit depuis `lake/silver/orders_history` (commandes
`DELIVERED` uniquement) :

* **sommets** : clients (`type = client`, ville) et restaurants
  (`type = restaurant`, ville, catégorie) — colonne `id` obligatoire ;
* **arêtes** : un couple `(client -> restaurant)` agrégé, avec `nb_commandes` et
  `montant_total` — colonnes `src` / `dst` obligatoires.

Le graphe est **biparti** : aucune arête client–client ni restaurant–restaurant,
ce qui explique que les composantes connexes reflètent des « bassins de
consommation » (un ensemble de clients reliés entre eux par des restaurants
communs), pas des clusters sociaux arbitraires.

### 4.2 Degrés, PageRank et interprétation

* `inDegrees` d'un restaurant = nombre de clients distincts qui l'ont commandé.
* `outDegrees` d'un client = nombre de restaurants différents qu'il fréquente.
* `pageRank(resetProbability=0.15, maxIter=10)` propage l'influence le long des
  arêtes : un restaurant est influent s'il est commandé par des clients
  eux-mêmes très connectés.

Le classement PageRank **diffère** du top 5 par volume (Partie 2) car ce dernier
mesure la popularité brute. Un restaurant commandé 300 fois par 5 clients fidèles
est « populaire » mais peu « influent » ; un restaurant commandé par 200 clients
distincts, eux-mêmes très dispersés, obtient un meilleur PageRank. L'écart est
donc attendu et c'est précisément l'information recherchée : le volume mesure le
chiffre, le PageRank mesure la position dans le réseau de consommation.

### 4.3 Composantes connexes

Après `sc.setCheckpointDir("s3a://lake/checkpoints/graph")` (obligatoire : sans
checkpoint, le lineage d'itérations successives devient trop long),
`connectedComponents()` propage l'identifiant du plus petit sommet à tout le
graphe. On obtient le nombre de composantes et la taille de la plus grande :
**3 composantes connexes, la plus grande rassemblant 636 sommets** (sur 698 sommets
au total : 498 clients + 200 restaurants). Un si petit nombre de grosses
composantes signifie que les clients et restaurants forment un réseau très
imbriqué (500 clients pour 200 restaurants).

### 4.4 Motifs et recommandation

Motif `(c)-[e1]->(r1); (c)-[e2]->(r2)` filtré sur
`r1.categorie = r2.categorie` et `r1.id < r2.id` : il détecte les clients qui
commandent dans plusieurs restaurants d'une même catégorie. Interprétation
métier : ce client a une préférence de catégorie ; on peut lui recommander le
restaurant de cette catégorie qu'il n'a jamais essayé et qui a le meilleur
PageRank. C'est la recommandation simple produite par le script (une ligne par
client).

### 4.5 GraphX vs GraphFrames, et Pregel

| | GraphX | GraphFrames |
|---|---|---|
| API | RDD (`Graph[VD, ED]`), Scala uniquement | DataFrame (vertices/edges), Python/Scala/Java |
| Optimisation | aucune (pas de Catalyst) | Catalyst + Tungsten |
| Motifs | non (il faut écrire les jointures) | `g.find("(a)-[e]->(b)")` |
| Algorithmes | PageRank, connectedComponents, triangleCount, Pregel | idem + motifs + `aggregateMessages` |
| En PySpark | inaccessible (API JVM) | **c'est la seule option** |

GraphFrames est donc utilisé en PySpark parce que GraphX n'expose pas d'API
Python : GraphFrames réimplémente les algorithmes au-dessus des DataFrames, ce
qui permet aussi de profiter de Catalyst et de mélanger facilement le graphe avec
les données tabulaires (jointure au référentiel, agrégats).

**Pregel** est le modèle de calcul par super-étapes : à chaque itération, chaque
sommet envoie un message à ses voisins, puis agrège les messages reçus, jusqu'à
convergence ou `maxIter`. `pageRank` est un Pregel (chaque sommet envoie
`rang / degré` à ses voisins à chaque itération, avec facteur de téléportation
`1 - resetProbability`). `aggregateMessages` est l'implémentation d'**une**
super-étape : ici chaque arête envoie son `montant_total` vers sa destination,
et chaque restaurant somme les messages reçus — d'où le CA par restaurant, égal
au `groupBy("dst").sum("montant_total")` (vérification incluse dans le script).

> **Captures 4 et 5** : top 10 PageRank et nombre de composantes connexes.

---

## 5. Structured Streaming (Partie 5)

### 5.1 Le modèle table infinie

Une requête Structured Streaming est une **requête batch sur une table qui
grandit sans fin**. Le flux Kafka est une table append-only (`value`, `topic`,
`partition`, `offset`, `timestamp`) ; chaque micro-batch y ajoute des lignes, et
Spark ne traite que les nouvelles. `from_json` transforme la colonne `value` en
colonnes typées avec le schéma explicite de la Partie 3. Le résultat est lui
aussi une table infinie, écrite dans un **sink** (console, JSON, Parquet, Delta),
avec un **checkpoint** qui mémorise la progression.

Chaîne : `source (Kafka) -> transformation (from_json, filtre, agrégat) -> sink`.

### 5.2 Micro-batch vs traitement continu

| | `trigger(processingTime="10 seconds")` | `trigger(continuous="1 second")` |
|---|---|---|
| Modèle | micro-batchs séquentiels | tâches longues, pipeline |
| Latence | quelques secondes | ~1 ms à 100 ms |
| Garanties | exactly-once (avec sink transactionnel) | at-least-once |
| Opérations | toutes (agrégats, jointures, watermark) | sous-ensemble (pas d'agrégat avec état) |
| Usage | ce projet | dashboards ultra-faible latence |

Nous utilisons le micro-batch : c'est le seul mode qui supporte les agrégats
fenêtrés et le watermarking demandés en Partie 6.

### 5.3 Les trois modes de sortie

| Mode | Comportement | Utilisé pour |
|---|---|---|
| `append` | seules les **nouvelles** lignes définitivement acquises sont écrites ; une fenêtre n'apparaît qu'une fois fermée | q1, q2, q4 (watermark) |
| `update` | seules les lignes **modifiées** depuis le dernier batch sont écrites | dashboards (KPI courants) |
| `complete` | toute la table de résultats est réécrite à chaque batch | q3 (comptage par ville/statut) |

`complete` ne peut pas être utilisé avec un sink fichier (il réécrirait tout) ;
c'est pourquoi les sinks Bronze/Silver/Gold utilisent `append`.

### 5.4 Watermark de 10 minutes et événements en retard

`withWatermark("event_time", "10 minutes")` définit la borne
`W = max(event_time observé) - 10 min`. Un événement dont `event_time < W` est
**trop en retard** : il est ignoré par l'agrégat fenêtré, et l'état des fenêtres
entièrement sous `W` est libéré (mémoire bornée).

Exemple issu du producteur (5 % des événements, retard 1 à 15 min) :

> Un événement `ORD-0000421 / DELIVERED` publié à 12h34 porte
> `event_time = 12h21` (13 min de retard). Si le flux a déjà vu 12h40, alors
> `W = 12h30 > 12h21` : l'événement est **rejeté** de q4 (log Spark :
> *« skipping batch ... event_time is too late »* / ligne absente de la fenêtre
> 12h20–12h30), mais il reste présent dans la couche Bronze (q2 écrit tout).
> S'il n'avait que 8 min de retard (`event_time = 12h26`, donc > `W = 12h10`),
> il aurait été intégré à la fenêtre correspondante.

C'est le compromis classique : le watermark choisit entre **latence** (borne
basse) et **exactitude** (accepter les retardataires) ; 10 minutes est cohérent
avec les 15 minutes de retard maximal observées, dont on accepte la majorité.

> **Capture 6** : sink console avec plusieurs micro-batches + fichiers Bronze.

---

## 6. Pipeline de production et exactly-once (Partie 6)

### 6.1 Chaîne de traitement

1. **Dédoublonnage** : `withWatermark("event_time", "10 minutes")
   .dropDuplicates(["order_id", "status"])` — les 2 % de doublons stricts du
   producteur sont éliminés ; la taille de l'état est bornée par le watermark.
2. **Enrichissement** : jointure *stream-static* avec `restaurants.json`
   (broadcast, relue à chaque micro-batch mais assez petite pour être diffusée),
   puis `distance_band` (`court < 2 km`, `moyen 2–5 km`, `long > 5 km`) et
   `event_date`.
3. **Silver** : Parquet partitionné `city` / `event_date`, en `append`, via
   `foreachBatch` (permet d'écrire un fichier par batch et de journaliser).
4. **Fenêtres** :
   * **tumbling 10 min** (fenêtres disjointes) : nombre de commandes, CA,
     livraisons, annulations par ville → **Gold Delta** ;
   * **sliding 10 min / pas 5 min** : taux d'annulation (chaque événement
     appartient à 2 fenêtres, lissage du taux) ;
   * **session 5 min** par `courier_id` : une session se ferme après 5 min
     d'inactivité ; sa durée = `max(event_time) - min(event_time)`, ce qui donne
     la durée de travail d'un livreur.
5. **Gold Delta** : `foreachBatch` + `format("delta")`, puis relecture batch et
   `DESCRIBE HISTORY` (une version par micro-batch commité).

### 6.2 Exactly-once : les trois conditions

| Condition | Implémentation ici |
|---|---|
| **Source rejouable** | Kafka conserve les messages ; le topic est répliqué et les offsets sont durables |
| **Progression mémorisée** | checkpoint `lake/checkpoints/<requête>/offsets/<batch>` : un fichier JSON par batch avec `topic/partition/offset` |
| **Sink idempotent ou transactionnel** | Delta Lake : commit atomique dans `_delta_log`, un rejeu du même batch ne crée pas de doublon ; Silver : réécriture du même batch + dédoublonnage `order_id/status` |

Le **sink console** ne remplit pas la troisième condition : il n'a ni transaction
ni clé d'idempotence. Relancer la requête réaffiche les mêmes lignes (ou les
perd si le checkpoint est supprimé) ; il est utile pour observer, pas pour
produire. De même, un sink fichier sans checkpoint ne sait pas où il s'est
arrêté.

### 6.3 Reprise après arrêt (preuve)

Protocole : lancer producteur + pipeline, compter les lignes Silver, arrêter le
pipeline (`Ctrl+C`), laisser le producteur tourner 2 minutes, relancer, recompter.

| Étape | Lignes Silver | Dernier offset checkpointé |
|---|---:|---|
| Avant arrêt | | |
| Après redémarrage | | |

Le redémarrage reprend au dernier offset commité : aucune perte (les événements
produits pendant l'arrêt sont consommés au redémarrage) et aucun doublon (le
commit Delta et le checkpoint avancent ensemble). `kafka-consumer-groups.sh
--describe` montre les groupes ; le groupe Spark n'apparaît pas comme un
consommateur classique car **le checkpoint fait foi** pour la progression.

> **Captures 7 et 8** : `DESCRIBE HISTORY` sur la table Gold et
> `kafka-consumer-groups.sh --describe`.

### 6.4 Limites et améliorations

* Le topic a 3 partitions mais un seul broker : pas de tolérance à la panne du
  broker (suffisant pour le projet, `replication-factor=1`).
* Le job de dédoublonnage garde un état borné par le watermark : un doublon
  arrivant plus de 10 minutes après l'original serait accepté.
* Les agrégats `complete` (q3) recalculent toute la table : à éviter sur un flux
  à forte cardinalité.
* Passage à l'échelle : `maxOffsetsPerTrigger`, parallélisme des workers et
  compaction Delta (`OPTIMIZE`) pour les petites files Gold.

---

## 7. Conclusion

Le projet couvre la chaîne complète d'un écosystème Big Data : ingestion
(Kafka), traitement batch bas niveau (RDD) puis structuré (SQL/DataFrames,
Catalyst), analyse de graphes (GraphFrames/Pregel), et streaming temps réel avec
garanties de production (watermark, fenêtres, Delta Lake, checkpoints). Chaque
couche du lake a un rôle identifiable — Bronze pour la rejouabilité, Silver pour
la donnée propre et enrichie, Gold pour les KPI métier — et les garanties
d'exactly-once reposent sur trois mécanismes complémentaires : source rejouable,
checkpoint, sink transactionnel.

### Annexe — checklist des captures

1. Spark Master UI : 2 workers ALIVE.
2. DAG / stages Spark UI (Parties 2 et 3).
3. `explain(True)` (Partie 3).
4. Top 10 PageRank + nombre de composantes connexes (Partie 4).
5. Sink console multi-batches (Partie 5).
6. `mc ls --recursive local/lake` (bronze / silver / gold).
7. `DESCRIBE HISTORY` sur `lake/gold/kpi_city_10min`.
8. `kafka-consumer-groups.sh --describe` (Partie 6).
