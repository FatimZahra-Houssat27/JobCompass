# Streaming — Recommandations en temps réel (voie chaude)

Cette couche produit des recommandations **en temps réel** : à chaque nouvel événement Kafka, le candidat
concerné reçoit un **top 10 d'offres**, écrit dans la base de restitution **PostgreSQL**.

```
producteur live ─► Kafka (candidate-interactions) ─► Spark Structured Streaming ─► PostgreSQL
                                                       │ au démarrage :             table recommendations
                                                       │ modèle ALS + indexeurs     vue stream_latency
                                                       │ popularité récente
                                                       ▼
                                              checkpoint HDFS (reprise)
```

## 1. Fichier

| Fichier | Rôle |
|---|---|
| `streaming/recommend_stream.py` | Job Spark Structured Streaming de la voie chaude |
| `infra/postgres/init.sql` | Crée la table `recommendations` et la vue `stream_latency` (couche restitution) |

## 2. Fonctionnement du job

### 2.1 Chargement au démarrage (une seule fois)

Comme le demande la fiche, le modèle et ses préparations d'inférence sont chargés **au démarrage**, depuis HDFS :

- le modèle **ALS** (`/jobcompass/models/als`) ;
- les deux **indexeurs** qui convertissent les identifiants en numéros (`als_user_indexer`, `als_item_indexer`) ;
- les **paires déjà vues** (candidat, offre), pour ne pas recommander une offre déjà consultée ;
- la **popularité récente** (50 offres les plus actives des 60 derniers jours de l'historique), utilisée
  pour les candidats inconnus.

```
>>> Modele charge : 19815 candidats, 78114 offres, 191103 paires deja vues, popularite recente : 50 offres
```

### 2.2 Traitement de chaque micro-batch (toutes les 10 secondes)

1. Lecture du topic Kafka `candidate-interactions` (`startingOffsets = latest`, 2 000 messages au plus par micro-batch).
2. Pour chaque candidat présent dans le lot, on garde son **dernier événement**.
3. **Candidat connu du modèle** → top 10 **ALS**, hors offres déjà vues.
4. **Candidat inconnu** (démarrage à froid) → top 10 de la **popularité récente**.
5. Écriture dans PostgreSQL (table `recommendations`) en **une seule transaction par micro-batch**.

Chaque ligne écrite contient : candidat, offre, rang (1 à 10), score, modèle utilisé (`als` ou
`popularity_recent`), événement déclencheur, heure d'arrivée dans Kafka, heure de prédiction et numéro du micro-batch.

### 2.3 Checkpoint et reprise sans doublon

- Le checkpoint est stocké dans HDFS : `/jobcompass/checkpoints/recommendations`. Spark y note les offsets Kafka
  de chaque micro-batch : après un arrêt, il repart exactement où il s'était arrêté (**aucune perte**).
- Avant d'écrire, le job vérifie si le numéro du micro-batch (`batch_id`) est déjà en base ; si oui, il l'ignore.
  Comme chaque micro-batch est écrit en une seule transaction, il est soit entièrement en base, soit absent
  (**aucun doublon**).

## 3. Lancement

Prérequis : cluster démarré, modèle ALS entraîné (couche ML), base PostgreSQL démarrée (couche restitution).

```bash
# 1. Base de restitution
docker compose up -d postgres

# 2. Job de streaming (en arrière-plan)
docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 /opt/jobs/streaming/recommend_stream.py > /tmp/recommend.log 2>&1"

# 3. Vérifier qu'il est prêt (1 à 2 minutes)
docker exec spark-master grep ">>>" /tmp/recommend.log

# 4. Envoyer des événements en temps réel (20 par seconde)
docker compose --profile producers up -d producer-interactions
```

Arrêt :

```bash
docker compose --profile producers stop producer-interactions
docker exec spark-master pkill -f recommend_stream.py
```

> Le cluster n'a que 2 workers à 1 cœur : le job est limité à 1 cœur (`spark.cores.max = 1`) pour pouvoir
> tourner en même temps que l'archivage (`archive_to_hdfs.py`, à lancer avec `--conf spark.cores.max=1`).

## 4. Résultats et tests

### 4.1 Démarrage du cluster et de la base

Les 8 conteneurs du cluster démarrent, Kafka est `Healthy`, puis PostgreSQL est lancé avec son volume
persistant `jobcompass_pg-data` ; la table `recommendations` est créée automatiquement.

![Cluster démarré](preuves/streaming/20_streaming_cluster.jpeg)
![PostgreSQL et table recommendations](preuves/streaming/21_postgres_tables.jpeg)

### 4.2 Chargement du modèle

Le job charge le modèle ALS (19 815 candidats, 78 114 offres) et la popularité récente, puis se met à l'écoute de Kafka.

![Log du job](preuves/streaming/22_streaming_log.jpeg)

### 4.3 Écritures en base

Pendant que le producteur tourne, les recommandations arrivent dans PostgreSQL : par exemple
**1 410 lignes pour 141 candidats** (10 offres par candidat), toutes produites par l'ALS, car les candidats
du flux live existent déjà dans l'historique.

![Écritures par modèle](preuves/streaming/23_streaming_ecritures.jpeg)

Exemple du top 10 d'un candidat : scores ALS décroissants de 0,962 à 0,776.

![Top 10 d'un candidat](preuves/streaming/24_streaming_recommandations.jpeg)

### 4.4 Test 1 — Délai observé

Délai = heure de prédiction − heure d'arrivée dans Kafka (vue `stream_latency`).

| Mesure | Valeur |
|---|---|
| Délai moyen (tous les micro-batchs) | **11,46 s** |
| Délai maximal | 78,14 s |
| Derniers micro-batchs | 10,7 s à 20,3 s en moyenne, pour 263 à 522 candidats par lot |

Le délai comprend jusqu'à 10 s d'attente du déclencheur, plus le calcul. Il augmente avec la taille du lot
(un lot de 522 candidats → 20 s). Le maximum de 78 s correspond à un rattrapage, quand le job traite d'un coup
les événements accumulés (démarrage ou reprise). On peut le réduire en baissant `RECO_TRIGGER` ou la taille
des micro-batchs.

![Délai](preuves/streaming/25_streaming_latence.jpeg)

### 4.5 Test 2 — Candidat inconnu (démarrage à froid)

Un événement d'un candidat absent du modèle (`nouveau-candidat-001`) est envoyé à la main dans Kafka :

```bash
echo '{"event_id":"test-cold-1","candidate_id":"nouveau-candidat-001","job_id":"offre-test","event_type":"view","weight":1,"event_time":"2026-12-17T20:00:00"}' | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic candidate-interactions
```

Il reçoit bien **10 recommandations du modèle `popularity_recent`** : sans historique, l'ALS ne peut rien prédire,
le système propose les offres les plus actives du moment.

![Démarrage à froid](preuves/streaming/26_streaming_cold_start.jpeg)

### 4.6 Test 3 — Reprise sans perte ni doublon

Le job est arrêté pendant que le producteur continue d'envoyer des événements, puis relancé avec la même commande.

```sql
SELECT COUNT(*) AS lignes,
       COUNT(DISTINCT (batch_id, candidate_id, rank)) AS lignes_uniques,
       MIN(batch_id) AS premier, MAX(batch_id) AS dernier,
       COUNT(DISTINCT batch_id) AS nb_batchs
FROM recommendations;
```

| lignes | lignes_uniques | premier | dernier | nb_batchs |
|---|---|---|---|---|
| 147 340 | 147 340 | 1 | 44 | 44 |

- **lignes = lignes_uniques** → aucun doublon ;
- **44 micro-batchs, numérotés de 1 à 44 sans trou** → aucun micro-batch perdu ; après la relance, la
  numérotation a continué grâce au checkpoint.

![Reprise](preuves/streaming/27_streaming_reprise.jpeg)

## 5. Limites

- **Noms des offres vides** dans les requêtes avec jointure : la table `offers` n'était pas encore remplie
  lors des tests. Elle l'est par `batch/export_to_postgres.py` (couche restitution) ; une fois l'export lancé,
  la même requête affiche le poste et l'entreprise.
- Le modèle ALS **n'est pas réentraîné en continu** : la voie chaude utilise le dernier modèle entraîné par la voie
  froide (`train_als.py`).
- Délai de l'ordre de 10 à 20 s : il s'agit de **micro-batchs**, pas d'un traitement événement par événement.
