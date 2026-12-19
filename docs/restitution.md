# Restitution : PostgreSQL et tableau de bord

Dernière étape du pipeline JobCompass : les résultats du traitement batch (statistiques et machine learning) et ceux du traitement temps réel (recommandations) sont **stockés dans PostgreSQL** puis **affichés dans un tableau de bord Streamlit**.

Branche de travail : `restitution`.

## 1. Place dans l'architecture

```
Djinni + clics simulés
  -> Kafka
  -> HDFS (archivage)
  -> Spark batch  (statistiques + ML)  ---- export_to_postgres.py ----+
  -> Spark Streaming (recommend_stream.py) -------------------------> PostgreSQL --> Streamlit
```

| Composant | Rôle | Responsable |
|---|---|---|
| Docker, Kafka, HDFS | Infrastructure et ingestion | Fatima |
| Statistiques Spark SQL | Indicateurs du livrable 2 | Salma |
| Machine learning | Popularité, ALS, TF-IDF | Saad puis Fatima |
| Streaming | Recommandations temps réel | Saad |
| **Restitution** | **PostgreSQL, export, tableau de bord** | **Yousra** |

## 2. Ce qui a été réalisé

1. Un service **PostgreSQL** dans Docker, avec le schéma de la table `recommendations` et la vue `stream_latency`.
2. Un script d'**export** (`batch/export_to_postgres.py`) qui copie les résultats batch de HDFS vers PostgreSQL.
3. Un **tableau de bord Streamlit** (`dashboard/`) qui lit PostgreSQL et se rafraîchit seul.
4. L'**intégration du streaming** de Saad : vérification que son script écrit dans la table prévue, puis test de bout en bout.
5. La **reconstruction des données et du pipeline** en local (le dépôt GitHub ne contient que le code) et la validation des chiffres.

## 3. Choix techniques

**Pourquoi PostgreSQL.** Les résultats sont des tables simples. SQL permet de les joindre aux noms des offres, Spark écrit dans PostgreSQL directement via JDBC, et Streamlit s'y connecte facilement.

**Pourquoi Streamlit.** Un tableau de bord en Python pur, sans code front-end, qui se lance dans un conteneur.

**Idempotence.** Le streaming enregistre un `batch_id` par micro-batch. Si un micro-batch est rejoué après une panne et qu'il est déjà en base, il est ignoré (logique écrite par Saad).

## 4. Base de données

Fichier : `infra/postgres/init.sql`, exécuté au premier démarrage du conteneur.

### Table `recommendations` (temps réel)

| Colonne | Type | Rôle |
|---|---|---|
| `id` | BIGSERIAL | Clé primaire |
| `candidate_id` | TEXT | Candidat |
| `job_id` | TEXT | Offre recommandée |
| `rank` | INT | Rang (1 à 10) |
| `score` | DOUBLE PRECISION | Score du modèle |
| `model` | TEXT | `als` ou `popularity_recent` (cold start) |
| `trigger_event_id` | TEXT | Événement Kafka qui a déclenché la prédiction |
| `event_time` | TIMESTAMP | Heure de l'événement |
| `kafka_timestamp` | TIMESTAMP | Heure d'arrivée dans Kafka |
| `prediction_time` | TIMESTAMP | Heure d'écriture de la prédiction |
| `batch_id` | BIGINT | Micro-batch Spark |

Deux index : `(candidate_id, prediction_time DESC)` et `(batch_id)`.

### Vue `stream_latency`

Par micro-batch : nombre de recommandations, nombre de candidats, délai moyen et délai maximal entre l'arrivée dans Kafka et l'écriture en base.

```
délai = prediction_time - kafka_timestamp
```

### Tables alimentées par l'export

| Table | Contenu | Lignes obtenues |
|---|---|---|
| `ind_interaction_types` | Répartition view / save / apply | 3 |
| `ind_monthly_activity` | Activité mensuelle | 47 |
| `ind_top_jobs` | Top 10 des offres | 10 |
| `ind_job_position_performance` | Performance par intitulé de poste | 40 931 |
| `ml_metrics` | Métriques des modèles (JSON) | 3 |
| `batch_recommendations` | Top 10 ALS par candidat | 198 150 (19 815 candidats x 10) |
| `offers` | `job_id`, poste, entreprise, mot-clé principal | 141 897 |

## 5. Configuration Docker

- Le service `postgres` (image `postgres:16-alpine`) a été ajouté à `docker-compose.yml`, avec un volume `pg-data` (les données survivent à un redémarrage) et un `healthcheck`.
- Le service `dashboard` est construit depuis `./dashboard` et expose le port **8501**.
- Les variables `POSTGRES_DB`, `POSTGRES_USER` et `POSTGRES_PASSWORD` sont dans `.env` (non versionné). `.env.example` contient la même clé avec une valeur à remplacer (`change_me`).
- Le volume `pg-data` a dû être déclaré dans la section `volumes:` du compose (commande `sed` appliquée à cet effet).

## 6. Script d'export : `batch/export_to_postgres.py`

Lit les résultats dans HDFS (`hdfs://namenode:8020/jobcompass`) et les écrit dans PostgreSQL par JDBC.

| Source HDFS | Table PostgreSQL |
|---|---|
| `indicators/<nom>` (un dossier par indicateur) | `ind_<nom>` |
| `reference/ml_metrics/<nom>` | `ml_metrics` (colonnes `name`, `json`) |
| `reference/als_recommendations` | `batch_recommendations` |
| `reference/jobs` | `offers` |

### Corrections apportées à la version du kit

| Problème | Correction |
|---|---|
| `mode="overwrite"` supprimait puis recréait la table : dangereux dès qu'une vue ou un join en dépend | Option `truncate=true` : la table reste, seules les lignes sont remplacées |
| `df.count()` après l'écriture recalculait tout le DataFrame | `cache()` avant, `unpersist()` après |
| Insertions JDBC lentes | `reWriteBatchedInserts=true` dans l'URL et `batchsize=10000` |
| `try/except` sur l'export des offres : une erreur passait inaperçue | Suppression du `try/except` : l'échec est visible |
| Risque de type différent pour `job_id` entre les deux tables | Affichage des `dtypes` dans le script. Résultat : `string` dans les deux, aucun `cast` nécessaire |

La colonne identifiant des offres s'appelle `id` dans `reference/jobs` (et non `job_id`) : le script la renomme en `job_id`.

## 7. Tableau de bord : `dashboard/`

Fichiers : `app.py`, `Dockerfile` (Python 3.11), `requirements.txt` (Streamlit 1.39.0, pandas, SQLAlchemy, psycopg2). Adresse : **http://localhost:8501**. La page se recharge toute seule toutes les 10 secondes (`DASHBOARD_REFRESH`).

### Onglet « Temps réel »

- Quatre compteurs : recommandations écrites, candidats servis, délai moyen sur les 20 derniers lots, dernière prédiction.
- Graphique du délai par micro-batch (moyen et maximal).
- Répartition par modèle (`als` / `popularity_recent`).
- Tableau des 30 dernières recommandations avec le poste et l'entreprise (join sur `offers`).
- Recherche des recommandations d'un candidat par son `candidate_id`.

### Onglet « Indicateurs batch »

Pour chaque table `ind_*` : un graphique en barres (si les colonnes s'y prêtent) et le tableau (500 lignes au maximum).

### Onglet « Modèles ML »

Les métriques de chaque modèle (JSON) et le nombre de candidats disposant d'un top 10 ALS.

Si une table n'existe pas encore, l'onglet affiche un message au lieu d'une erreur.

## 8. Reproduire le travail

Dans le terminal **Ubuntu (WSL)**, pas dans PowerShell.

```bash
git clone https://github.com/FatimZahra-Houssat27/JobCompass.git jobcompass
cd jobcompass && git checkout restitution

# configuration
cp .env.example .env
printf "\nPOSTGRES_DB=jobcompass\nPOSTGRES_USER=jobcompass\nPOSTGRES_PASSWORD=jobcompass\n" >> .env

# infrastructure
docker compose up -d
```

Ensuite, dans l'ordre :

1. Télécharger les données et alimenter Kafka/HDFS (guide du livrable 3, phases A et B).
2. Statistiques : `analysis.py`, `interaction_types.py`, `top_jobs.py`, `job_position_analysis.py`.
3. Installer `numpy` sur les trois conteneurs Spark :
   ```bash
   for c in spark-master spark-worker-1 spark-worker-2; do docker exec -u root $c pip install numpy; done
   ```
4. ML : `prepare_eval.py`, `train_als.py` (environ 15 min), `train_content.py`, `export_als_recs.py`.
5. Export vers PostgreSQL :
   ```bash
   docker exec spark-master /opt/spark/bin/spark-submit \
     --packages org.postgresql:postgresql:42.7.3 \
     /opt/jobs/batch/export_to_postgres.py
   ```
6. Tableau de bord : `docker compose up -d --build dashboard`.
7. Temps réel :
   ```bash
   docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
     /opt/jobs/streaming/recommend_stream.py > /tmp/recommend.log 2>&1"
   docker compose --profile producers up -d producer-interactions
   ```
   Attendre dans `/tmp/recommend.log` la ligne `>>> Recommandations en temps reel ...` avant de lancer le producteur.

Les scripts du ML s'appellent `prepare_eval.py`, `train_als.py`, etc. (les noms `01_prepare.py` des anciens guides sont obsolètes).

## 9. Vérifications effectuées

| Vérification | Résultat |
|---|---|
| Tables présentes dans PostgreSQL | 8 tables, plus la vue `stream_latency` |
| Jointure `batch_recommendations` x `offers` | 198 150 lignes sur 198 150 ont un nom d'offre |
| Interactions simulées | 200 000 : view 114 998 (57,50 %), apply 49 363 (24,68 %), save 35 639 (17,82 %) |
| Candidats / offres distincts dans les interactions | 19 815 / 78 114 |
| Offre la plus active | 1 706 interactions (909 vues, 328 sauvegardes, 469 candidatures) |
| Compatibilité du streaming avec la table | Les 10 colonnes écrites par `recommend_stream.py` correspondent à `recommendations` |

### Métriques ML (jeu de test)

| Jeu | Méthode | recall@10 |
|---|---|---|
| Global | Popularité récente | 0,024 |
| Global | ALS (rank 10, regParam 0,05) | 0,012 |
| Catalogue (5 000 offres avec texte) | Popularité récente | 0,2734 |
| Catalogue | ALS | 0,0288 |
| Catalogue | TF-IDF | 0,0468 |

La popularité l'emporte dans les deux cas. L'explication avancée par l'équipe (les offres ne reçoivent des clics que pendant une quarantaine de jours, donc ALS apprend surtout sur des offres expirées) est une **hypothèse**, pas un résultat démontré.

### Test temps réel

Chargement du modèle : 19 815 candidats, 78 114 offres, 191 103 paires déjà vues, 50 offres populaires pour le cold start. Sur le test, avec le producteur à 20 événements par seconde :

| Mesure | Valeur |
|---|---|
| Micro-batchs écrits | 9 |
| Recommandations écrites | 16 450 |
| Recommandations par micro-batch (batchs 5 à 9) | 1 270 à 1 890, soit 10 par candidat |
| Délai moyen Kafka -> PostgreSQL (batchs 5 à 9) | 4,0 à 5,9 s |
| Délai maximal (batchs 5 à 9) | 7,2 à 10,9 s |

**Lecture du délai.** Le déclencheur du streaming est de 10 secondes : un événement attend en moyenne le prochain micro-batch avant d'être traité. Ce délai mesure donc surtout ce déclencheur, pas le temps de calcul du modèle.

## 10. Problèmes rencontrés

| Problème | Solution |
|---|---|
| Téléchargement Hugging Face bloqué | Résolution DNS réparée dans WSL (`/etc/resolv.conf` avec 8.8.8.8 et 1.1.1.1, `generateResolvConf = false` dans `/etc/wsl.conf`), puis téléchargement par `wget -c` |
| Erreur sur le volume `pg-data` | Déclaration ajoutée dans la section `volumes:` du compose |
| Docker introuvable dans la distribution WSL | Intégration WSL activée dans Docker Desktop |
| ML : `numpy` manquant dans les conteneurs Spark | `pip install numpy` dans `spark-master` et les deux workers |
| Entraînement ALS long | Lancé avec `nohup` et un fichier de log, suivi avec `tail` |
| Offres sans nom dans les jointures | Colonne `id` renommée en `job_id` dans l'export |


## 11. Captures d'écran

Dossier : `docs/preuves/restitution/`.

![Temps réel : dernières recommandations](preuves/restitution/TR3.png)
![Modèles ML](preuves/restitution/ML.png)
![Temps reel : compteurs et delai](preuves/restitution/TR1.png)
![Indicateurs batch : types d'interactions](preuves/restitution/ID.png)
![Indicateurs batch : top offres](preuves/restitution/ID8.png)
![Modeles ML : metriques](preuves/restitution/ML2.png)
