# JobCompass — Pipeline Big Data de recommandation d'offres d'emploi

Plateforme de recommandation d'offres d'emploi basée sur les compétences et le profil des candidats.
Projet des modules **Big Data Plateformes** et **Big Data Analytics** (Pr. El Ghali Btihal).

Le pipeline collecte un flux d'événements dans **Kafka**, l'archive dans **HDFS**, produit des analyses
historiques et entraîne un modèle de recommandation avec **Spark ML**, puis réalise des recommandations
en temps réel avec **Spark Structured Streaming**. Le tout tourne sur un cluster distribué simulé avec **Docker**.

![Architecture](docs/architecture.png)


## Pile technique (versions fixées)

| Composant | Image / version | Rôle |
|---|---|---|
| HDFS | `apache/hadoop:3.3.6` | Stockage distribué : 1 NameNode + 2 DataNodes, réplication 2 |
| Spark | `apache/spark:3.5.1` | Traitement : 1 Master + 2 Workers (Standalone) |
| Kafka | `apache/kafka:3.7.0` | Ingestion : broker unique en mode KRaft (sans Zookeeper) |
| Producteurs | `python:3.11-slim` + `confluent-kafka 2.5.3` | Publication des offres et des interactions |

## Arborescence

```
JobCompass/
├── docker-compose.yml        # Définition de tout le cluster
├── .env.example              # Variables d'environnement (à copier en .env)
├── infra/
│   ├── hadoop.env            # Configuration HDFS (réplication, ports, mémoire)
│   └── spark-defaults.conf   # Valeurs par défaut de spark-submit
├── ingestion/
│   ├── download_data.py      # Téléchargement des datasets Djinni (Hugging Face)
│   ├── inspect_data.py       # Inspection des colonnes
│   ├── generator.py          # Simulation des interactions candidat ↔ offre
│   ├── producer_offers.py    # Producteur Kafka : topic job-offers
│   ├── producer_interactions.py  # Producteur Kafka : topic candidate-interactions
│   ├── Dockerfile
│   └── requirements.txt
├── batch/
│   ├── test_hdfs.py          # Test Spark ↔ HDFS (réplication)
│   └── check_raw.py          # Vérification de l'historique archivé
├── streaming/
│   ├── test_kafka_stream.py  # Test de lecture Kafka (console)
│   └── archive_to_hdfs.py    # Archivage Kafka → HDFS en Parquet (voie froide)
├── dashboard/                # Tableau de bord (à venir)
└── docs/
    ├── architecture.png / .svg
    ├── donnees.md            # Documentation des données et de la simulation
    └── preuves/              # Captures de validation
```

## Prérequis

- **Docker Desktop** avec le moteur WSL 2 (Windows) ou Docker Engine + Docker Compose v2 (Linux/macOS).
- **8 Go de RAM minimum**. Sous Windows, donner au moins 5 Go à WSL (voir ci-dessous).
- **Python 3** et `pip`, uniquement pour télécharger les données.
- Environ **8 Go d'espace disque** (images Docker + données).

### Réglage de la mémoire WSL (Windows, PC 8 Go)

Dans PowerShell :

```powershell
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]`nmemory=5GB`nswap=4GB"
wsl --shutdown
```

Puis relancer Docker Desktop. La configuration du cluster est déjà allégée pour tenir dans cette mémoire.

## Lancement pas à pas

Toutes les commandes se lancent depuis la racine du dépôt (sous Windows : dans le terminal Ubuntu WSL).

### 1. Cloner le dépôt et préparer la configuration

```bash
git clone https://github.com/FatimZahra-Houssat27/JobCompass.git
cd JobCompass
cp .env.example .env
```

### 2. Télécharger les données (~380 Mo, non versionnées)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install huggingface_hub pandas pyarrow
python ingestion/download_data.py
```

Les fichiers Parquet sont placés dans `data/`. Test optionnel du générateur, sans Kafka :

```bash
python ingestion/generator.py
```

### 3. Construire l'image des producteurs

```bash
docker compose build producer-interactions
```

### 4. Démarrer le cluster

```bash
docker compose up -d
docker compose ps -a
```

Attendre que `kafka` soit **(healthy)** et que `init-topics` soit **Exited (0)** : les topics
`job-offers` et `candidate-interactions` sont alors créés (3 partitions chacun).

### 5. Constituer l'historique

```bash
# 200 000 interactions simulées (2020–2023), envoyées au plus vite
docker compose run --rm producer-interactions producer_interactions.py --mode history --events 200000

# 5 000 offres d'emploi
docker compose run --rm producer-offers producer_offers.py --limit 5000 --rate 0
```

### 6. Lancer le flux temps réel

```bash
docker compose --profile producers up -d producer-interactions
```

Le producteur envoie 20 interactions par seconde (`EVENTS_PER_SEC` dans `.env`).

### 7. Lire le flux avec Spark Structured Streaming

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/jobs/streaming/test_kafka_stream.py
```

Des micro-batchs (`Batch: 1`, `Batch: 2`…) s'affichent. Arrêter avec `Ctrl + C`.

### 8. Archiver le flux Kafka dans HDFS (voie froide)

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/jobs/streaming/archive_to_hdfs.py
```

Le job lit les deux topics depuis le début et écrit en Parquet, partitionné par mois, dans
`/jobcompass/raw/candidate_interactions/` et `/jobcompass/raw/job_offers/`. Les checkpoints sont dans
`/jobcompass/checkpoints/` : après un arrêt (`Ctrl + C`), une relance reprend exactement là où le job
s'était arrêté, sans perte ni doublon. Laisser tourner au moins 2 minutes pour archiver l'historique.

Vérifier l'historique archivé :

```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/check_raw.py
docker exec namenode hdfs dfs -ls /jobcompass/raw/candidate_interactions | head
```

## Vérifications

| Vérification | Commande ou URL | Résultat attendu |
|---|---|---|
| DataNodes HDFS | `docker exec namenode hdfs dfsadmin -report \| grep "Live datanodes"` | `Live datanodes (2)` |
| Interface HDFS | http://localhost:9870 | 2 DataNodes *In service* |
| Interface Spark | http://localhost:8080 | `Alive Workers: 2` |
| Spark ↔ HDFS | `docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/test_hdfs.py` | `Lignes relues depuis HDFS : 100000` |
| Réplication | `docker exec namenode hdfs fsck /jobcompass/test_spark -files -blocks` | `Average block replication: 2.0` |
| Topics Kafka | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe` | 2 topics, 3 partitions |
| Archive HDFS | `docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/check_raw.py` | Nombre d'événements archivés, répartition view/save/apply |
| Messages | `docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic candidate-interactions --from-beginning --max-messages 5` | 5 événements JSON |

Les captures de ces vérifications sont dans [`docs/preuves/`](docs/preuves/).

## Arrêt

```bash
docker compose --profile producers stop   # arrêter les producteurs
docker compose stop                       # arrêter le cluster (données HDFS conservées)
docker compose down -v                    # tout supprimer, y compris les volumes HDFS
```

## Dépannage

| Problème | Solution |
|---|---|
| `kafka is unhealthy` | Patienter (le healthcheck tolère 90 s de démarrage), puis relancer `docker compose up -d`. |
| Terminal ou WSL qui ne répond plus | Mémoire saturée : `wsl --shutdown` dans PowerShell, vérifier `.wslconfig`, relancer Docker Desktop. |
| `failed to connect to the docker API` | Docker Desktop n'est pas démarré, ou l'intégration WSL est désactivée (*Settings → Resources → WSL integration*). |
| `Initial job has not accepted any resources` | Un ancien job Spark occupe les workers : `docker exec spark-master pkill -f SparkSubmit`. Toujours lancer les jobs de streaming avec `docker exec -it` pour que Ctrl + C les arrête vraiment. |
| Facteur de réplication 3 au lieu de 2 | Le client Spark utilise sa propre configuration : `spark.hadoop.dfs.replication 2` dans `infra/spark-defaults.conf`, puis `hdfs dfs -setrep -R 2 /jobcompass`. |
| `port is already allocated` | Un autre conteneur utilise 8080, 9870 ou 29092 : `docker ps`, puis `docker stop <conteneur>`. |

## Données

Dataset **Djinni Recruitment Dataset** (offres et profils candidats anonymisés, en anglais), licence MIT.
Les interactions candidat ↔ offre sont **simulées** : voir [`docs/donnees.md`](docs/donnees.md).

# Livrable 2 — Analyse batch avec Spark SQL

## 1. Objectif du livrable

L'objectif de ce livrable est de réaliser une analyse batch des données historiques du projet JobCompass à l'aide de **Apache Spark** et **Spark SQL**.

Les traitements permettent de calculer plusieurs indicateurs à partir des interactions des utilisateurs avec les offres d'emploi, puis de sauvegarder les résultats dans HDFS au format Parquet.

Les indicateurs étudiés sont :

- L'évolution mensuelle de l'activité.
- La répartition des interactions par type.
- Le classement des dix offres ayant reçu le plus d'interactions.
- Les performances par poste (taux de sauvegarde et taux de candidature).

## 2. Environnement technique

Les technologies utilisées pour réaliser ce livrable sont :

- **Apache Spark 3.5.1** : traitement distribué des données.
- **Spark SQL** : analyse et agrégation des données.
- **HDFS** : stockage distribué des données et des résultats.
- **Docker** : exécution des différents services dans des conteneurs.
- **Python / PySpark** : développement des scripts de traitement.
- **Format Parquet** : stockage des indicateurs calculés.

### Architecture du cluster

Le cluster utilisé est composé de :

- Un Spark Master.
- Deux Spark Workers.
- Un NameNode HDFS.
- Deux DataNodes HDFS.

Les deux Workers sont actifs et connectés au Master.

### Captures d'écran

**Figure 1 — État du cluster Spark**

![Cluster Spark](docs/preuves/livrable2/cluster%20spark.png)

**Figure 2 — Applications Spark exécutées avec succès**

![Applications Spark terminées](docs/preuves/livrable2/cluster%20spark2.png)

## 3. Organisation des scripts batch

Les scripts développés pour ce livrable se trouvent dans le dossier `batch/` :

```text
batch/
├── analysis.py               # Indicateur 1 : activité mensuelle
├── interaction_types.py      # Indicateur 2 : répartition par type
├── top_jobs.py               # Indicateur 3 : top 10 des offres
├── job_position_analysis.py  # Indicateur 4 : performances par poste
├── monthly_activity.py       # Graphique de l'activité mensuelle
└── visualisations.py         # Graphiques des indicateurs
```

Chaque script d'indicateur réalise un traitement spécifique sur les données stockées dans HDFS et écrit son résultat dans `/jobcompass/indicators/`.

Les indicateurs 1 à 3 utilisent uniquement les données antérieures au 1er janvier 2024. L'indicateur 4 porte sur l'ensemble des interactions archivées, y compris les événements du flux temps réel.

## 4. Indicateur 1 — Évolution mensuelle de l'activité

### Objectif

Analyser l'évolution du nombre d'interactions enregistrées chaque mois afin d'identifier les périodes de forte et de faible activité.

### Traitement réalisé

Le script utilisé est :

```text
batch/analysis.py
```

Il réalise les opérations suivantes :

1. Lecture des données historiques depuis HDFS.
2. Filtrage des interactions antérieures au 1er janvier 2024.
3. Regroupement des interactions par mois.
4. Calcul du nombre total d'interactions pour chaque mois.
5. Sauvegarde du résultat au format Parquet dans HDFS.

### Exécution

```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/analysis.py
```

### Résultat obtenu

La période analysée s'étend de décembre 2019 à octobre 2023.

Le mois de novembre 2021 représente le pic d'activité avec **7 829 interactions**.

### Interprétation

Cet indicateur permet d'observer l'évolution de l'activité des utilisateurs au fil du temps. Le pic enregistré en novembre 2021 indique une période particulièrement active sur la plateforme.

**Figure 3 — Résultats de l'activité mensuelle**

![Activité mensuelle](docs/preuves/livrable2/03_monthly_activity.png)

**Figure 4 — Affichage des résultats de l'activité mensuelle**

![Détails activité mensuelle](docs/preuves/livrable2/04_monthly_activity.png)

**Figure 5 — Vérification de la sauvegarde dans HDFS**

![Activité mensuelle dans HDFS](docs/preuves/livrable2/04_monthly_activity_hdfs.png)

## 5. Indicateur 2 — Répartition des interactions par type

### Objectif

Étudier la répartition des interactions des utilisateurs selon leur type :

- `view` : consultation d'une offre.
- `save` : sauvegarde d'une offre.
- `apply` : candidature à une offre.

### Traitement réalisé

Le script utilisé est :

```text
batch/interaction_types.py
```

Il effectue les opérations suivantes :

1. Lecture des interactions historiques depuis HDFS.
2. Filtrage des données antérieures au 1er janvier 2024.
3. Regroupement des interactions par type.
4. Calcul du nombre d'interactions pour chaque type.
5. Calcul du pourcentage de chaque type par rapport au total.
6. Sauvegarde des résultats dans HDFS au format Parquet.

### Exécution

```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/interaction_types.py
```

### Résultats obtenus

Le nombre total d'interactions analysées est de **200 000**.

| Type d'interaction | Nombre | Pourcentage |
|---|---:|---:|
| view | 114 998 | 57,50 % |
| apply | 49 363 | 24,68 % |
| save | 35 639 | 17,82 % |
| **Total** | **200 000** | **100 %** |

### Interprétation

Les consultations (`view`) représentent la majorité des interactions avec 57,50 % du total.

Les candidatures (`apply`) représentent 24,68 %, tandis que les sauvegardes (`save`) représentent 17,82 %.

Cela montre que les utilisateurs consultent davantage les offres que les autres actions proposées sur la plateforme.

**Figure 6 — Répartition des interactions par type**

![Répartition des interactions](docs/preuves/livrable2/05_interaction_types.png)

**Figure 7 — Vérification de la sauvegarde des interactions dans HDFS**

![Interactions dans HDFS](docs/preuves/livrable2/06_interaction_types_hdfs.png)

## 6. Indicateur 3 — Top 10 des offres les plus populaires

### Objectif

Identifier les dix offres d'emploi qui ont reçu le plus grand nombre d'interactions.

### Traitement réalisé

Le script utilisé est :

```text
batch/top_jobs.py
```

Il réalise les opérations suivantes :

1. Lecture des interactions historiques depuis HDFS.
2. Filtrage des interactions antérieures au 1er janvier 2024.
3. Regroupement des interactions par identifiant d'offre (`job_id`).
4. Calcul du nombre total d'interactions pour chaque offre.
5. Calcul du nombre de consultations (`views`), de sauvegardes (`saves`) et de candidatures (`applications`).
6. Tri des offres par nombre total d'interactions décroissant.
7. Sélection des dix premières offres.
8. Jointure avec les offres (`reference/jobs`) pour ajouter le poste (`Position`) et l'entreprise (`Company Name`), réunis dans une colonne `label`.
9. Sauvegarde du résultat dans HDFS au format Parquet (`/jobcompass/indicators/top_jobs`).

### Exécution

```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/top_jobs.py
```

### Résultat obtenu

L'offre la plus populaire identifiée est :

| Indicateur | Valeur |
|---|---:|
| Identifiant de l'offre | `54f060f2-9205-5658-b638-dd25e5ed56d3` |
| Nombre total d'interactions | 1 706 |
| Consultations | 909 |
| Sauvegardes | 328 |
| Candidatures | 469 |

### Interprétation

Cette analyse permet d'identifier les offres qui suscitent le plus d'intérêt auprès des utilisateurs.

L'offre présentée ci-dessus arrive en première position avec 1 706 interactions. Elle a enregistré 909 consultations, 328 sauvegardes et 469 candidatures.

Cet indicateur peut aider à comprendre les offres les plus attractives sur la plateforme.

**Figure 8 — Classement des dix offres les plus populaires**

![Top 10 des offres](docs/preuves/livrable2/07_top_jobs.png)
## 7. Indicateur 4 — Analyse des performances par poste

### Objectif

Analyser les interactions des utilisateurs selon le poste proposé dans les offres d'emploi afin d'identifier les catégories de postes qui suscitent le plus d'intérêt.

### Traitement réalisé

Le script utilisé est :

```text
batch/job_position_analysis.py
```

Il réalise les opérations suivantes :

1. Lecture de l'ensemble des interactions archivées depuis HDFS (sans filtre de date).
2. Lecture des offres d'emploi depuis HDFS (`reference/jobs/jobs.parquet`).
3. Jointure interne entre les interactions et les offres à partir de `job_id` et `id` : seules les interactions portant sur une offre connue sont conservées.
4. Regroupement des résultats selon le poste (`Position`).
5. Calcul du nombre total d'interactions, de consultations, de sauvegardes et de candidatures.
6. Calcul du taux de sauvegarde (`save_rate`) et du taux de candidature (`application_rate`) par rapport au nombre de consultations, en pourcentage arrondi à deux décimales.
7. Sauvegarde des résultats dans HDFS au format Parquet (`/jobcompass/indicators/job_position_performance`).

### Exécution

```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/job_position_analysis.py
```
### Capture d'écran des résultats

**Figure 9 — Résultats de l'analyse des performances par poste**

![Analyse des performances par poste](docs/preuves/livrable2/08_job_position_analysis.png)

### Analyse des taux

Deux indicateurs supplémentaires sont calculés :

- **Taux de sauvegarde** : rapport entre le nombre de sauvegardes et le nombre de consultations.
- **Taux de candidature** : rapport entre le nombre de candidatures et le nombre de consultations.

Par exemple, pour le poste Project Manager, le taux de sauvegarde est de 35,49 % et le taux de candidature est de 52,92 %.

### Interprétation

Cette analyse permet de constater que l'intérêt des utilisateurs varie selon les postes proposés.

Le poste Project Manager présente le plus grand nombre d'interactions parmi les résultats affichés. Le poste QA Engineer arrive en deuxième position, suivi de Senior React Developer.

Les taux de sauvegarde et de candidature permettent également d'étudier l'engagement des utilisateurs au-delà du simple nombre de consultations.

Ces indicateurs peuvent aider à identifier les catégories de postes qui attirent le plus les candidats et celles qui génèrent davantage de candidatures.

## 8. Visualisation des résultats

### Objectif

Afin de faciliter l'interprétation des indicateurs calculés avec Spark SQL, des visualisations graphiques ont été réalisées à l'aide de Python et de la bibliothèque Matplotlib.

Ces graphiques permettent de représenter les résultats des traitements batch et de mieux comprendre les tendances observées dans les interactions des utilisateurs.

### Graphiques réalisés

Les visualisations développées sont les suivantes :

1. **Évolution mensuelle de l'activité** : graphique linéaire représentant le nombre d'interactions enregistrées chaque mois.
2. **Répartition des interactions par type** : graphique comparant les consultations (`view`), les sauvegardes (`save`) et les candidatures (`apply`).
3. **Top 10 des offres les plus consultées** : classement des offres selon leur nombre de consultations.
4. **Top 10 des offres les plus sauvegardées** : classement des offres selon leur nombre de sauvegardes.
5. **Top 10 des offres ayant reçu le plus de candidatures** : classement selon le nombre de candidatures.
6. **Comparaison des types d'interactions** : représentation des volumes de consultations, de sauvegardes et de candidatures sous forme de graphique.

### Technologies utilisées

- **Python** : traitement des résultats et génération des graphiques.
- **Matplotlib** : création des visualisations.
- **PySpark** : lecture des indicateurs calculés et stockés dans HDFS.
- **Parquet** : format de stockage des résultats utilisés pour les graphiques.

### Interprétation

Les graphiques permettent de compléter les tableaux de résultats en facilitant la comparaison entre les différentes catégories d'interactions et les offres d'emploi.

Ils rendent également plus visibles les tendances temporelles et les différences de popularité entre les offres.

Les fichiers graphiques sont enregistrés au format PNG et peuvent être utilisés dans la documentation du projet.
### Figures des visualisations

**Figure 10 — Évolution mensuelle de l'activité**

![Évolution mensuelle](visualizations/01_monthly_activity.png)

**Figure 11 — Répartition des interactions**

![Répartition](visualizations/02_interaction_distribution.png)

**Figure 12 — Top des offres consultées**

![Offres consultées](visualizations/03_top_viewed_jobs.png)

**Figure 13 — Top des offres sauvegardées**

![Offres sauvegardées](visualizations/04_top_saved_jobs.png)

**Figure 14 — Top des offres ayant reçu des candidatures**

![Candidatures](visualizations/05_top_applied_jobs.png)

**Figure 15 — Comparaison des interactions**

![Comparaison](visualizations/06_conversion_funnel.png)

## 9. Organisation des résultats dans HDFS

Les résultats des quatre traitements batch sont sauvegardés dans HDFS au format Parquet.

L'organisation des résultats est la suivante :

```text
/jobcompass/
└── indicators/
    ├── monthly_activity/
    ├── interaction_types/
    ├── top_jobs/
    └── job_position_performance/
```

Chaque dossier contient :

- Un fichier `_SUCCESS` indiquant que l'écriture du résultat s'est terminée avec succès.
- Un ou plusieurs fichiers `part-...snappy.parquet` contenant les données calculées.

### Vérification des résultats dans HDFS

Les commandes suivantes permettent de vérifier la présence des résultats :

```bash
docker exec namenode hdfs dfs -ls /jobcompass/indicators/monthly_activity
```

```bash
docker exec namenode hdfs dfs -ls /jobcompass/indicators/interaction_types
```

```bash
docker exec namenode hdfs dfs -ls /jobcompass/indicators/top_jobs
```

```bash
docker exec namenode hdfs dfs -ls /jobcompass/indicators/job_position_performance
```

Les quatre dossiers de résultats ont été créés avec succès dans HDFS.


## 10. Bilan du Livrable 2

Ce livrable a permis de mettre en place et d'exécuter une chaîne de traitement batch avec Apache Spark et HDFS.

Les quatre scripts PySpark ont été exécutés avec succès et les résultats ont été sauvegardés dans HDFS au format Parquet.

Les principaux résultats obtenus sont :

- Analyse de l'évolution mensuelle de l'activité.
- Identification de novembre 2021 comme le mois le plus actif, avec 7 829 interactions.
- Analyse de 200 000 interactions et calcul de leur répartition par type.
- Identification des dix offres ayant reçu le plus d'interactions.
- Analyse des performances par poste, avec les taux de sauvegarde et de candidature.
- Sauvegarde et vérification des résultats dans HDFS.

**Conclusion :** le Livrable 2 a permis de réaliser une analyse batch des données historiques de JobCompass, de produire des indicateurs utiles à la compréhension de l'activité de la plateforme et de stocker les résultats dans le système distribué HDFS.


## Livrable 3 — Recommandation d'offres (Spark MLlib)

### Objectif
Recommander à chaque candidat les **10 offres** avec lesquelles il a le plus de chances d'interagir
fortement (sauvegarde ou candidature), à partir de l'historique archivé dans HDFS (livrable 1).

### Données et signal
| Élément | Choix |
|---|---|
| Interactions | `/jobcompass/raw/candidate_interactions` : `view`, `save`, `apply` |
| Poids | colonne `weight` du générateur : view = 1, save = 2, apply = 3 |
| Période | historique seulement (`event_time < 2024`) ; les événements « live » de 2026 sont exclus |
| Note implicite | `log(1 + somme des poids)` par paire (candidat, offre) |
| Texte des offres | 5 000 offres archivées via Kafka (`position`, `primary_keyword`, `description`) |
| Vérité terrain | save/apply de la période future, jamais vus avant |

### Protocole d'évaluation
- **Découpage chronologique** 70 % train / 10 % validation / 20 % test : on prédit le futur à partir du passé.
- **Tuning sur la validation**, puis **test utilisé une seule fois** (modèles réentraînés sur train + validation).
- **Métriques** : Precision@10, Recall@10, HitRate@10.
- **Deux évaluations** :
  - **globale** (toutes les offres, 499 candidats au test) : tuning, popularité vs ALS ;
  - **catalogue** (5 000 offres avec texte, 139 candidats) : les 3 modèles sur exactement les mêmes paires.

### Les trois techniques comparées
| Technique | Principe |
|---|---|
| Popularité récente (référence) | offres les plus actives sur les 60 derniers jours |
| ALS implicite | filtrage collaboratif par factorisation matricielle (`implicitPrefs=True`) |
| Contenu TF-IDF | profil du candidat construit à partir du texte des offres consultées, similarité cosinus |

### Tuning de l'ALS (validation)
| rank | regParam | Recall@10 |
|---|---|---|
| **10** | **0,05** | **0,1171** |
| 20 | 0,05 | 0,1109 |
| 20 | 0,2 | 0,1072 |
| 40 | 0,1 | 0,0940 |

Configuration retenue : **rank = 10, regParam = 0,05**.

![Tuning et tests de l'ALS](docs/preuves/12_ml_tuning_als.png)

### Résultats sur le test
**Évaluation catalogue** (mêmes paires pour les 3 modèles)

| Modèle | Precision@10 | Recall@10 | HitRate@10 |
|---|---|---|---|
| **Popularité récente** | **0,0281** | **0,2734** | **0,2806** |
| Contenu TF-IDF | 0,0050 | 0,0468 | 0,0504 |
| ALS | 0,0029 | 0,0288 | 0,0288 |

**Évaluation globale**

| Modèle | Precision@10 | Recall@10 | HitRate@10 |
|---|---|---|---|
| **Popularité récente** | **0,0024** | **0,0240** | **0,0240** |
| ALS | 0,0012 | 0,0120 | 0,0120 |

![Résultat du modèle de contenu TF-IDF](docs/preuves/13_ml_tfidf.png)

### Interprétation
- **La popularité récente gagne** : une offre ne reçoit des interactions que pendant environ 45 jours.
  L'ALS apprend surtout sur des offres déjà expirées, alors que la popularité récente suit les offres actives.
- **Le TF-IDF bat l'ALS** sur le catalogue : il exploite le texte des offres quand les interactions sont rares.
- **Un rank plus grand n'aide pas** : le signal est trop peu abondant pour beaucoup de facteurs.

### Recommandations exportées
Le modèle ALS final (réentraîné sur tout l'historique) produit le top 10 de **19 815 candidats**,
écrit par lots dans `/jobcompass/reference/als_recommendations`.

![Export des recommandations ALS](docs/preuves/14_ml_export_als.png)

### Démarrage à froid
- **Nouveau candidat** : le texte de son CV passe dans le pipeline TF-IDF sauvegardé ;
  score = 0,8 × similarité de contenu + 0,2 × popularité récente.

![Cold start : nouveau candidat](docs/preuves/15a_ml_cold_start_candidat.png)

- **Nouvelle offre** (aucune interaction) : on cherche ses offres les plus similaires, puis les candidats
  qui ont interagi avec elles.

![Cold start : nouvelle offre](docs/preuves/15b_ml_cold_start_offre.png)

### Modèles et résultats dans HDFS
| Chemin | Contenu |
|---|---|
| `/jobcompass/models/als`, `als_user_indexer`, `als_item_indexer` | modèle ALS et indexeurs |
| `/jobcompass/models/tfidf_pipeline` | pipeline TF-IDF |
| `/jobcompass/reference/ml_eval` | découpages et vérités terrain |
| `/jobcompass/reference/ml_metrics` | métriques JSON (`als_grid`, `als`, `content`) |
| `/jobcompass/reference/als_recommendations` | top 10 ALS par candidat |
| `/jobcompass/reference/offer_terms`, `offer_similarity` | vecteurs TF-IDF et offres similaires |
| `/jobcompass/reference/cold_start` | exemples de démarrage à froid |

### Lancement
Prérequis : installer `numpy` sur le master et les 2 workers (à refaire si les conteneurs sont recréés).
```bash
docker exec -u root spark-master pip install numpy
docker exec -u root spark-worker-1 pip install numpy
docker exec -u root spark-worker-2 pip install numpy
```

Puis lancer les scripts dans cet ordre, un à la fois :
```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/prepare_eval.py     # decoupages
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_als.py        # popularite + ALS
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_content.py    # TF-IDF
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/export_als_recs.py  # top 10 par candidat
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/cold_start.py "texte du CV"
```

### Limites
- Le texte n'est disponible que pour 5 000 offres anciennes (2020) : l'évaluation catalogue est petite.
- Les interactions sont simulées : les résultats décrivent le simulateur, pas de vrais candidats.

Documentation détaillée : [docs/ml.md](docs/ml.md) — preuves : `docs/preuves/ml_*`.

## Streaming — Recommandations en temps réel (voie chaude)

Un job Spark Structured Streaming lit les nouvelles interactions dans Kafka et écrit, toutes les 10 secondes,
un **top 10 d'offres** pour chaque candidat concerné dans PostgreSQL.

| Élément | Détail |
|---|---|
| Fichier | `streaming/recommend_stream.py` |
| Chargé au démarrage | Modèle ALS + indexeurs (HDFS `/jobcompass/models`), paires déjà vues, popularité récente |
| Candidat connu | Top 10 ALS, hors offres déjà vues |
| Candidat inconnu | Top 10 de la popularité récente (démarrage à froid) |
| Écriture | Table `recommendations`, une transaction par micro-batch |
| Reprise | Checkpoint HDFS `/jobcompass/checkpoints/recommendations` + contrôle du `batch_id` (ni perte ni doublon) |

Résultats des tests :

| Test | Résultat |
|---|---|
| Délai (Kafka → base) | **11,5 s** en moyenne (10 s de déclencheur + calcul) |
| Candidat inconnu | 10 recommandations `popularity_recent` |
| Reprise après arrêt | 147 340 lignes, toutes uniques ; 44 micro-batchs numérotés de 1 à 44 sans trou |

Lancement :
```bash
docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 /opt/jobs/streaming/recommend_stream.py > /tmp/recommend.log 2>&1"
docker compose --profile producers up -d producer-interactions
```

Documentation détaillée et captures : [docs/streaming.md](docs/streaming.md).

## Restitution : PostgreSQL et tableau de bord

Les prédictions du streaming et les résultats batch sont stockés dans une base **PostgreSQL**
(conteneur `postgres`, volume persistant `pg-data`) et affichés dans un **tableau de bord Streamlit**
(conteneur `dashboard`, http://localhost:8501) qui s'actualise automatiquement.

| Élément | Fichier | Rôle |
|---|---|---|
| Schéma de la base | `infra/postgres/init.sql` | Table `recommendations` (temps réel) et vue `stream_latency` (délai) |
| Export batch | `batch/export_to_postgres.py` | Copie dans PostgreSQL les indicateurs du livrable 2, les métriques ML, les recommandations ALS et les noms des offres |
| Tableau de bord | `dashboard/` (Dockerfile, app.py) | Onglets « Temps réel », « Indicateurs batch » et « Modèles ML » |

Lancement :
```bash
docker compose up -d postgres
docker exec spark-master /opt/spark/bin/spark-submit --packages org.postgresql:postgresql:42.7.3 /opt/jobs/batch/export_to_postgres.py
docker compose up -d --build dashboard
```

Documentation détaillée et captures : [docs/restitution.md](docs/restitution.md).
