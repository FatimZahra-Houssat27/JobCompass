# JobCompass — Livrable 3 : couche Machine Learning (recommandation)

## 1. Objectif
Recommander à chaque candidat les 10 offres d'emploi avec lesquelles il a le plus de chances
d'interagir fortement (sauvegarde ou candidature), à partir des interactions archivées dans HDFS
et du texte des offres, avec Spark MLlib et Spark SQL.

## 2. Données et signal
- **Interactions** (`/jobcompass/raw/candidate_interactions`, livrable 1) : `view`, `save`, `apply`,
  avec la colonne `weight` du générateur (1 / 2 / 3).
- **Historique seulement** (`event_time < 2024`) : les événements « live » rejoués en 2026 sont exclus.
- **Note implicite** par paire (candidat, offre) : `log(1 + somme des poids)`.
- **Catalogue texte** (`/jobcompass/raw/job_offers`) : 5 000 offres archivées via Kafka
  (`position`, `primary_keyword`, `description`), publiées entre janvier et avril 2020.

## 3. Protocole d'évaluation
- **Découpage chronologique** 70 % train / 10 % validation / 20 % test (jamais aléatoire :
  on prédit le futur à partir du passé).
- **Tuning sur la validation**, puis **test utilisé une seule fois** ; les modèles testés sont
  réentraînés sur train + validation.
- **Vérité terrain** : paires save/apply de la période future, jamais vues avant, pour des candidats
  et des offres déjà connus ; échantillon de 2 000 candidats au plus (graine 42).
- **Métriques** : Precision@10, Recall@10, HitRate@10.
- **Deux évaluations** (`prepare_eval.py`, écrites dans `/jobcompass/reference/ml_eval`) :

| Évaluation | Offres | Coupures (fin train / fin validation) | Vérité validation | Vérité test |
|---|---|---|---|---|
| globale | toutes | 2022-08-14 / 2022-12-11 | 885 paires, 807 candidats | 562 paires, 499 candidats |
| catalogue | 5 000 offres avec texte | 2020-03-26 / 2020-04-09 | 49 paires, 47 candidats | 145 paires, 139 candidats |

L'évaluation **globale** sert au tuning et compare popularité et ALS sur de vrais volumes
(139 988 / 19 994 / 40 018 interactions). L'évaluation **catalogue** compare les trois modèles
sur exactement les mêmes paires, car le TF-IDF ne connaît que les offres dont on a le texte.

## 4. Modèles
| Modèle | Principe |
|---|---|
| Popularité récente (baseline) | offres les plus actives sur les 60 derniers jours de la période d'apprentissage |
| ALS implicite (`train_als.py`) | factorisation matricielle, `implicitPrefs=True`, alpha 20, 10 itérations, facteurs positifs |
| Contenu TF-IDF (`train_content.py`) | RegexTokenizer → StopWordsRemover → HashingTF (2^14) → IDF ; 30 termes par offre, termes présents dans plus de 20 % des offres retirés ; profil candidat = somme pondérée des offres avec lesquelles il a interagi ; similarité cosinus en Spark SQL |

L'IDF est ajusté uniquement sur les offres publiées avant la fin de la validation.

## 5. Résultats

**Tuning de l'ALS (validation globale)**

| rank | regParam | Precision@10 | Recall@10 | HitRate@10 |
|---|---|---|---|---|
| **10** | **0,05** | **0,0120** | **0,1171** | **0,1202** |
| 20 | 0,05 | 0,0113 | 0,1109 | 0,1128 |
| 20 | 0,2 | 0,0110 | 0,1072 | 0,1103 |
| 40 | 0,1 | 0,0102 | 0,0940 | 0,1004 |

Configuration retenue : rank = 10, regParam = 0,05.

**Test — évaluation globale**

| Modèle | Precision@10 | Recall@10 | HitRate@10 |
|---|---|---|---|
| Popularité récente | 0,0024 | 0,0240 | 0,0240 |
| ALS | 0,0012 | 0,0120 | 0,0120 |

**Test — évaluation catalogue (mêmes paires pour les 3 modèles)**

| Modèle | Precision@10 | Recall@10 | HitRate@10 |
|---|---|---|---|
| Popularité récente | 0,0281 | 0,2734 | 0,2806 |
| Contenu TF-IDF | 0,0050 | 0,0468 | 0,0504 |
| ALS | 0,0029 | 0,0288 | 0,0288 |

## 6. Interprétation
- **La popularité récente est le meilleur modèle.** Une offre ne reçoit des interactions que
  pendant environ 45 jours : l'ALS apprend surtout sur des offres déjà expirées au moment du test,
  alors que la popularité récente suit les offres actives.
- **Le TF-IDF bat l'ALS sur le catalogue** : il exploite le texte des offres, alors que l'ALS
  ne dispose que de peu d'interactions passées sur cette période.
- **Plus de facteurs n'aide pas** (rank 40 < rank 10) : le signal est trop peu abondant.
- **L'écart validation / test** de l'évaluation globale vient de la période de test, qui inclut
  la fin incomplète de 2023 (effet de bord de la simulation, déjà observé au livrable 2).
- La majorité des interactions du test concernent des offres nouvelles : c'est un problème de
  **démarrage à froid côté offres**, d'où la partie 7.

## 7. Démarrage à froid (`cold_start.py`)
- **Nouveau candidat** : le texte de son profil ou de son CV passe dans le pipeline TF-IDF
  sauvegardé ; score = 0,8 × similarité de contenu + 0,2 × popularité récente (popularité seule
  si aucun terme n'est reconnu). Exemple « Python data engineer Spark Kafka SQL » →
  Python Developer (Newxel), Big Data Engineer (EPAM), Data Engineer (Blackbird Lab)…
  Ici, la popularité vaut 0 : les offres du catalogue (2020) ne sont plus actives
  à la fin de l'historique (2023).
- **Nouvelle offre** (aucune interaction) : on retrouve ses offres les plus similaires, puis les
  candidats qui ont interagi avec elles. Exemple « Senior Sales Manager » → offres similaires
  Head of Sales, Business Development Manager… et 6 candidats ciblés.

## 8. Artefacts dans HDFS
| Chemin | Contenu |
|---|---|
| `/jobcompass/models/als`, `als_user_indexer`, `als_item_indexer` | modèle ALS final et indexeurs |
| `/jobcompass/models/tfidf_pipeline` | pipeline TF-IDF |
| `/jobcompass/reference/ml_eval` | découpages et vérités terrain |
| `/jobcompass/reference/ml_metrics` | métriques JSON (`als_grid`, `als`, `content`) |
| `/jobcompass/reference/als_recommendations` | top 10 ALS pour 19 815 candidats |
| `/jobcompass/reference/offer_terms`, `offer_similarity` | vecteurs TF-IDF et 10 offres similaires par offre |
| `/jobcompass/reference/cold_start` | exemples de démarrage à froid |

Preuves : `docs/preuves/ml_*` et captures `12_ml_tuning_als.png`, `13_ml_tfidf.png`,
`14_ml_cold_start.png`.

## 9. Lancement
Prérequis : `numpy` sur le master et les workers (à réinstaller si les conteneurs sont recréés) :
docker exec -u root spark-master pip install numpy
docker exec -u root spark-worker-1 pip install numpy
docker exec -u root spark-worker-2 pip install numpy
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/prepare_eval.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_als.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_content.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/export_als_recs.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/cold_start.py "texte du CV"

## 10. Limites et pistes
- Catalogue texte limité à 5 000 offres anciennes (2020) : petite évaluation (139 candidats).
- Interactions simulées par des règles : les résultats décrivent ce simulateur, pas de vrais candidats.
- Pistes : modèle hybride (popularité récente + ALS ou contenu), ingestion du texte de toutes les
  offres, utilisation du vrai CV des candidats, filtrage des offres expirées.
