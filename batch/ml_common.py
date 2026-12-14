"""JobCompass - couche ML : configuration et fonctions communes.

A ADAPTER : les noms de colonnes ci-dessous sont des hypotheses. Verifiez-les avec
    df = spark.read.parquet(RAW_INTERACTIONS); df.printSchema()
"""
import json
from pyspark.sql import SparkSession, Window, functions as F

HDFS = "hdfs://namenode:8020"
RAW_INTERACTIONS = f"{HDFS}/jobcompass/raw/candidate_interactions"
RAW_OFFERS = f"{HDFS}/jobcompass/raw/job_offers"
MODELS = f"{HDFS}/jobcompass/models"
REFERENCE = f"{HDFS}/jobcompass/reference"

# ---- Schema (hypotheses a verifier) ----
COL_CANDIDATE = "candidate_id"
COL_JOB = "job_id"
COL_EVENT = "event_type"      # valeurs : view / save / apply
COL_TS = "event_time"         # timestamp ; si epoch en ms : adapter load_interactions
OFFER_TEXT_COLS = ["position", "primary_keyword", "description"]  # celles qui existent sont utilisees

WEIGHTS = {"view": 1.0, "save": 3.0, "apply": 5.0}   # force du signal implicite
STRONG = ["save", "apply"]                           # evenements = "verite terrain"
K = 10


def get_spark(name):
    return SparkSession.builder.appName(name).getOrCreate()


def load_interactions(spark):
    df = spark.read.parquet(RAW_INTERACTIONS)
    missing = [c for c in (COL_CANDIDATE, COL_JOB, COL_EVENT, COL_TS) if c not in df.columns]
    if missing:
        raise SystemExit(f"Colonnes introuvables : {missing}. Colonnes reelles : {df.columns}")
    wmap = F.create_map(*[x for k, v in WEIGHTS.items() for x in (F.lit(k), F.lit(v))])
    return (df.select(F.col(COL_CANDIDATE).cast("string").alias("candidate_id"),
                      F.col(COL_JOB).cast("string").alias("job_id"),
                      F.col(COL_EVENT).alias("event_type"),
                      F.col(COL_TS).cast("timestamp").alias("ts"))
              .withColumn("weight", wmap[F.col("event_type")])
              .dropna())


def temporal_split(inter, frac=0.8):
    """Decoupage temporel (pas aleatoire) : on predit le futur a partir du passe."""
    cutoff = inter.selectExpr(f"percentile_approx(cast(ts as long), {frac})").first()[0]
    return (inter.filter(F.col("ts").cast("long") <= cutoff),
            inter.filter(F.col("ts").cast("long") > cutoff))


def to_ratings(df):
    """Feedback implicite : rating = log(1 + somme des poids) par paire (candidat, offre)."""
    return (df.groupBy("candidate_id", "job_id")
              .agg(F.log1p(F.sum("weight")).alias("rating")))


def build_truth(train, test, max_users=2000):
    """Paires save/apply du test, jamais vues en train, pour des candidats/offres connus."""
    t = (test.filter(F.col("event_type").isin(STRONG)).select("candidate_id", "job_id").distinct()
             .join(train.select("candidate_id").distinct(), "candidate_id")
             .join(train.select("job_id").distinct(), "job_id")
             .join(train.select("candidate_id", "job_id").distinct(),
                   ["candidate_id", "job_id"], "left_anti"))
    users = t.select("candidate_id").distinct().orderBy(F.rand(42)).limit(max_users)
    return t.join(users, "candidate_id")


def top_k_unseen(scores, seen, k=K):
    """scores(candidate_id, job_id, score) -> top-k par candidat, hors offres deja vues."""
    w = Window.partitionBy("candidate_id").orderBy(F.desc("score"))
    return (scores.join(seen, ["candidate_id", "job_id"], "left_anti")
                  .withColumn("rank", F.row_number().over(w))
                  .filter(F.col("rank") <= k))


def popularity_scores(train, users, n=200):
    pop = train.groupBy("job_id").agg(F.sum("weight").alias("score")).orderBy(F.desc("score")).limit(n)
    return users.crossJoin(pop)


def evaluate(recs, truth, k=K):
    """Precision@k, Recall@k, HitRate@k moyens sur les candidats de la verite terrain."""
    if truth.limit(1).count() == 0:
        return {"note": "echantillon d'evaluation vide (couverture des offres trop faible)"}
    n_truth = truth.groupBy("candidate_id").agg(F.count("*").alias("n_truth"))
    hits = (recs.filter(F.col("rank") <= k).join(truth, ["candidate_id", "job_id"])
                .groupBy("candidate_id").agg(F.count("*").alias("hits")))
    m = n_truth.join(hits, "candidate_id", "left").fillna(0, ["hits"])
    r = m.agg(F.avg(F.col("hits") / k).alias("p"),
              F.avg(F.col("hits") / F.col("n_truth")).alias("r"),
              F.avg((F.col("hits") > 0).cast("double")).alias("h")).first()
    return {f"precision@{k}": round(r.p, 4), f"recall@{k}": round(r.r, 4), f"hit_rate@{k}": round(r.h, 4)}


def save_metrics(spark, name, metrics):
    (spark.createDataFrame([(json.dumps(metrics, indent=2),)], ["json"])
          .coalesce(1).write.mode("overwrite").text(f"{REFERENCE}/ml_metrics/{name}"))
