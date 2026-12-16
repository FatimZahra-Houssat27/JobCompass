"""JobCompass - couche ML : configuration et fonctions communes.

Schema verifie avec printSchema() :
  interactions : candidate_id, job_id, event_type (view/save/apply), weight (1/2/3),
                 event_time (timestamp) + colonnes techniques Kafka
  offres       : job_id, position, company, primary_keyword, exp_years, english_level,
                 published (timestamp), description + colonnes techniques Kafka

Deux evaluations (meme decoupage chronologique 70/10/20) :
  global  : toutes les offres -> tuning ALS, popularite vs ALS sur de vrais volumes
  catalog : 5 000 offres archivees avec texte (janv.-avr. 2020) -> popularite / ALS / TF-IDF
            compares sur exactement les memes paires

Ordre : prepare_eval.py -> train_als.py -> train_content.py -> export_als_recs.py -> cold_start.py
"""
import json
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, IntegerType, DoubleType

HDFS = "hdfs://namenode:8020"
RAW_INTERACTIONS = f"{HDFS}/jobcompass/raw/candidate_interactions"
RAW_OFFERS = f"{HDFS}/jobcompass/raw/job_offers"
MODELS = f"{HDFS}/jobcompass/models"
REFERENCE = f"{HDFS}/jobcompass/reference"
EVAL = f"{REFERENCE}/ml_eval"

OFFER_TEXT_COLS = ["position", "primary_keyword", "description"]
HISTORY_END = "2024-01-01"   # evenements posterieurs = flux "live" rejoue en 2026 : exclus
SPLIT = (0.7, 0.8)           # chronologique : train 70 % | validation 10 % | test 20 %
SCOPES = ("global", "catalog")
STRONG = ["save", "apply"]   # evenements retenus comme verite terrain
POP_DAYS = 60                # fenetre de la popularite recente
K = 10


def get_spark(name):
    return SparkSession.builder.appName(name).getOrCreate()


def load_interactions(spark):
    """Historique simule ; poids = colonne weight du generateur (view 1, save 2, apply 3)."""
    return (spark.read.parquet(RAW_INTERACTIONS)
                 .filter(F.col("event_time") < F.lit(HISTORY_END).cast("timestamp"))
                 .select("candidate_id", "job_id", "event_type",
                         F.col("event_time").alias("ts"),
                         F.col("weight").cast("double").alias("weight"))
                 .dropna())


def load_offers(spark):
    """Catalogue des offres archivees via Kafka (les seules dont on a le texte)."""
    return (spark.read.parquet(RAW_OFFERS)
                 .select("job_id", "position", "company", "published",
                         F.concat_ws(" ", *[F.col(c) for c in OFFER_TEXT_COLS]).alias("text"))
                 .dropDuplicates(["job_id"]))


def to_ratings(df):
    """rating = log(1 + somme des poids) par paire (candidat, offre)."""
    return (df.groupBy("candidate_id", "job_id")
              .agg(F.log1p(F.sum("weight")).alias("rating")))


def build_truth(past, future, catalog=None, max_users=2000):
    """Paires save/apply du futur, jamais vues dans le passe, candidats et offres connus."""
    t = (future.filter(F.col("event_type").isin(STRONG)).select("candidate_id", "job_id").distinct()
               .join(past.select("candidate_id").distinct(), "candidate_id", "left_semi")
               .join(past.select("job_id").distinct(), "job_id", "left_semi")
               .join(past.select("candidate_id", "job_id").distinct(),
                     ["candidate_id", "job_id"], "left_anti"))
    if catalog is not None:
        t = t.join(catalog, "job_id", "left_semi")
    users = t.select("candidate_id").distinct().orderBy(F.rand(42)).limit(max_users)
    return t.join(users, "candidate_id")


def prepare_eval(spark):
    """Calcule UNE fois les decoupages et verites terrain des 2 evaluations, ecrits dans HDFS."""
    inter = load_interactions(spark).cache()
    catalog = load_offers(spark).select("job_id").cache()
    t = F.col("ts").cast("long")
    out = {}
    for scope in SCOPES:
        cat = catalog if scope == "catalog" else None
        base = inter if cat is None else inter.join(cat, "job_id", "left_semi")
        c1, c2 = base.selectExpr(
            f"percentile_approx(cast(ts as long), array({SPLIT[0]}, {SPLIT[1]}))").first()[0]
        train, fit = inter.filter(t <= c1), inter.filter(t <= c2)
        val, test = inter.filter((t > c1) & (t <= c2)), inter.filter(t > c2)
        build_truth(train, val, cat).write.mode("overwrite").parquet(f"{EVAL}/{scope}/truth_val")
        build_truth(fit, test, cat).write.mode("overwrite").parquet(f"{EVAL}/{scope}/truth_test")
        (spark.createDataFrame([(int(c1), int(c2))], ["c1", "c2"])
              .write.mode("overwrite").parquet(f"{EVAL}/{scope}/cutoffs"))
        out[scope] = (c1, c2, train.count(), val.count(), test.count())
    return out


def load_eval(spark, scope="global"):
    inter = load_interactions(spark).cache()
    c1, c2 = spark.read.parquet(f"{EVAL}/{scope}/cutoffs").first()
    t = F.col("ts").cast("long")
    return {"inter": inter, "train": inter.filter(t <= c1), "fit": inter.filter(t <= c2),
            "truth_val": spark.read.parquet(f"{EVAL}/{scope}/truth_val").cache(),
            "truth_test": spark.read.parquet(f"{EVAL}/{scope}/truth_test").cache(),
            "c1": c1, "c2": c2}


def top_k_unseen(scores, seen, k=K, catalog=None):
    """scores(candidate_id, job_id, score) -> top-k par candidat, hors offres deja vues."""
    if catalog is not None:
        scores = scores.join(catalog, "job_id", "left_semi")
    w = Window.partitionBy("candidate_id").orderBy(F.desc("score"))
    return (scores.join(seen, ["candidate_id", "job_id"], "left_anti")
                  .withColumn("rank", F.row_number().over(w))
                  .filter(F.col("rank") <= k))


def popularity_scores(past, users, catalog=None, days=POP_DAYS, n=200):
    """Popularite RECENTE : offres les plus actives sur les derniers jours du passe."""
    end = past.agg(F.max(F.col("ts").cast("long"))).first()[0]
    recent = past.filter(F.col("ts").cast("long") > end - days * 86400)
    if catalog is not None:
        recent = recent.join(catalog, "job_id", "left_semi")
    pop = (recent.groupBy("job_id").agg(F.sum("weight").alias("score"))
                 .orderBy(F.desc("score")).limit(n))
    return users.crossJoin(pop)


def evaluate(recs, truth, k=K):
    """Precision@k, Recall@k, HitRate@k moyens sur les candidats de la verite terrain."""
    if truth.limit(1).count() == 0:
        return {"note": "verite terrain vide"}
    n_truth = truth.groupBy("candidate_id").agg(F.count("*").alias("n_truth"))
    hits = (recs.filter(F.col("rank") <= k).join(truth, ["candidate_id", "job_id"])
                .groupBy("candidate_id").agg(F.count("*").alias("hits")))
    m = n_truth.join(hits, "candidate_id", "left").fillna(0, ["hits"])
    r = m.agg(F.avg(F.col("hits") / k).alias("p"),
              F.avg(F.col("hits") / F.col("n_truth")).alias("r"),
              F.avg((F.col("hits") > 0).cast("double")).alias("h")).first()
    return {f"precision@{k}": round(r.p, 4), f"recall@{k}": round(r.r, 4), f"hit_rate@{k}": round(r.h, 4)}


def save_metrics(spark, name, metrics):
    print(json.dumps(metrics, indent=2), flush=True)
    (spark.createDataFrame([(json.dumps(metrics, indent=2),)], ["json"])
          .coalesce(1).write.mode("overwrite").text(f"{REFERENCE}/ml_metrics/{name}"))


# ---- Outils TF-IDF (contenu et cold start) ----
@F.udf(ArrayType(StructType([StructField("idx", IntegerType()), StructField("val", DoubleType())])))
def to_pairs(v):
    return [(int(i), float(x)) for i, x in zip(v.indices, v.values)]


def keep_top_and_normalize(df, key, val, n):
    w = Window.partitionBy(key).orderBy(F.desc(val))
    d = df.withColumn("_r", F.row_number().over(w)).filter(F.col("_r") <= n)
    norm = d.groupBy(key).agg(F.sqrt(F.sum(F.col(val) ** 2)).alias("_n")).filter(F.col("_n") > 0)
    return d.join(norm, key).withColumn(val, F.col(val) / F.col("_n")).drop("_r", "_n")
