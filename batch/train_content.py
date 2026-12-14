"""Recommandation par contenu : TF-IDF (Spark ML) + similarite cosinus en SQL.

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_content.py
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.sql import Window, functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, IntegerType, DoubleType
from ml_common import *

TOP_TERMS_OFFER, TOP_TERMS_PROFILE, MAX_DF_RATIO = 30, 50, 0.2

spark = get_spark("jobcompass-content")
spark.sparkContext.setLogLevel("WARN")

# ---- 1. TF-IDF des offres ----
offers = spark.read.parquet(RAW_OFFERS)
cols = [c for c in OFFER_TEXT_COLS if c in offers.columns]
if COL_JOB not in offers.columns or not cols:
    raise SystemExit(f"Colonnes offres introuvables. Colonnes reelles : {offers.columns}")
offers = (offers.select(F.col(COL_JOB).cast("string").alias("job_id"),
                        F.concat_ws(" ", *[F.col(c).cast("string") for c in cols]).alias("text"))
                .dropDuplicates(["job_id"]).cache())
n_offers = offers.count()
print(f"{n_offers} offres, texte construit depuis : {cols}")

pipe = Pipeline(stages=[
    RegexTokenizer(inputCol="text", outputCol="tokens", pattern="[^a-z0-9+#]+", minTokenLength=2),
    StopWordsRemover(inputCol="tokens", outputCol="clean"),
    HashingTF(inputCol="clean", outputCol="tf", numFeatures=1 << 14),
    IDF(inputCol="tf", outputCol="tfidf", minDocFreq=2)])
tfidf_model = pipe.fit(offers)
tfidf_model.write().overwrite().save(f"{MODELS}/tfidf_pipeline")   # reutilisable en streaming (cold start)
vec = tfidf_model.transform(offers).select("job_id", "tfidf")


# ---- 2. Representation creuse (job_id, idx, w), L2-normalisee, sans termes trop frequents ----
@F.udf(ArrayType(StructType([StructField("idx", IntegerType()), StructField("val", DoubleType())])))
def to_pairs(v):
    return [(int(i), float(x)) for i, x in zip(v.indices, v.values)]


def keep_top_and_normalize(df, key, val, n):
    w = Window.partitionBy(key).orderBy(F.desc(val))
    d = df.withColumn("_r", F.row_number().over(w)).filter(F.col("_r") <= n)
    norm = d.groupBy(key).agg(F.sqrt(F.sum(F.col(val) ** 2)).alias("_n"))
    return (d.join(norm, key).withColumn(val, F.col(val) / F.col("_n")).drop("_r", "_n"))


terms = (vec.select("job_id", F.explode(to_pairs("tfidf")).alias("p"))
            .select("job_id", F.col("p.idx").alias("idx"), F.col("p.val").alias("w")))
df_count = terms.groupBy("idx").agg(F.count("*").alias("df"))
terms = terms.join(df_count.filter(F.col("df") <= MAX_DF_RATIO * n_offers).select("idx"), "idx")
offer_terms = keep_top_and_normalize(terms, "job_id", "w", TOP_TERMS_OFFER).cache()
offer_terms.write.mode("overwrite").parquet(f"{REFERENCE}/offer_terms")


# ---- 3. Profil candidat = somme ponderee des vecteurs des offres consultees ----
def profiles(ratings):
    p = (ratings.join(offer_terms, "job_id")
                .groupBy("candidate_id", "idx").agg(F.sum(F.col("rating") * F.col("w")).alias("pw")))
    return keep_top_and_normalize(p, "candidate_id", "pw", TOP_TERMS_PROFILE)


def cosine_scores(prof):
    return (prof.join(offer_terms, "idx").groupBy("candidate_id", "job_id")
                .agg(F.sum(F.col("pw") * F.col("w")).alias("score")))


# ---- 4. Evaluation (meme split et memes metriques que l'ALS) ----
inter = load_interactions(spark).join(offers.select("job_id"), "job_id", "left_semi")
train, test = temporal_split(inter)
truth = build_truth(train, test).cache()
users = truth.select("candidate_id").distinct()
seen = train.select("candidate_id", "job_id").distinct()

train_r = to_ratings(train).join(users, "candidate_id")
recs = top_k_unseen(cosine_scores(profiles(train_r)), seen)
metrics = {"content_tfidf": evaluate(recs, truth)}
print("Contenu TF-IDF :", metrics["content_tfidf"])
save_metrics(spark, "content", metrics)

# ---- 5. Offres similaires (utile pour le dashboard et le cold start) ----
a = offer_terms.select(F.col("job_id").alias("a"), "idx", F.col("w").alias("wa"))
b = offer_terms.select(F.col("job_id").alias("b"), "idx", F.col("w").alias("wb"))
sim = (a.join(b, "idx").filter("a <> b").groupBy("a", "b").agg(F.sum(F.col("wa") * F.col("wb")).alias("sim")))
ws = Window.partitionBy("a").orderBy(F.desc("sim"))
(sim.withColumn("rank", F.row_number().over(ws)).filter(F.col("rank") <= K)
    .write.mode("overwrite").parquet(f"{REFERENCE}/offer_similarity"))
print("Similarites d'offres ecrites.")
spark.stop()