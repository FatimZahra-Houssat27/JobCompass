"""Recommandation par contenu : TF-IDF + similarite cosinus (Spark SQL).

Prerequis : prepare_eval.py
Lancement :
  docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit /opt/jobs/batch/train_content.py > /tmp/train_content.log 2>&1"
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.sql import Window, functions as F
from ml_common import *

TOP_TERMS_OFFER, TOP_TERMS_PROFILE, MAX_DF_RATIO = 30, 50, 0.2

spark = get_spark("jobcompass-content")
spark.sparkContext.setLogLevel("WARN")
ev = load_eval(spark, "catalog")
offers = load_offers(spark).select("job_id", "published", "text").cache()
past_offers = offers.filter(F.col("published").cast("long") <= ev["c2"])
n_past = past_offers.count()
print(f"{offers.count()} offres au catalogue, dont {n_past} publiees pendant l'apprentissage", flush=True)

# ---- 1. TF-IDF ajuste sur les offres passees uniquement, applique a tout le catalogue ----
pipe = Pipeline(stages=[
    RegexTokenizer(inputCol="text", outputCol="tokens", pattern="[^a-z0-9+#]+", minTokenLength=2),
    StopWordsRemover(inputCol="tokens", outputCol="clean"),
    HashingTF(inputCol="clean", outputCol="tf", numFeatures=1 << 14),
    IDF(inputCol="tf", outputCol="tfidf", minDocFreq=2)])
tfidf_model = pipe.fit(past_offers)
tfidf_model.write().overwrite().save(f"{MODELS}/tfidf_pipeline")
vec = tfidf_model.transform(offers).select("job_id", "tfidf")

# ---- 2. Representation creuse, sans termes trop frequents (frequence calculee sur le passe) ----
terms = (vec.select("job_id", F.explode(to_pairs("tfidf")).alias("p"))
            .select("job_id", F.col("p.idx").alias("idx"), F.col("p.val").alias("w"))
            .filter(F.col("w") > 0))
df_count = (terms.join(past_offers.select("job_id"), "job_id", "left_semi")
                 .groupBy("idx").agg(F.count("*").alias("df")))
terms = terms.join(df_count.filter(F.col("df") <= MAX_DF_RATIO * n_past).select("idx"), "idx")
offer_terms = keep_top_and_normalize(terms, "job_id", "w", TOP_TERMS_OFFER).cache()
offer_terms.write.mode("overwrite").parquet(f"{REFERENCE}/offer_terms")


# ---- 3. Profil candidat = somme ponderee des vecteurs des offres avec lesquelles il a interagi ----
def profiles(ratings):
    p = (ratings.join(offer_terms, "job_id")
                .groupBy("candidate_id", "idx").agg(F.sum(F.col("rating") * F.col("w")).alias("pw")))
    return keep_top_and_normalize(p, "candidate_id", "pw", TOP_TERMS_PROFILE)


def cosine_scores(prof):
    return (prof.join(offer_terms, "idx").groupBy("candidate_id", "job_id")
                .agg(F.sum(F.col("pw") * F.col("w")).alias("score")))


# ---- 4. Evaluation sur le test (memes candidats et memes paires que l'ALS) ----
fit, truth = ev["fit"], ev["truth_test"]
users = truth.select("candidate_id").distinct()
seen = fit.select("candidate_id", "job_id").distinct()
fit_r = to_ratings(fit).join(users, "candidate_id", "left_semi")
recs = top_k_unseen(cosine_scores(profiles(fit_r)), seen)
metrics = {"content_tfidf": evaluate(recs, truth)}
print("[test] Contenu TF-IDF :", metrics["content_tfidf"], flush=True)
save_metrics(spark, "content", metrics)

# ---- 5. Offres similaires (utile pour le cold start des nouvelles offres) ----
a = offer_terms.select(F.col("job_id").alias("a"), "idx", F.col("w").alias("wa"))
b = offer_terms.select(F.col("job_id").alias("b"), "idx", F.col("w").alias("wb"))
sim = (a.join(b, "idx").filter("a <> b").groupBy("a", "b").agg(F.sum(F.col("wa") * F.col("wb")).alias("sim")))
ws = Window.partitionBy("a").orderBy(F.desc("sim"))
(sim.withColumn("rank", F.row_number().over(ws)).filter(F.col("rank") <= K)
    .write.mode("overwrite").parquet(f"{REFERENCE}/offer_similarity"))
print("Similarites d'offres ecrites.", flush=True)
spark.stop()
