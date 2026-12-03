"""Baseline popularite + ALS (feedback implicite) : entrainement, evaluation, export.

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/train_als.py
"""
from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from ml_common import *

spark = get_spark("jobcompass-als")
spark.sparkContext.setLogLevel("WARN")

inter = load_interactions(spark).cache()
print("Interactions :", inter.count())
inter.groupBy("event_type").count().show()

train, test = temporal_split(inter)
truth = build_truth(train, test).cache()
users = truth.select("candidate_id").distinct()
seen = train.select("candidate_id", "job_id").distinct()
print("Paires de verite terrain :", truth.count())

# ---- 1. Baseline : popularite globale ----
metrics = {"popularity": evaluate(top_k_unseen(popularity_scores(train, users), seen), truth)}
print("Popularite :", metrics["popularity"])


# ---- 2. ALS ----
def index(ratings):
    ui = StringIndexer(inputCol="candidate_id", outputCol="u", handleInvalid="skip").fit(ratings)
    ii = StringIndexer(inputCol="job_id", outputCol="i", handleInvalid="skip").fit(ratings)
    idx = ii.transform(ui.transform(ratings)).select(F.col("u").cast("int"), F.col("i").cast("int"), "rating")
    maps = (spark.createDataFrame(list(enumerate(ui.labelsArray[0])), ["u", "candidate_id"]),
            spark.createDataFrame(list(enumerate(ii.labelsArray[0])), ["i", "job_id"]))
    return ui, ii, idx, maps


def fit_als(idx, rank, reg, alpha=20.0, iters=10):
    return ALS(userCol="u", itemCol="i", ratingCol="rating", implicitPrefs=True,
               rank=rank, regParam=reg, alpha=alpha, maxIter=iters,
               nonnegative=True, coldStartStrategy="drop", seed=42).fit(idx)


def als_scores(model, users_df, um, im, n=100):
    u_idx = users_df.join(um, "candidate_id").select("u")
    r = model.recommendForUserSubset(u_idx, n)
    return (r.select("u", F.explode("recommendations").alias("r"))
             .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"))
             .join(um, "u").join(im, "i").select("candidate_id", "job_id", "score"))


ui, ii, train_idx, (um, im) = index(to_ratings(train))
train_idx = train_idx.cache()

# Grille reduite (RAM limitee). Grille complete testee : (10,0.05), (20,0.05), (20,0.2), (40,0.1) ; meilleur = (40,0.1)
grid = [(40, 0.1)]
results = []
for rank, reg in grid:
    m = fit_als(train_idx, rank, reg)
    res = evaluate(top_k_unseen(als_scores(m, users, um, im), seen), truth)
    print(f"ALS rank={rank} reg={reg} :", res)
    results.append(((rank, reg), res))
best_params, best_res = max(results, key=lambda x: x[1][f"recall@{K}"])
metrics["als"] = {"params": {"rank": best_params[0], "regParam": best_params[1]}, **best_res}
print("Meilleur ALS :", metrics["als"])
save_metrics(spark, "als", metrics)

# ---- 3. Reentrainement sur tout l'historique + export des recommandations batch ----
all_ratings = to_ratings(inter)
ui, ii, all_idx, (um, im) = index(all_ratings)
final = fit_als(all_idx.cache(), *best_params)
final.write().overwrite().save(f"{MODELS}/als")
ui.write().overwrite().save(f"{MODELS}/als_user_indexer")
ii.write().overwrite().save(f"{MODELS}/als_item_indexer")

raw = (final.recommendForAllUsers(30)
            .select("u", F.explode("recommendations").alias("r"))
            .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"))
            .join(um, "u").join(im, "i").select("candidate_id", "job_id", "score"))
recs = top_k_unseen(raw, inter.select("candidate_id", "job_id").distinct()) \
    .withColumn("model", F.lit("als_v1"))
recs.write.mode("overwrite").parquet(f"{REFERENCE}/als_recommendations")
print("Recommandations ALS ecrites :", recs.select("candidate_id").distinct().count(), "candidats")
spark.stop()

