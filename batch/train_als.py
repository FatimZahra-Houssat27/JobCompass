"""Popularite recente + ALS implicite.
 1. Tuning de l'ALS sur la validation de l'evaluation globale.
 2. Test final (une seule fois) sur les 2 evaluations : globale et catalogue.
 3. Modele de production reentraine sur tout l'historique.

Prerequis : prepare_eval.py
Lancement :
  docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit /opt/jobs/batch/train_als.py > /tmp/train_als.log 2>&1"
"""
from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from ml_common import *

GRID = [(10, 0.05), (20, 0.05), (20, 0.2), (40, 0.1)]   # (rank, regParam)

spark = get_spark("jobcompass-als")
spark.sparkContext.setLogLevel("WARN")
catalog = load_offers(spark).select("job_id").cache()


def index(ratings):
    ui = StringIndexer(inputCol="candidate_id", outputCol="u", handleInvalid="skip").fit(ratings)
    ii = StringIndexer(inputCol="job_id", outputCol="i", handleInvalid="skip").fit(ratings)
    idx = ii.transform(ui.transform(ratings)).select(F.col("u").cast("int"), F.col("i").cast("int"), "rating")
    maps = (spark.createDataFrame(list(enumerate(ui.labelsArray[0])), ["u", "candidate_id"]),
            spark.createDataFrame(list(enumerate(ii.labelsArray[0])), ["i", "job_id"]))
    return ui, ii, idx.cache(), maps


def fit_als(idx, rank, reg, alpha=20.0, iters=10):
    return ALS(userCol="u", itemCol="i", ratingCol="rating", implicitPrefs=True,
               rank=rank, regParam=reg, alpha=alpha, maxIter=iters,
               nonnegative=True, coldStartStrategy="drop", seed=42).fit(idx)


def als_scores(model, users_df, um, im, n=500):
    u_idx = users_df.join(um, "candidate_id").select("u")
    r = model.recommendForUserSubset(u_idx, n)
    return (r.select("u", F.explode("recommendations").alias("r"))
             .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"))
             .join(um, "u").join(im, "i").select("candidate_id", "job_id", "score"))


def eval_als(model, past, truth, um, im, cat=None):
    seen = past.select("candidate_id", "job_id").distinct()
    users = truth.select("candidate_id").distinct()
    return evaluate(top_k_unseen(als_scores(model, users, um, im), seen, catalog=cat), truth)


# ---- 1. Tuning : entrainement sur train, choix sur la validation (evaluation globale) ----
ev = load_eval(spark, "global")
_, _, idx, (um, im) = index(to_ratings(ev["train"]))
grid_res = []
for rank, reg in GRID:
    res = eval_als(fit_als(idx, rank, reg), ev["train"], ev["truth_val"], um, im)
    print(f"[validation] ALS rank={rank} reg={reg} :", res, flush=True)
    grid_res.append({"rank": rank, "regParam": reg, **res})
idx.unpersist()
best = max(grid_res, key=lambda r: r.get(f"recall@{K}", 0))
save_metrics(spark, "als_grid", {"validation": grid_res, "retenu": best})

# ---- 2. Test final : modeles entraines sur train + validation ----
metrics = {}
for scope in SCOPES:
    e = ev if scope == "global" else load_eval(spark, scope)
    cat = catalog if scope == "catalog" else None
    fit, truth = e["fit"], e["truth_test"]
    users = truth.select("candidate_id").distinct()
    seen = fit.select("candidate_id", "job_id").distinct()
    pop = evaluate(top_k_unseen(popularity_scores(fit, users, cat), seen, catalog=cat), truth)
    _, _, idx, (um, im) = index(to_ratings(fit))
    als = eval_als(fit_als(idx, best["rank"], best["regParam"]), fit, truth, um, im, cat)
    idx.unpersist()
    metrics[scope] = {"popularity_recent": pop,
                      "als": {"params": {"rank": best["rank"], "regParam": best["regParam"]}, **als}}
    print(f"[test {scope}]", metrics[scope], flush=True)
save_metrics(spark, "als", metrics)

# ---- 3. Modele de production : reentraine sur tout l'historique ----
ui, ii, idx, _ = index(to_ratings(ev["inter"]))
model = fit_als(idx, best["rank"], best["regParam"])
model.write().overwrite().save(f"{MODELS}/als")
ui.write().overwrite().save(f"{MODELS}/als_user_indexer")
ii.write().overwrite().save(f"{MODELS}/als_item_indexer")
print("Modele ALS sauvegarde. Recommandations : lancer export_als_recs.py", flush=True)
spark.stop()
