"""Export des recommandations ALS (top-10) a partir du modele sauvegarde, par lots.

Lancement :
  docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit /opt/jobs/batch/export_als_recs.py > /tmp/export.log 2>&1"
"""
from pyspark.ml.feature import StringIndexerModel
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F
from ml_common import *

N_BATCH = 10

spark = get_spark("jobcompass-als-export")
spark.sparkContext.setLogLevel("WARN")

model = ALSModel.load(f"{MODELS}/als")
ui = StringIndexerModel.load(f"{MODELS}/als_user_indexer")
ii = StringIndexerModel.load(f"{MODELS}/als_item_indexer")
um = spark.createDataFrame(list(enumerate(ui.labelsArray[0])), ["u", "candidate_id"])
im = spark.createDataFrame(list(enumerate(ii.labelsArray[0])), ["i", "job_id"])
seen = load_interactions(spark).select("candidate_id", "job_id").distinct().cache()
out = f"{REFERENCE}/als_recommendations"

for b in range(N_BATCH):
    users_b = um.filter(F.col("u") % N_BATCH == b).select("u")
    raw = (model.recommendForUserSubset(users_b, 50)
                .select("u", F.explode("recommendations").alias("r"))
                .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"))
                .join(um, "u").join(im, "i")
                .select("candidate_id", "job_id", "score"))
    recs = top_k_unseen(raw, seen).withColumn("model", F.lit("als_v1"))
    recs.write.mode("overwrite" if b == 0 else "append").parquet(out)
    print(f"Lot {b + 1}/{N_BATCH} ecrit", flush=True)

print("Recommandations ALS ecrites :", spark.read.parquet(out).select("candidate_id").distinct().count(), "candidats")
spark.stop()