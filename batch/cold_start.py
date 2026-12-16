"""Demarrage a froid.
 1. Nouveau candidat (aucune interaction) : texte du profil/CV -> TF-IDF -> offres proches,
    combine avec la popularite recente (popularite seule si aucun terme n'est reconnu).
 2. Nouvelle offre (aucune interaction) : offres similaires -> candidats a cibler.

Prerequis : train_content.py
Lancement (texte du CV optionnel) :
  docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/cold_start.py "Python data engineer Spark Kafka SQL"
"""
import sys
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from ml_common import *

CV = " ".join(sys.argv[1:]) or "Python data engineer Spark Kafka Hadoop SQL ETL"
ALPHA = 0.8   # poids du contenu ; 1 - ALPHA pour la popularite recente

spark = get_spark("jobcompass-cold-start")
spark.sparkContext.setLogLevel("WARN")
offers = load_offers(spark).cache()
catalog = offers.select("job_id")
inter = load_interactions(spark).cache()
offer_terms = spark.read.parquet(f"{REFERENCE}/offer_terms").cache()
tfidf = PipelineModel.load(f"{MODELS}/tfidf_pipeline")

# ---- 1. Nouveau candidat ----
print("\n=== Nouveau candidat ===\nProfil :", CV, flush=True)
cand = spark.createDataFrame([("nouveau", CV)], ["candidate_id", "text"])
prof = (tfidf.transform(cand)
             .select("candidate_id", F.explode(to_pairs("tfidf")).alias("p"))
             .select("candidate_id", F.col("p.idx").alias("idx"), F.col("p.val").alias("pw"))
             .join(offer_terms.select("idx").distinct(), "idx"))
prof = keep_top_and_normalize(prof, "candidate_id", "pw", 50)
content = (prof.join(offer_terms, "idx").groupBy("job_id")
               .agg(F.sum(F.col("pw") * F.col("w")).alias("content")))

end = inter.agg(F.max(F.col("ts").cast("long"))).first()[0]
pop = (inter.filter(F.col("ts").cast("long") > end - POP_DAYS * 86400)
            .join(catalog, "job_id", "left_semi")
            .groupBy("job_id").agg(F.sum("weight").alias("pop")))
max_pop = pop.agg(F.max("pop")).first()[0] or 1.0
pop = pop.withColumn("pop", F.col("pop") / F.lit(max_pop))

recs = (content.join(pop, "job_id", "full_outer").fillna(0.0, ["content", "pop"])
               .withColumn("score", ALPHA * F.col("content") + (1 - ALPHA) * F.col("pop"))
               .orderBy(F.desc("score")).limit(K)
               .join(offers.select("job_id", "position", "company"), "job_id")
               .orderBy(F.desc("score")))
recs.select("position", "company", F.round("content", 3).alias("content"),
            F.round("pop", 3).alias("pop"), F.round("score", 3).alias("score")).show(K, truncate=50)
recs.write.mode("overwrite").parquet(f"{REFERENCE}/cold_start/new_candidate")

# ---- 2. Nouvelle offre ----
print("\n=== Nouvelle offre ===", flush=True)
new = offers.join(inter.select("job_id").distinct(), "job_id", "left_anti")
if new.limit(1).count() == 0:
    new = offers
new_offer = new.orderBy(F.desc("published")).first()
print(f"Offre : {new_offer['position']} - {new_offer['company']} (publiee le {new_offer['published']})", flush=True)
sim = (spark.read.parquet(f"{REFERENCE}/offer_similarity")
            .filter(F.col("a") == new_offer["job_id"])
            .select(F.col("b").alias("job_id"), "sim"))
print("Offres similaires :", flush=True)
(sim.join(offers.select("job_id", "position", "company"), "job_id").orderBy(F.desc("sim"))
    .select("position", "company", F.round("sim", 3).alias("sim")).show(K, truncate=50))
targets = (inter.join(sim, "job_id")
                .groupBy("candidate_id").agg(F.sum(F.col("sim") * F.col("weight")).alias("score"))
                .orderBy(F.desc("score")).limit(K))
print("Candidats a qui proposer cette offre :", flush=True)
targets.show(K, truncate=False)
(targets.withColumn("job_id", F.lit(new_offer["job_id"]))
        .write.mode("overwrite").parquet(f"{REFERENCE}/cold_start/new_offer"))
spark.stop()
