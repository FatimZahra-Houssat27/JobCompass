"""
JobCompass - Voie chaude : recommandations en temps reel (Kafka -> Spark -> PostgreSQL).

- Au demarrage : charge le modele ALS sauvegarde et ses indexeurs (preparations d'inference),
  les paires deja vues et la popularite recente (strategie pour les candidats inconnus).
- Pour chaque micro-batch d'interactions Kafka, dernier evenement de chaque candidat :
    candidat connu du modele -> top 10 ALS hors offres deja vues
    candidat inconnu         -> top 10 popularite recente (cold start)
- Ecriture dans PostgreSQL (table recommendations), une transaction par micro-batch.
- Checkpoint HDFS : reprise sans perte ; un micro-batch rejoue apres une panne est ignore
  s'il est deja en base (idempotence par batch_id). Si le checkpoint est supprime,
  vider aussi la table (les numeros de batch repartent de 0).

Lancement :
  docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
    /opt/jobs/streaming/recommend_stream.py > /tmp/recommend.log 2>&1"
"""
import os
from pyspark.ml.feature import StringIndexerModel
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import SparkSession, Window, functions as F, types as T

HDFS = os.getenv("HDFS_BASE", "hdfs://namenode:8020/jobcompass")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TRIGGER = os.getenv("RECO_TRIGGER", "10 seconds")
PG_URL = (f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:5432/"
          f"{os.getenv('POSTGRES_DB', 'jobcompass')}")
PG_PROPS = {"user": os.getenv("POSTGRES_USER", "jobcompass"),
            "password": os.getenv("POSTGRES_PASSWORD", "jobcompass"),
            "driver": "org.postgresql.Driver"}
K, N_CANDIDATES, POP_DAYS = 10, 50, 60

INTERACTION_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("candidate_id", T.StringType()),
    T.StructField("job_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("weight", T.IntegerType()),
    T.StructField("event_time", T.TimestampType()),
])

spark = (SparkSession.builder.appName("jobcompass-reco-stream")
         .config("spark.cores.max", "1")          # laisse un coeur au job d'archivage
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---- 1. Chargement unique au demarrage ----
model = ALSModel.load(f"{HDFS}/models/als")
ui = StringIndexerModel.load(f"{HDFS}/models/als_user_indexer")
ii = StringIndexerModel.load(f"{HDFS}/models/als_item_indexer")
um = spark.createDataFrame(list(enumerate(ui.labelsArray[0])), ["u", "candidate_id"]).cache()
im = spark.createDataFrame(list(enumerate(ii.labelsArray[0])), ["i", "job_id"]).cache()

hist = (spark.read.parquet(f"{HDFS}/raw/candidate_interactions")
             .filter(F.col("event_time") < F.lit("2024-01-01").cast("timestamp")))
seen = hist.select("candidate_id", "job_id").distinct().cache()
end = hist.agg(F.max(F.col("event_time").cast("long"))).first()[0]
pop = (hist.filter(F.col("event_time").cast("long") > end - POP_DAYS * 86400)
           .groupBy("job_id").agg(F.sum("weight").cast("double").alias("score"))
           .orderBy(F.desc("score")).limit(N_CANDIDATES).cache())
print(f">>> Modele charge : {um.count()} candidats, {im.count()} offres, "
      f"{seen.count()} paires deja vues, popularite recente : {pop.count()} offres", flush=True)


def already_written(batch_id):
    q = f"(SELECT 1 FROM recommendations WHERE batch_id = {batch_id} LIMIT 1) AS t"
    return spark.read.jdbc(PG_URL, q, properties=PG_PROPS).count() > 0


def top_k(scores, k=K):
    w = Window.partitionBy("candidate_id").orderBy(F.desc("score"))
    return scores.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)


# ---- 2. Traitement de chaque micro-batch ----
def process(batch, batch_id):
    if batch.isEmpty():
        return
    if already_written(batch_id):
        print(f">>> Batch {batch_id} deja en base (reprise) : ignore", flush=True)
        return
    w = Window.partitionBy("candidate_id").orderBy(F.desc("kafka_timestamp"))
    last = (batch.withColumn("_r", F.row_number().over(w)).filter("_r = 1")
                 .select("candidate_id", F.col("event_id").alias("trigger_event_id"),
                         "event_time", "kafka_timestamp")).cache()
    batch_seen = batch.select("candidate_id", "job_id").distinct()
    known = last.join(um, "candidate_id")
    unknown = last.join(um, "candidate_id", "left_anti").select("candidate_id")

    als = (model.recommendForUserSubset(known.select("u"), N_CANDIDATES)
                .select("u", F.explode("recommendations").alias("r"))
                .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"))
                .join(um, "u").join(im, "i").select("candidate_id", "job_id", "score")
                .withColumn("model", F.lit("als")))
    cold = unknown.crossJoin(pop).withColumn("model", F.lit("popularity_recent"))

    recs = (top_k(als.unionByName(cold)
                     .join(seen, ["candidate_id", "job_id"], "left_anti")
                     .join(batch_seen, ["candidate_id", "job_id"], "left_anti"))
            .join(last, "candidate_id")
            .withColumn("prediction_time", F.current_timestamp())
            .withColumn("batch_id", F.lit(batch_id).cast("long")))
    (recs.select("candidate_id", "job_id", "rank", "score", "model", "trigger_event_id",
                 "event_time", "kafka_timestamp", "prediction_time", "batch_id")
         .coalesce(1)                              # une seule transaction par micro-batch
         .write.jdbc(PG_URL, "recommendations", mode="append", properties=PG_PROPS))
    print(f">>> Batch {batch_id} : {batch.count()} evenements, "
          f"{known.count()} candidats connus (ALS), {unknown.count()} nouveaux (popularite)",
          flush=True)
    last.unpersist()


# ---- 3. Requete streaming ----
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "candidate-interactions")
       .option("startingOffsets", "latest")        # 1er lancement : nouveaux evenements seulement
       .option("maxOffsetsPerTrigger", 2000)
       .option("failOnDataLoss", "false")
       .load())
events = (raw.select(F.from_json(F.col("value").cast("string"), INTERACTION_SCHEMA).alias("e"),
                     F.col("timestamp").alias("kafka_timestamp"))
             .select("e.*", "kafka_timestamp")
             .where(F.col("candidate_id").isNotNull() & F.col("job_id").isNotNull()))

query = (events.writeStream
         .foreachBatch(process)
         .option("checkpointLocation", f"{HDFS}/checkpoints/recommendations")
         .trigger(processingTime=TRIGGER)
         .queryName("reco_stream")
         .start())
print(f">>> Recommandations en temps reel toutes les {TRIGGER} -> PostgreSQL. Ctrl+C pour arreter.",
      flush=True)
query.awaitTermination()
