"""Restitution des resultats batch dans PostgreSQL.

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit --packages org.postgresql:postgresql:42.7.3 \
    /opt/jobs/batch/export_to_postgres.py
"""
import os
from pyspark.sql import SparkSession

HDFS = os.getenv("HDFS_BASE", "hdfs://namenode:8020/jobcompass")
PG_URL = (f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:5432/"
          f"{os.getenv('POSTGRES_DB', 'jobcompass')}?reWriteBatchedInserts=true")
PG_PROPS = {"user": os.getenv("POSTGRES_USER", "jobcompass"),
            "password": os.getenv("POSTGRES_PASSWORD", "jobcompass"),
            "driver": "org.postgresql.Driver"}

spark = SparkSession.builder.appName("jobcompass-export-postgres").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(HDFS),
                                             spark._jsc.hadoopConfiguration())
Path = jvm.org.apache.hadoop.fs.Path


def subdirs(path):
    p = Path(path)
    if not fs.exists(p):
        return []
    return [s.getPath().getName() for s in fs.listStatus(p) if s.isDirectory()]


def export(df, table):
    df = df.cache()
    n = df.count()
    (df.write.option("truncate", "true").option("batchsize", 10000)
       .jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS))
    df.unpersist()
    print(f">>> {table} : {n} lignes", flush=True)


# 1. Indicateurs batch (une table par dossier de /jobcompass/indicators)
for name in subdirs(f"{HDFS}/indicators"):
    try:
        export(spark.read.parquet(f"{HDFS}/indicators/{name}"), f"ind_{name}")
    except Exception as e:
        print(f">>> indicateur {name} ignore : {str(e)[:200]}", flush=True)

# 2. Metriques ML (JSON)
rows = [(n, spark.read.text(f"{HDFS}/reference/ml_metrics/{n}", wholetext=True).first()[0])
        for n in subdirs(f"{HDFS}/reference/ml_metrics")]
if rows:
    export(spark.createDataFrame(rows, ["name", "json"]), "ml_metrics")
else:
    print(">>> ml_metrics : aucun dossier trouve", flush=True)

# 3. Recommandations ALS batch
als_path = f"{HDFS}/reference/als_recommendations"
als = None
if fs.exists(Path(als_path)):
    als = spark.read.parquet(als_path)
    print(">>> als dtypes :", als.dtypes, flush=True)
    export(als.select("candidate_id", "job_id", "rank", "score", "model"),
           "batch_recommendations")
else:
    print(">>> als_recommendations : dossier absent", flush=True)

# 4. Noms des offres (pas de try/except : une erreur doit se voir)
jobs = spark.read.parquet(f"{HDFS}/reference/jobs")
offers = jobs.select(jobs["id"].alias("job_id"),
                     jobs["Position"].alias("position"),
                     jobs["Company Name"].alias("company"),
                     jobs["Primary Keyword"].alias("primary_keyword"))
print(">>> offers dtypes :", offers.dtypes, flush=True)
export(offers.dropDuplicates(["job_id"]), "offers")
spark.stop()
