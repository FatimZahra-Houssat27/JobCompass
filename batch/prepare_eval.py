"""Decoupages chronologiques + verites terrain des 2 evaluations (a lancer en premier).

Lancement :
  docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/batch/prepare_eval.py
"""
from datetime import datetime
from ml_common import *

spark = get_spark("jobcompass-ml-eval")
spark.sparkContext.setLogLevel("WARN")
for scope, (c1, c2, ntr, nva, nte) in prepare_eval(spark).items():
    print(f"[{scope}] train / validation / test : {ntr} / {nva} / {nte} | "
          f"fin train {datetime.utcfromtimestamp(c1)} | fin validation {datetime.utcfromtimestamp(c2)}")
    for name in ("truth_val", "truth_test"):
        t = spark.read.parquet(f"{EVAL}/{scope}/{name}")
        print(f"[{scope}] {name} : {t.count()} paires, {t.select('candidate_id').distinct().count()} candidats")
spark.stop()
