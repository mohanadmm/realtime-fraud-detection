"""Check the streaming scores against an offline (batch) run of the same Phase 1 code.

Run inside the spark container:
  docker compose exec spark /opt/spark/bin/spark-submit /app/tools/verify_offline.py
Batch mode sees each card's full history; streaming keeps the last 30 transactions, so the only
expected differences come from `is_new_merchant` for merchants last seen more than 30 transactions ago.
"""
import json
import sys

import pandas as pd
from pymongo import MongoClient
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/app/model")
import fraud_features as ff  # noqa: E402

spark = SparkSession.builder.appName("verify").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
thr = json.load(open("/app/model/model_metadata.json"))["decision_threshold"]

raw = pd.concat([pd.read_csv("/data/history_seed.csv.gz", dtype=str), pd.read_csv("/data/stream_transactions.csv.gz", dtype=str)])
raw = raw.astype(object).where(raw.notna(), None)
tx = ff.clean_transactions(spark.createDataFrame(raw))
users = ff.clean_users(ff.read_small_csv(spark, "/data/sd254_users.csv", add_row_id="user"))
cards = ff.clean_cards(ff.read_small_csv(spark, "/data/sd254_cards.csv"))
model = PipelineModel.load("/app/model/fraud_pipeline_model")
batch = (model.transform(ff.build_features(tx, users, cards))
         .select("user", "card", F.date_format("event_ts", "yyyy-MM-dd'T'HH:mm:ss").alias("event_time"), "amount",
                 vector_to_array("probability")[1].alias("p_batch"))
         .toPandas())

live = pd.DataFrame(list(MongoClient("mongodb://mongo:27017").fraud.scored.find(
    {}, {"_id": 0, "user": 1, "card": 1, "event_time": 1, "amount": 1, "fraud_probability": 1})))
m = live.merge(batch, on=["user", "card", "event_time", "amount"], how="inner").drop_duplicates(["user", "card", "event_time", "amount"])
diff = (m.fraud_probability - m.p_batch).abs()
same_decision = ((m.fraud_probability >= thr) == (m.p_batch >= thr)).mean()
print(f"compared {len(m):,} streamed transactions with the batch run")
print(f"identical score (|diff| < 0.001): {(diff < 1e-3).mean():.2%}   max |diff|: {diff.max():.4f}")
print(f"same alert decision: {same_decision:.2%}")
