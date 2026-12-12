"""Spark Structured Streaming job: Kafka -> features -> Phase 1 model -> MongoDB.

For every micro-batch:
  1. parse the JSON transactions read from Kafka;
  2. clean them with the SAME Phase 1 code (fraud_features.py);
  3. add each card's recent history (last 30 transactions, last 24 h) so the behavioural
     window features are computed exactly as in training;
  4. score with the saved Phase 1 PipelineModel and apply the decision threshold;
  5. attach a recommended corrective action and reason codes, and write to MongoDB.
"""
import json
import os
import sys
import time

import pandas as pd
from pymongo import MongoClient, UpdateOne
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

MODEL_DIR = os.getenv("MODEL_DIR", "/app/model")
DATA_DIR = os.getenv("DATA_DIR", "/data")
sys.path.insert(0, MODEL_DIR)
import fraud_features as ff  # noqa: E402  (same module as Phase 1)

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud")
TRIGGER = os.getenv("TRIGGER_SECONDS", "5") + " seconds"
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/fraud")

META = json.load(open(os.path.join(MODEL_DIR, "model_metadata.json")))
THRESHOLD = float(os.getenv("DECISION_THRESHOLD", META["decision_threshold"]))
# Corrective-action tiers (probability of fraud). Business owners should set these from the cost of
# a missed fraud versus a blocked genuine customer.
BLOCK_AT = float(os.getenv("BLOCK_AT", "0.90"))
REVIEW_AT = float(os.getenv("REVIEW_AT", "0.40"))

RAW_COLS = ["User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip", "Merchant Name",
            "Merchant City", "Merchant State", "Zip", "MCC", "Errors?", "Is Fraud?"]
RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in RAW_COLS]
                          + [T.StructField("txn_id", T.StringType()),
                             T.StructField("sent_at", T.DoubleType())])
HIST_KEEP = ff.HISTORY_TXNS            # rows of history kept per card


def build_spark():
    return (SparkSession.builder.appName("fraud-stream")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.adaptive.enabled", "true")
            .getOrCreate())


spark = build_spark()
spark.sparkContext.setLogLevel("WARN")
users = F.broadcast(ff.clean_users(ff.read_small_csv(spark, f"{DATA_DIR}/sd254_users.csv", add_row_id="user"))).cache()
cards = F.broadcast(ff.clean_cards(ff.read_small_csv(spark, f"{DATA_DIR}/sd254_cards.csv"))).cache()
model = PipelineModel.load(os.path.join(MODEL_DIR, "fraud_pipeline_model"))
mongo = MongoClient(MONGO_URI)[MONGO_DB]
mongo.scored.create_index("txn_id", unique=True)
mongo.scored.create_index([("scored_at", -1)])
mongo.scored.create_index([("action", 1), ("scored_at", -1)])
mongo.config.replace_one({"_id": "model"}, {"_id": "model", "threshold": THRESHOLD, "block_at": BLOCK_AT,
                                            "review_at": REVIEW_AT, "model": META["best_model"],
                                            "test_metrics": META["test_metrics_at_threshold"]}, upsert=True)


def clean_with_id(raw):
    """Phase 1 cleaning, keeping txn_id: it rides through in the free-text Errors? column."""
    tagged = raw.withColumn("Errors?", F.concat_ws("|", "txn_id", F.coalesce(F.col("Errors?"), F.lit(""))))
    out = ff.clean_transactions(tagged)
    parts = F.split("errors", r"\|", 2)
    return (out.withColumn("txn_id", parts.getItem(0))
               .withColumn("errors", F.coalesce(parts.getItem(1), F.lit(""))))


TX_COLS = None
history = None   # pandas: the last HIST_KEEP cleaned transactions of every card seen so far


def load_seed_history():
    """Each replayed card starts with its actual transactions from just before the replay window."""
    global history, TX_COLS
    path = f"{DATA_DIR}/history_seed.csv.gz"
    seed = spark.createDataFrame(pd.read_csv(path, dtype=str).astype(object).where(lambda d: d.notna(), None))
    seed = seed.withColumn("txn_id", F.concat(F.lit("seed-"), F.monotonically_increasing_id().cast("string")))
    tx = ff.clean_transactions(seed)
    TX_COLS = tx.columns
    history = tx.toPandas()
    print(f"Seed history: {len(history):,} transactions for "
          f"{history[['user', 'card']].drop_duplicates().shape[0]:,} cards", flush=True)


def reasons(r):
    out = []
    if r["amount_zscore"] >= 3:
        out.append("amount far above this card's normal")
    if r["is_new_merchant"] == 1 and r["merchant_region"] in ("ONLINE", "FOREIGN"):
        out.append(f"new {r['merchant_region'].lower()} merchant")
    elif r["merchant_region"] == "FOREIGN":
        out.append("foreign merchant")
    if r["txn_count_24h"] >= 10:
        out.append("many transactions in 24 h")
    if 0 <= r["secs_since_prev"] < 120:
        out.append("rapid repeat (<2 min)")
    if r["has_error"] == 1:
        out.append("card/PIN error on transaction")
    if r["is_night"] == 1:
        out.append("night-time")
    return out[:3]


def action_for(p):
    if p >= BLOCK_AT:
        return "BLOCK_CARD"
    if p >= THRESHOLD:
        return "HOLD_AND_VERIFY"
    if p >= REVIEW_AT:
        return "ANALYST_REVIEW"
    return "APPROVE"


def process(batch_df, batch_id):
    # The batch is used by more than one Spark action below. Persist it so Kafka is read once per batch
    # (otherwise each action re-reads Kafka and the Spark UI counts every input row twice).
    batch_df.persist()
    try:
        _process_batch(batch_df, batch_id)
    finally:
        batch_df.unpersist()


def _process_batch(batch_df, batch_id):
    global history
    t0 = time.time()
    raw = batch_df.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("j")).select("j.*")
    meta_pdf = raw.select("txn_id", "sent_at", F.col("Merchant City").alias("merchant_city")).toPandas()
    if meta_pdf.empty:
        return
    new_tx = clean_with_id(raw).toPandas()
    hist_pdf = history.copy()
    hist_pdf["txn_id"] = None
    both = pd.concat([hist_pdf, new_tx[hist_pdf.columns]], ignore_index=True)
    both_sdf = spark.createDataFrame(_to_rows(both, _tx_schema()), schema=_tx_schema())

    feats = ff.build_features(both_sdf.drop("txn_id"), users, cards)
    keys = spark.createDataFrame(new_tx[["txn_id", "user", "card", "ts", "amount", "merchant_id", "merchant_state", "errors"]])
    scored = (model.transform(feats.join(keys, ["user", "card", "ts", "amount"], "inner"))
              .withColumn("p", vector_to_array("probability")[1])
              .dropDuplicates(["txn_id"]))
    cols = ["txn_id", "user", "card", "event_ts", "amount", "merchant_id", "merchant_state", "mcc", "use_chip",
            "merchant_region", "hour", "is_night", "has_error", "is_new_merchant", "amount_zscore",
            "txn_count_24h", "secs_since_prev", "credit_limit", "p", "label"]
    out = scored.select(*cols).toPandas().merge(meta_pdf, on="txn_id", how="left")

    now = time.time()
    ops = []
    for r in out.to_dict("records"):
        p = float(r["p"])
        doc = {
            "txn_id": r["txn_id"], "user": int(r["user"]), "card": int(r["card"]),
            "event_time": pd.Timestamp(r["event_ts"]).isoformat(), "amount": float(r["amount"]),
            "merchant_id": r["merchant_id"], "merchant_city": r["merchant_city"],
            "merchant_state": r["merchant_state"] or "ONLINE", "merchant_region": r["merchant_region"],
            "mcc": r["mcc"], "use_chip": r["use_chip"], "hour": int(r["hour"]),
            "fraud_probability": round(p, 5), "is_alert": p >= THRESHOLD, "action": action_for(p),
            "reasons": reasons(r), "is_fraud_label": int(r["label"]),
            "scored_at": now, "latency_ms": round((now - float(r["sent_at"])) * 1000, 1) if r["sent_at"] else None,
            "batch_id": int(batch_id),
        }
        ops.append(UpdateOne({"txn_id": doc["txn_id"]}, {"$set": doc}, upsert=True))
    if ops:
        mongo.scored.bulk_write(ops, ordered=False)

    # Keep only the last HIST_KEEP transactions of each card as history for the next batch.
    both_sorted = both.sort_values("ts")
    history = both_sorted.groupby(["user", "card"], sort=False).tail(HIST_KEEP)[TX_COLS].reset_index(drop=True)

    secs = time.time() - t0
    mongo.batches.insert_one({"batch_id": int(batch_id), "rows": len(out), "alerts": int((out.p >= THRESHOLD).sum()),
                              "seconds": round(secs, 2), "at": now})
    print(f"batch {batch_id}: {len(out)} scored, {int((out.p >= THRESHOLD).sum())} alerts, {secs:.1f}s", flush=True)


_SCHEMA = None


def _to_rows(pdf, schema):
    """pandas -> plain Python rows matching the Spark schema (no numpy / pandas scalar types)."""
    casts = []
    for f in schema.fields:
        if isinstance(f.dataType, (T.IntegerType, T.LongType)):
            casts.append(int)
        elif isinstance(f.dataType, T.DoubleType):
            casts.append(float)
        elif isinstance(f.dataType, T.TimestampType):
            casts.append(lambda v: pd.Timestamp(v).to_pydatetime())
        else:
            casts.append(str)
    rows = []
    for rec in pdf[[f.name for f in schema.fields]].itertuples(index=False, name=None):
        rows.append(tuple(None if (v is None or (not isinstance(v, str) and pd.isna(v))) else c(v)
                          for v, c in zip(rec, casts)))
    return rows


def _tx_schema():
    global _SCHEMA
    if _SCHEMA is None:
        fields = []
        for name, dt in zip(TX_COLS, history.dtypes):
            if name in ("event_ts",):
                fields.append(T.StructField(name, T.TimestampType()))
            elif name in ("user", "card", "year", "month", "day", "hour", "minute", "label"):
                fields.append(T.StructField(name, T.IntegerType()))
            elif name == "ts":
                fields.append(T.StructField(name, T.LongType()))
            elif name == "amount":
                fields.append(T.StructField(name, T.DoubleType()))
            else:
                fields.append(T.StructField(name, T.StringType()))
        _SCHEMA = T.StructType(fields + [T.StructField("txn_id", T.StringType())])
    return _SCHEMA


if __name__ == "__main__":
    load_seed_history()
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", os.getenv("MAX_PER_BATCH", "2000"))
              .option("failOnDataLoss", "false")
              .load())
    query = (stream.writeStream.foreachBatch(process)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .start())
    print(f"Streaming from Kafka topic '{TOPIC}' -> MongoDB '{MONGO_DB}.scored' every {TRIGGER}", flush=True)
    query.awaitTermination()
