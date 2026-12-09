"""Export the scored stream from MongoDB to CSV files for Power BI.

  docker compose cp tools/export_for_powerbi.py dashboard:/app/
  docker compose exec dashboard python /app/export_for_powerbi.py
  docker compose cp dashboard:/tmp/powerbi/. powerbi/
"""
import os

import pandas as pd
from pymongo import MongoClient

OUT = "/tmp/powerbi"
os.makedirs(OUT, exist_ok=True)
db = MongoClient(os.getenv("MONGO_URI", "mongodb://mongo:27017"))[os.getenv("MONGO_DB", "fraud")]

df = pd.DataFrame(list(db.scored.find({}, {"_id": 0})))
# A transaction replayed twice gets two txn_ids; keep the first copy only.
df = df.sort_values("scored_at").drop_duplicates(["user", "card", "event_time", "amount", "merchant_id"])
df["event_time"] = pd.to_datetime(df.event_time)
df["event_date"] = df.event_time.dt.date
df["scored_time"] = pd.to_datetime(df.scored_at, unit="s").dt.strftime("%Y-%m-%d %H:%M:%S")
df["reasons"] = df.reasons.apply(lambda r: "; ".join(r) if isinstance(r, list) else "")
df["is_alert"] = df.is_alert.astype(int)
df["outcome"] = df.apply(lambda r: "Caught fraud (TP)" if r.is_alert and r.is_fraud_label else
                         "False alarm (FP)" if r.is_alert else
                         "Missed fraud (FN)" if r.is_fraud_label else "Correct approve (TN)", axis=1)
df["amount_band"] = pd.cut(df.amount.abs(), [-1, 20, 50, 100, 250, 1000, 1e9],
                           labels=["<$20", "$20-50", "$50-100", "$100-250", "$250-1k", ">$1k"]).astype(str)
cols = ["txn_id", "event_time", "event_date", "hour", "user", "card", "amount", "amount_band", "merchant_id",
        "merchant_city", "merchant_state", "merchant_region", "mcc", "use_chip", "fraud_probability", "is_alert",
        "action", "reasons", "is_fraud_label", "outcome", "latency_ms", "scored_time", "batch_id"]
df[cols].to_csv(f"{OUT}/scored_transactions.csv", index=False)

actions = pd.DataFrame([
    ("BLOCK_CARD", 1, "p >= 0.90", "Block the card now and call the customer"),
    ("HOLD_AND_VERIFY", 2, "0.75 <= p < 0.90", "Hold the payment and ask the customer to confirm (OTP / app push)"),
    ("ANALYST_REVIEW", 3, "0.40 <= p < 0.75", "Approve, but queue for an analyst to review today"),
    ("APPROVE", 4, "p < 0.40", "Approve"),
], columns=["action", "severity", "rule", "corrective_action"])
actions.to_csv(f"{OUT}/actions.csv", index=False)
print(f"{len(df):,} transactions, {int(df.is_alert.sum())} alerts, {int(df.is_fraud_label.sum())} frauds -> {OUT}")
