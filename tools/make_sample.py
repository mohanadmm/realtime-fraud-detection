"""Build the replay files in data/ from the Kaggle dataset (run once; the outputs are committed).

  python tools/make_sample.py <kaggle_dataset_dir>

Only transactions AFTER the Phase 1 validation cut-off are replayed (the model never saw them).
To keep the demo short and still show fraud, it takes a window of the test period and the cards
active in it: every user that had fraud in the window plus a random set of other users.
For each replayed card, its previous 30 transactions go to history_seed.csv.gz so the
behavioural features start from actual card history, exactly as in training.
"""
import json
import os
import shutil
import sys

import numpy as np
import pandas as pd

SRC = sys.argv[1]
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "data")
META = json.load(open(os.path.join(HERE, "..", "model", "model_metadata.json")))
START = pd.Timestamp(META["split_cutoffs_unix"]["validation_end"], unit="s")
WINDOW_DAYS = int(os.getenv("WINDOW_DAYS", "45"))
N_FRAUD_USERS = int(os.getenv("N_FRAUD_USERS", "40"))
N_OTHER_USERS = int(os.getenv("N_OTHER_USERS", "160"))
HIST = 30
rng = np.random.default_rng(42)

os.makedirs(OUT, exist_ok=True)
shutil.copy(os.path.join(SRC, "sd254_users.csv"), os.path.join(OUT, "sd254_users.csv"))
# Card number, expiry and CVV are not used by the model; keep them out of the repo.
pd.read_csv(os.path.join(SRC, "sd254_cards.csv"), dtype=str) \
  .drop(columns=["Card Number", "Expires", "CVV"]) \
  .to_csv(os.path.join(OUT, "sd254_cards.csv"), index=False)

parts = []
for chunk in pd.read_csv(os.path.join(SRC, "credit_card_transactions-ibm_v2.csv"), dtype=str, chunksize=2_000_000):
    t = pd.to_datetime(chunk.Year + "-" + chunk.Month + "-" + chunk.Day + " " + chunk.Time, format="%Y-%m-%d %H:%M")
    keep = t >= START - pd.Timedelta(days=400)         # enough to find each card's previous 30 transactions
    c = chunk[keep].copy()
    c["_t"] = t[keep]
    parts.append(c)
tx = pd.concat(parts, ignore_index=True)
print(f"rows after {START - pd.Timedelta(days=400):%Y-%m-%d}: {len(tx):,}")

test = tx[tx._t >= START]
# Pick the WINDOW_DAYS window of the test period with the most fraud
fraud_days = test[test["Is Fraud?"] == "Yes"]._t.dt.floor("D").value_counts().sort_index()
rolling = fraud_days.reindex(pd.date_range(fraud_days.index.min(), fraud_days.index.max()), fill_value=0) \
                    .rolling(WINDOW_DAYS).sum()
w_end = rolling.idxmax() + pd.Timedelta(days=1)
w_start = w_end - pd.Timedelta(days=WINDOW_DAYS)
win = test[(test._t >= w_start) & (test._t < w_end)]

fraud_users = win.loc[win["Is Fraud?"] == "Yes", "User"].unique()
fraud_users = rng.choice(fraud_users, min(N_FRAUD_USERS, len(fraud_users)), replace=False)
others = np.setdiff1d(win.User.unique(), fraud_users)
others = rng.choice(others, min(N_OTHER_USERS, len(others)), replace=False)
users = set(fraud_users) | set(others)

stream = win[win.User.isin(users)].sort_values("_t")
seed = (tx[(tx._t < w_start) & tx.User.isin(users)].sort_values("_t")
          .groupby(["User", "Card"]).tail(HIST))

cols = [c for c in tx.columns if c != "_t"]
stream[cols].to_csv(os.path.join(OUT, "stream_transactions.csv.gz"), index=False, compression="gzip")
seed[cols].to_csv(os.path.join(OUT, "history_seed.csv.gz"), index=False, compression="gzip")
info = {"window": [str(w_start), str(w_end)], "users": len(users), "fraud_users": len(fraud_users),
        "stream_rows": len(stream), "stream_frauds": int((stream["Is Fraud?"] == "Yes").sum()),
        "seed_rows": len(seed)}
json.dump(info, open(os.path.join(OUT, "sample_info.json"), "w"), indent=2)
print(info)
