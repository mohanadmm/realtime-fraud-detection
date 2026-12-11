# Real-time Credit-Card Fraud Detection — Phase 2

Big Data Projects 2026. Phase 1 trained a Spark MLlib fraud model (GBT, ROC-AUC 0.96).
Phase 2 runs that same model on a **live stream**:

```
 Data source            Kafka              Spark Structured Streaming          MongoDB          Dashboard
 (replayed card   ──►  topic          ──►  Kafka consumer + Phase 1     ──►  fraud.scored  ──►  Streamlit, live
  transactions)        "transactions"      features + MLlib GBT model                          (refresh every 3 s)
  producer/            kafka               spark/stream_job.py                 mongo            dashboard/app.py
```

Everything runs in Docker — no Java, Spark or Kafka to install.

## Run it

Needs Docker Desktop (give it at least 6 GB of memory).

```bash
docker compose up -d --build
```

Open **http://localhost:8501** for the live dashboard (Spark UI: http://localhost:4040).

Useful options:

```bash
RATE_PER_SEC=50 LOOP=true docker compose up -d     # faster stream, replay forever
docker compose logs -f spark                       # watch micro-batches being scored
docker compose down                                # stop (add -v to also clear MongoDB)
```

## What each part does

| Service | What it does |
|---|---|
| `producer` | Reads `data/stream_transactions.csv.gz` in time order and publishes one JSON message per transaction to Kafka at `RATE_PER_SEC`. |
| `kafka` | Single-node Kafka (KRaft), topic `transactions`, 3 partitions, keyed by user-card. |
| `spark` | Structured Streaming job. Every 5 s it reads new messages, cleans them with the **same Phase 1 code** (`model/fraud_features.py`), adds each card's last 30 transactions so the behavioural features (velocity, 24 h sum, amount z-score, new merchant…) are computed exactly as in training, scores with the saved **Phase 1 PipelineModel**, and writes results to MongoDB. |
| `mongo` | Stores every scored transaction (`fraud.scored`), batch stats (`fraud.batches`) and model settings (`fraud.config`). Port 27017 is open to the host for Power BI / Compass. |
| `dashboard` | Live KPIs, traffic and alerts over time, alert rate by channel / hour / merchant category, latest alerts with the action to take, written insights, and live precision / recall. |

## Corrective actions

Each transaction gets an action from its fraud probability `p` (threshold from Phase 1 = 0.75):

| p | Action |
|---|---|
| ≥ 0.90 | **BLOCK_CARD** — block the card and call the customer |
| ≥ 0.75 | **HOLD_AND_VERIFY** — hold the payment, ask the customer to confirm (OTP / app) |
| ≥ 0.40 | **ANALYST_REVIEW** — approve, queue for an analyst |
| < 0.40 | **APPROVE** |

The tiers are settings (`BLOCK_AT`, `REVIEW_AT` in `spark/stream_job.py`); a bank would set them from the cost of a missed fraud versus a blocked customer.
Each alert also lists reasons (e.g. "new online merchant", "amount far above this card's normal").

## Data

`data/` holds a small replay sample from the Kaggle *Credit Card Transactions* dataset (IBM, 24 M rows), built by `tools/make_sample.py`:

- only transactions **after** the Phase 1 validation cut-off (2017-05-13), so the model never saw them;
- a 45-day window (2018-10-24 → 2018-12-07), 200 users (40 with fraud), **27,278 transactions, 324 frauds**;
- `history_seed.csv.gz`: each card's previous 30 transactions, so the stream starts with real history.

To rebuild it from the full dataset: `python tools/make_sample.py <path-to-kaggle-folder>`.

## Checking the streaming results

`tools/verify_offline.py` re-scores the same transactions in one batch job and compares:

```bash
docker compose cp tools spark:/app/tools
docker compose exec spark /opt/spark/bin/spark-submit /app/tools/verify_offline.py
```

Result on 5,330 streamed transactions: **97.2 % identical score, 99.96 % same alert decision.**
The small difference is expected: streaming keeps only the last 30 transactions per card, so a merchant last
used longer ago counts as "new" (`is_new_merchant`).

## Power BI

The project has two dashboards with different jobs:

| Dashboard | Data | Purpose |
|---|---|---|
| Streamlit (http://localhost:8501) | Reads MongoDB live every 3 s | **Real-time** monitoring while the stream runs |
| Power BI report | The full replay exported from MongoDB (`powerbi/scored_transactions.csv`) | Insights and corrective actions over the whole run |

**Why Power BI uses an export:** Power BI's MongoDB connector (Atlas SQL interface) only reads MongoDB Atlas or
MongoDB Enterprise Advanced, not the Community MongoDB in this Docker stack. It also needs the Atlas SQL ODBC
driver, and an on-premises data gateway to refresh in the Power BI service
([Microsoft docs](https://learn.microsoft.com/en-us/power-query/connectors/mongodb-atlas-sql-interface),
[MongoDB docs](https://www.mongodb.com/docs/sql-interface/connect/power-bi/)). So the export
(`tools/export_for_powerbi.py`) reads MongoDB and writes a CSV for Power BI. It also removes duplicate replays, so the
report counts each transaction once. Streamlit covers the real-time part.

The report "Fraud Detection - Insights and Corrective Actions" is built in the Power BI service. It follows the course
visualisation lecture: a one-line finding as the header, 4 KPI cards, a region filter, frauds caught vs missed by
region, alerts by action, alerts per day, a table of payments to block or hold, and a findings → actions panel.

![Power BI report](powerbi/report.png)

[powerbi/README.md](powerbi/README.md) describes it and how to rebuild it, including DAX measures for precision,
recall and fraud money stopped.

## Demo

[DEMO.md](DEMO.md) is the step-by-step demo: the commands, what to show at each step, and answers to likely questions.

## Layout

```
docker-compose.yml
producer/   Kafka producer (Python)
spark/      Spark streaming job + Dockerfile with the Kafka connector
dashboard/  Streamlit dashboard
model/      Phase 1 model, threshold and feature code
data/       replay sample
powerbi/    data export + Power BI report guide
tools/      make_sample.py, verify_offline.py, export_for_powerbi.py
```
