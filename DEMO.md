# Demo script (about 10 minutes)

Run every command from the repository folder. Docker Desktop must be running with at least 6 GB of memory.

## Before the demo (the night before)

```bash
docker compose build          # downloads and builds everything, takes a few minutes the first time
```

Sign in to Power BI in the browser and open the report **"Fraud Detection - Insights and Corrective Actions"**,
so it is ready in a tab.

## 1. Start from a clean stack (1 min)

```bash
docker compose down -v        # stop everything and clear the old MongoDB results
docker compose up -d          # Kafka, Spark, MongoDB, producer, dashboard
docker compose ps             # all five services are listed
```

Why clean: each replay gives the transactions new IDs, so an old run left in MongoDB would be counted twice.

**Say:** "One command starts the whole pipeline. Nobody has to install Java, Spark or Kafka."

## 2. Data → Kafka (2 min)

```bash
docker compose logs producer | tail -5
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transactions --max-messages 3
```

**Say:**
- "The producer replays card transactions from the IBM dataset in time order, 20 per second, as JSON messages."
- "These transactions are from after the Phase 1 training period, so the model never saw them."
- "The topic has 3 partitions. Messages are keyed by card, so one card's transactions stay in order."

Show: `producer/producer.py`.

## 3. Spark Streaming + MLlib (3 min)

```bash
docker compose logs -f spark      # a line per micro-batch: "batch N: X scored, Y alerts". Ctrl+C to stop watching.
```

Open the Spark UI at http://localhost:4040 → **Structured Streaming** tab: input rate and batch time.

**Say:**
- "Spark reads the Kafka topic as a stream (`readStream`, format `kafka`), like the Week 12 consumer."
- "Every 5 seconds it takes the new messages and cleans them with the same Phase 1 code."
- "It adds each card's last 30 transactions, so features like 'spent much more than usual' work the same way they did in training."
- "Then it scores them with the saved Phase 1 GBT `PipelineModel` from Spark MLlib."
- "Each transaction gets a fraud probability, a corrective action and the reasons."

Show: `spark/stream_job.py`, especially `readStream`, `PipelineModel.load`, `foreachBatch` and `action_for`.

## 4. MongoDB (1 min)

```bash
docker compose exec mongo mongosh --quiet fraud --eval 'db.scored.countDocuments()'
docker compose exec mongo mongosh --quiet fraud --eval 'db.scored.find({action:"BLOCK_CARD"},{_id:0,amount:1,fraud_probability:1,action:1,reasons:1}).sort({fraud_probability:-1}).limit(3).toArray()'
```

Run the count twice, a few seconds apart, to show it growing.

**Say:** "Every scored transaction is saved with its score, action and reasons. Batch stats and model settings are saved too."

## 5. Real-time dashboard: the bonus (2 min)

Open **http://localhost:8501** and leave it on screen while the stream runs.

**Say:**
- "This reads MongoDB every 3 seconds, so the numbers and charts move while we watch."
- Point at: KPIs, traffic and alerts over time, alert rate by channel and hour, the latest alerts with their action, the written insights, and live precision and recall.

## 6. Power BI: insights and corrective actions (1 min)

Switch to the Power BI tab.

**Say:**
- "Power BI shows the full replay of 27,278 transactions after it finished, exported from MongoDB."
- "Main findings: online is 11% of traffic but 77% of alerts, and foreign merchants have a 15.8% alert rate."
- "The header gives the main finding: the model caught 115 of the 324 frauds (35%), and most missed frauds are foreign payments (orange bars)."
- "Each score band has an action: BLOCK_CARD, HOLD_AND_VERIFY or ANALYST_REVIEW."
- "Next steps: extra verification for online and foreign payments, and retraining on small foreign charges, which is where the missed frauds are."

## Likely questions

| Question | Answer |
|---|---|
| Why both Streamlit and Power BI? | Streamlit is the real-time view and reads MongoDB live. Power BI's MongoDB connector only reads MongoDB Atlas or Enterprise Advanced (not the Community MongoDB in Docker), and it needs an ODBC driver and a gateway. So Power BI uses a snapshot exported from MongoDB. |
| Are the stream scores the same as offline? | `tools/verify_offline.py` re-scores the same transactions in batch: 97.2% identical scores and 99.96% the same alert decision. The small gap is because the stream keeps only each card's last 30 transactions. |
| Why only 115 of 324 frauds? | The alert threshold (0.75, from Phase 1) keeps false alarms low: 409 alerts in 27,278 transactions. Most misses are small foreign charges, which is the retraining next step. A bank can lower `REVIEW_AT` or the threshold to catch more fraud, at the cost of more alerts. |
| What does Kafka add? | It separates the data source from Spark. It buffers messages if Spark is slow and keeps the order per card. |
| How fast is it? | Each record stores `latency_ms` (from sending to scoring). The median in the last run was about 4.6 seconds, most of it the 5-second batch interval. |

## If something goes wrong

| Problem | Fix |
|---|---|
| Spark exits or the dashboard stays empty | Give Docker more memory (6 GB+), then run `docker compose up -d` again |
| Dashboard numbers stop moving | The replay finished (about 23 minutes at 20 per second). Restart it with `docker compose up -d producer`, or start with `RATE_PER_SEC=50` for a faster demo |
| Port 8501, 4040, 9092 or 27017 already in use | Close the other program or stop its container |
