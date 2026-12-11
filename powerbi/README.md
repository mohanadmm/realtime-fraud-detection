# Power BI report: insights and corrective actions

The live view is the Streamlit dashboard (http://localhost:8501). This folder holds the same results for a
**Power BI** report: every transaction from one full replay, as Spark scored it and saved it in MongoDB.

| File | Contents |
|---|---|
| `scored_transactions.csv` | 27,278 scored transactions: time, user/card, amount, merchant, channel, MCC, fraud probability, alert, action, reasons, true label, outcome (TP/FP/FN/TN), latency |
| `actions.csv` | The 4 corrective actions: rule and what to do |

To refresh the files from a new run:

```bash
docker compose cp tools/export_for_powerbi.py dashboard:/app/
docker compose exec dashboard python /app/export_for_powerbi.py
docker compose cp dashboard:/tmp/powerbi/. powerbi/
```

## The built report (Power BI service)

A one-page report, **"Fraud Detection - Insights and Corrective Actions"**, is saved in the author's Power BI
workspace. It reads `scored_transactions.csv` from this repository (Text/CSV connector, GitHub raw URL), so it
shows the same numbers as the files here.

![Power BI report](report.png)

The page follows the course visualisation lecture (ADS4106, Lecture 10): one message in the header, chart
titles that state the finding, navy for normal values and orange only for what needs attention (missed fraud,
recommended actions), axes from zero with titles, and the data source at the bottom. The colours are in
[`theme.json`](theme.json) (navy on white 11.3:1, orange on white 5.2:1; WCAG minimum 4.5:1).

| Area | What it shows |
|---|---|
| Header | "Fraud clusters abroad, and the model catches only 35% of all fraud"; data range and audience |
| Top cards | Transactions scored 27,278 · Actual frauds 324 · Fraud alerts 409 · Frauds caught by model 115 |
| Region filter | Filters every visual by merchant region |
| Most missed frauds are foreign payments | Frauds caught vs missed per merchant region (stacked bar) |
| Most flagged payments need a person to review | Alerts by action: ANALYST_REVIEW 1,107 · HOLD_AND_VERIFY 290 · BLOCK_CARD 119 |
| Alerts rose through November | Fraud alerts per day, 24 Oct – 7 Dec 2018 |
| Payments to block or hold now | Alerted transactions: action, score, amount, why it was flagged |
| Side panel | What the data shows → recommended actions → what to read with care |

Viewing it needs a Power BI sign-in in the same workspace; for the demo, open it from the presenter's account.

## Build the report yourself (about 15 minutes)

**Power BI Desktop (Windows):** Home → Get data → Text/CSV → `scored_transactions.csv` → Load. Repeat for
`actions.csv`. In Model view, link `actions[action]` → `scored_transactions[action]` (one-to-many).

**Power BI service (browser, also on a Mac):** app.powerbi.com → My workspace → New → Semantic model → upload the CSV,
then "Create report". The measures below work the same way.

Check that `mcc` is a **Text** column (Transform data → change type), so it is not summed.

### Measures (Modeling → New measure)

```DAX
Transactions = COUNTROWS(scored_transactions)
Alerts = CALCULATE([Transactions], scored_transactions[is_alert] = 1)
Alert rate = DIVIDE([Alerts], [Transactions])
Frauds = CALCULATE([Transactions], scored_transactions[is_fraud_label] = 1)
Frauds caught = CALCULATE([Transactions], scored_transactions[is_alert] = 1, scored_transactions[is_fraud_label] = 1)
False alarms = CALCULATE([Transactions], scored_transactions[is_alert] = 1, scored_transactions[is_fraud_label] = 0)
Precision = DIVIDE([Frauds caught], [Alerts])
Recall = DIVIDE([Frauds caught], [Frauds])
Amount held = CALCULATE(SUMX(scored_transactions, ABS(scored_transactions[amount])), scored_transactions[is_alert] = 1)
Fraud amount = CALCULATE(SUMX(scored_transactions, ABS(scored_transactions[amount])), scored_transactions[is_fraud_label] = 1)
Fraud amount stopped = CALCULATE(SUMX(scored_transactions, ABS(scored_transactions[amount])),
                                 scored_transactions[is_alert] = 1, scored_transactions[is_fraud_label] = 1)
Share of fraud money stopped = DIVIDE([Fraud amount stopped], [Fraud amount])
Avg fraud score = AVERAGE(scored_transactions[fraud_probability])
Median latency (s) = MEDIAN(scored_transactions[latency_ms]) / 1000
```

### Pages

**1. Overview**
- Cards: Transactions, Alerts, Alert rate, Amount held, Frauds caught, Precision, Recall, Share of fraud money stopped.
- Line chart: `event_date` × Transactions and Alerts.
- Donut: Transactions by `action` (hide APPROVE with a visual filter).
- Slicers: `merchant_region`, `action`, `event_date`.

**2. Where the risk is**
- Clustered column: `merchant_region` × Alert rate.
- Column: `hour` × Avg fraud score.
- Bar: top 10 `mcc` by Alerts (Top N filter).
- Bar: `amount_band` × Alert rate.
- Table: `reasons` × Alerts (sorted).

**3. Corrective actions**
- Table from `actions`: action, rule, corrective_action, plus the Transactions measure.
- Table of alerts: event_time, user, card, amount, merchant_city, mcc, fraud_probability (data bars), action,
  corrective_action, reasons. Filter: `is_alert = 1`, sorted by fraud_probability.
- Text box with the insights below.

**4. Model quality**
- Matrix: `outcome` × Transactions and Amount.
- Cards: Precision, Recall, False alarms, Median latency (s).

## Insights from this replay (27,278 transactions, 324 frauds)

| Finding | Corrective action |
|---|---|
| **77 %** of alerts are **online** purchases, which are only 11 % of traffic. | Require step-up authentication (3-D Secure / OTP) for online purchases on risky cards. |
| **Foreign** merchants are 1 % of traffic but have the **highest alert rate (15.8 %)**. | Notify the customer and confirm before approving the first foreign purchase on a card. |
| **MCC 5311 (department stores)** has the most alerts (147), then 4814 (telecom) and 5300 (wholesale clubs). | Watch-list these merchant categories and lower their auto-approve limit. |
| The model **caught 115 of 324 frauds (recall 0.35)** but these were the larger ones: **50 % of the fraud money** (\$15.1k of \$30.3k) was stopped. | Keep the model for high-value fraud; add rules for small card-testing purchases, which it misses. |
| 294 false alarms out of 27k transactions (1.1 % of customers bothered). | Use HOLD_AND_VERIFY (customer confirms in the app) rather than a hard block for 0.75–0.90 scores. |
| 209 frauds missed: **168 of them at foreign merchants**, and small (median \$32 vs \$88 for caught frauds). | Feed confirmed missed cases back into the Phase 1 training pipeline every week. |
