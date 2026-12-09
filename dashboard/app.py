"""Real-time fraud monitoring dashboard (Streamlit, refreshes every few seconds from MongoDB)."""
import os
import time

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud")
REFRESH = os.getenv("REFRESH_SECONDS", "3") + "s"

st.set_page_config(page_title="Fraud Monitor", page_icon="🛡️", layout="wide")
db = MongoClient(MONGO_URI)[MONGO_DB]

ACTION_TEXT = {
    "BLOCK_CARD": "Block the card now and call the customer",
    "HOLD_AND_VERIFY": "Hold the payment and ask the customer to confirm (OTP / app push)",
    "ANALYST_REVIEW": "Approve, but queue for an analyst to review today",
    "APPROVE": "Approve",
}
MCC_NAMES = {"5311": "Department stores", "5300": "Wholesale clubs", "5815": "Digital goods", "5310": "Discount stores",
             "4121": "Taxi / rideshare", "4814": "Telecom", "5193": "Florists", "5712": "Furniture", "5045": "Computers",
             "5411": "Grocery", "5541": "Fuel", "5812": "Restaurants", "5912": "Pharmacy", "4829": "Money transfer",
             "5499": "Food stores", "5814": "Fast food", "5732": "Electronics", "3000": "Airlines", "7011": "Hotels",
             "4900": "Utilities", "5651": "Clothing", "5942": "Book stores", "7832": "Cinemas", "5921": "Liquor",
             "5094": "Jewellery", "5970": "Arts & crafts", "5932": "Antiques", "4511": "Airlines"}


def mcc_label(code):
    return f"{code} {MCC_NAMES[code]}" if code in MCC_NAMES else str(code)


ACTION_ORDER = ["BLOCK_CARD", "HOLD_AND_VERIFY", "ANALYST_REVIEW", "APPROVE"]
ACTION_COLORS = {"BLOCK_CARD": "#d62728", "HOLD_AND_VERIFY": "#ff7f0e", "ANALYST_REVIEW": "#e5c100", "APPROVE": "#2ca02c"}


def load(limit=50_000):
    rows = list(db.scored.find({}, {"_id": 0}).sort("scored_at", -1).limit(limit))
    return pd.DataFrame(rows)


def insights(df, alerts):
    """Plain-language findings and the corrective action each one suggests."""
    out = []
    if alerts.empty:
        return out
    by_region = alerts.merchant_region.value_counts(normalize=True)
    top_region, share = by_region.index[0], by_region.iloc[0]
    base = df.merchant_region.value_counts(normalize=True).get(top_region, 0)
    out.append((f"{share:.0%} of alerts come from **{top_region.replace('_', ' ').lower()}** merchants "
                f"(only {base:.0%} of all traffic).",
                "Require step-up authentication (3-D Secure / OTP) for this channel on risky cards."))
    reasons = alerts.reasons.explode().dropna()
    if not reasons.empty:
        r, n = reasons.value_counts().index[0], reasons.value_counts().iloc[0]
        out.append((f"Most common alert reason: **{r}** ({n} alerts).",
                    "Add a real-time rule for this pattern and tighten per-card velocity limits."))
    mcc = alerts.mcc.value_counts()
    if len(mcc):
        g = df.groupby("mcc").is_alert.agg(["mean", "count"])
        rate = g[g["count"] >= 30]["mean"].sort_values(ascending=False)
        top_rate = (f"; highest alert rate (≥30 transactions) is **{mcc_label(rate.index[0])}** ({rate.iloc[0]:.1%})"
                    if len(rate) else "")
        out.append((f"Merchant category **{mcc_label(mcc.index[0])}** has the most alerts{top_rate}.",
                    "Put these merchant categories on a watch-list and lower their auto-approve limit."))
    night = alerts.hour.lt(6).mean()
    if night > 0.2:
        out.append((f"**{night:.0%}** of alerts happen between 00:00 and 06:00.",
                    "Lower spending limits at night for cards with no night-time history."))
    labelled = df[df.is_fraud_label == 1]
    if len(labelled):
        missed = labelled[~labelled.is_alert]
        out.append((f"Model caught **{len(labelled) - len(missed)} of {len(labelled)}** known frauds in this replay; "
                    f"{len(missed)} were missed (mostly {missed.merchant_region.mode().iat[0].replace('_', ' ').lower() if len(missed) else '-'}).",
                    "Review missed cases weekly and retrain the model with them (Phase 1 pipeline)."))
    return out


st.title("🛡️ Real-time Card Fraud Monitor")
cfg = db.config.find_one({"_id": "model"}) or {}
st.caption(f"Kafka → Spark Structured Streaming → {cfg.get('model', 'model')} (Phase 1 pipeline) → MongoDB → this dashboard. "
           f"Alert threshold {cfg.get('threshold', 0):.2f}, block at {cfg.get('block_at', 0):.2f}. Refreshes every {REFRESH}.")


@st.fragment(run_every=REFRESH)
def live():
    df = load()
    if df.empty:
        st.info("Waiting for the first transactions from Kafka…")
        return
    df["scored_time"] = pd.to_datetime(df.scored_at, unit="s")
    alerts = df[df.is_alert]
    last_min = df[df.scored_at >= time.time() - 60]

    c = st.columns(6)
    c[0].metric("Transactions scored", f"{len(df):,}")
    c[1].metric("Throughput (last min)", f"{len(last_min) / 60:.1f} tx/s")
    c[2].metric("Fraud alerts", f"{len(alerts):,}", f"{len(alerts) / len(df):.2%} of traffic", delta_color="off")
    c[3].metric("Amount at risk held", f"${alerts.amount.abs().sum():,.0f}")
    c[4].metric("Cards blocked", f"{alerts[alerts.action == 'BLOCK_CARD'].card.count():,}")
    c[5].metric("Median latency", f"{df.latency_ms.median() / 1000:.1f} s" if df.latency_ms.notna().any() else "-")

    left, right = st.columns([3, 2])
    with left:
        per_min = (df.set_index("scored_time").resample("10s")
                     .agg(transactions=("txn_id", "count"), alerts=("is_alert", "sum")).reset_index())
        per_min = per_min.tail(60)   # last 10 minutes
        fig = go.Figure()
        fig.add_bar(x=per_min.scored_time, y=per_min.transactions, name="transactions", marker_color="#9ecae1")
        fig.add_scatter(x=per_min.scored_time, y=per_min.alerts, name="alerts", yaxis="y2", mode="lines+markers",
                        line=dict(color="#d62728"))
        fig.update_layout(title="Live traffic (per 10 s, last 10 min)", height=300, margin=dict(t=40, b=0),
                          yaxis=dict(title="transactions"), yaxis2=dict(title="alerts", overlaying="y", side="right"),
                          legend=dict(orientation="h", y=1.12, x=1, xanchor="right"))
        st.plotly_chart(fig, use_container_width=True)
    with right:
        counts = df.action.value_counts().reindex(ACTION_ORDER, fill_value=0).reset_index()
        counts.columns = ["action", "count"]
        fig = px.bar(counts[counts.action != "APPROVE"], x="count", y="action", orientation="h", color="action",
                     color_discrete_map=ACTION_COLORS, title="Corrective actions taken")
        fig.update_layout(height=300, showlegend=False, yaxis_title=None, margin=dict(t=40, b=0))
        st.plotly_chart(fig, use_container_width=True)

    a, b, c3 = st.columns(3)
    with a:
        reg = df.groupby("merchant_region").agg(tx=("txn_id", "count"), alert_rate=("is_alert", "mean")).reset_index()
        fig = px.bar(reg, x="merchant_region", y="alert_rate", title="Alert rate by channel", text_auto=".1%")
        fig.update_layout(height=280, xaxis_title=None, yaxis_tickformat=".0%", margin=dict(t=40, b=0))
        st.plotly_chart(fig, use_container_width=True)
    with b:
        hr = df.groupby("hour").fraud_probability.mean().reset_index()
        fig = px.bar(hr, x="hour", y="fraud_probability", title="Average fraud score by hour")
        fig.update_layout(height=280, margin=dict(t=40, b=0))
        st.plotly_chart(fig, use_container_width=True)
    with c3:
        top = (alerts.groupby("mcc").agg(alerts=("txn_id", "count"), amount=("amount", "sum"))
                     .sort_values("alerts", ascending=False).head(8).reset_index())
        top["mcc"] = top.mcc.map(mcc_label)
        fig = px.bar(top, x="alerts", y="mcc", orientation="h", title="Top merchant categories (MCC) in alerts")
        fig.update_layout(height=280, yaxis_type="category", yaxis_title=None, margin=dict(t=40, b=0))
        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Insights and recommended corrective actions")
    for finding, action in insights(df, alerts):
        st.markdown(f"- {finding}  \n  ➜ *{action}*")

    st.subheader("Latest alerts")
    show = alerts.sort_values("scored_at", ascending=False).head(15).copy()
    if show.empty:
        st.write("No alerts yet.")
    else:
        show["what to do"] = show.action.map(ACTION_TEXT)
        show["reasons"] = show.reasons.apply(lambda r: ", ".join(r) if isinstance(r, list) else "")
        show["mcc"] = show.mcc.map(mcc_label)
        show["actual fraud?"] = show.is_fraud_label.map({1: "yes", 0: "no"})
        st.dataframe(show[["event_time", "user", "card", "amount", "merchant_city", "mcc", "merchant_region",
                           "fraud_probability", "action", "what to do", "reasons", "actual fraud?"]],
                     hide_index=True, use_container_width=True,
                     column_config={"fraud_probability": st.column_config.ProgressColumn(
                         "fraud score", min_value=0.0, max_value=1.0, format="%.2f"),
                         "amount": st.column_config.NumberColumn(format="$%.2f")})

    with st.expander("Live model quality (the replayed data carries the true label)"):
        tp = int((df.is_alert & (df.is_fraud_label == 1)).sum())
        fp = int((df.is_alert & (df.is_fraud_label == 0)).sum())
        fn = int((~df.is_alert & (df.is_fraud_label == 1)).sum())
        q = st.columns(4)
        q[0].metric("Frauds caught (TP)", tp)
        q[1].metric("False alarms (FP)", fp)
        q[2].metric("Frauds missed (FN)", fn)
        q[3].metric("Precision / Recall", f"{tp / max(tp + fp, 1):.2f} / {tp / max(tp + fn, 1):.2f}")


live()
