"""Feature engineering for the Banking Fraud Detection project (Phase 1 and Phase 2).

Input: the three raw tables of the IBM synthetic credit-card dataset
(Kaggle: ealtman2019/credit-card-transactions), loaded as Spark DataFrames:
  * transactions  (User, Card, Year, Month, Day, Time, Amount, Use Chip, Merchant ..., Is Fraud?)
  * users         (one row per user; the row number is the user id)
  * cards         (User, CARD INDEX, Card Brand, Card Type, Credit Limit, ...)

Phase 2 reuses this module unchanged:
    tx = clean_transactions(raw_tx); users = clean_users(raw_users); cards = clean_cards(raw_cards)
    feats = build_features(tx, users, cards)
    PipelineModel.load(path).transform(feats)
"""
import re

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LABEL_COL = "label"
HISTORY_TXNS = 30          # how many previous transactions of the same card form its "normal" profile
DAY_SECONDS = 86_400

CATEGORICAL_COLS = ["use_chip", "card_brand", "card_type", "gender", "mcc", "merchant_region"]

ERROR_FLAGS = {
    "err_bad_pin": "Bad PIN",
    "err_insufficient_balance": "Insufficient Balance",
    "err_bad_cvv": "Bad CVV",
    "err_bad_card_number": "Bad Card Number",
    "err_bad_expiration": "Bad Expiration",
    "err_bad_zipcode": "Bad Zipcode",
    "err_technical_glitch": "Technical Glitch",
}

NUMERIC_COLS = [
    # transaction
    "amount", "log_amount", "is_refund", "hour", "day_of_week", "is_weekend", "is_night",
    "has_error", *ERROR_FLAGS.keys(),
    # customer (users table)
    "age_at_txn", "yearly_income", "zip_income", "total_debt", "debt_to_income",
    "fico_score", "num_credit_cards",
    # card (cards table)
    "credit_limit", "amount_to_limit", "has_chip", "card_on_dark_web", "cards_issued",
    "card_age_years", "years_since_pin_change",
    # behaviour of the same card over time (window features, past only -> no leakage)
    "secs_since_prev", "is_first_txn", "is_new_merchant", "hist_mean_amount", "hist_std_amount",
    "amount_to_hist_mean", "amount_zscore", "txn_count_24h", "amount_sum_24h",
]

INDEXED_COLS = [c + "_idx" for c in CATEGORICAL_COLS]
TABULAR_COLS = NUMERIC_COLS + INDEXED_COLS   # used by XGBoost / SHAP (named columns, no one-hot)


# --------------------------------------------------------------------------- helpers
def normalize_name(name: str) -> str:
    """'Is Fraud?' -> 'is_fraud', 'Per Capita Income - Zipcode' -> 'per_capita_income_zipcode'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def normalize_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[normalize_name(c) for c in df.columns])


def _col(df: DataFrame, name: str):
    """Column if present, otherwise NULL, so a missing optional column never breaks the job."""
    return F.col(name) if name in df.columns else F.lit(None).cast("string")


def _money(df: DataFrame, name: str):
    """'$1,234.50' -> 1234.5"""
    return F.regexp_replace(_col(df, name).cast("string"), r"[$,]", "").cast("double")


def _yes(df: DataFrame, name: str):
    return F.when(F.upper(F.trim(_col(df, name))) == "YES", 1).otherwise(0)


def read_small_csv(spark, path: str, add_row_id: str = None) -> DataFrame:
    """Read a small lookup CSV with pandas (keeps true row order) and hand it to Spark as strings."""
    import pandas as pd

    pdf = pd.read_csv(path, dtype=str)
    pdf.columns = [normalize_name(c) for c in pdf.columns]
    if add_row_id:
        pdf.insert(0, add_row_id, [str(i) for i in range(len(pdf))])
    pdf = pdf.astype(object).where(pdf.notna(), None)
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in pdf.columns])
    return spark.createDataFrame(pdf.values.tolist(), schema)


# --------------------------------------------------------------------------- cleaning
def clean_transactions(raw: DataFrame) -> DataFrame:
    df = normalize_columns(raw)
    hhmm = F.split(_col(df, "time"), ":")
    out = df.select(
        _col(df, "user").cast("int").alias("user"),
        _col(df, "card").cast("int").alias("card"),
        _col(df, "year").cast("int").alias("year"),
        _col(df, "month").cast("int").alias("month"),
        _col(df, "day").cast("int").alias("day"),
        hhmm.getItem(0).cast("int").alias("hour"),
        hhmm.getItem(1).cast("int").alias("minute"),
        _money(df, "amount").alias("amount"),
        F.trim(_col(df, "use_chip")).alias("use_chip"),
        _col(df, "merchant_name").cast("string").alias("merchant_id"),
        F.trim(_col(df, "merchant_state")).alias("merchant_state"),
        _col(df, "mcc").cast("int").cast("string").alias("mcc"),
        F.coalesce(_col(df, "errors"), F.lit("")).alias("errors"),
        _yes(df, "is_fraud").alias(LABEL_COL),
    )
    out = (out.dropna(subset=["user", "card", "year", "month", "day", "amount"])
              .fillna({"hour": 0, "minute": 0}))
    out = out.withColumn("event_ts", F.expr("make_timestamp(year, month, day, hour, minute, 0)"))
    return out.withColumn("ts", F.col("event_ts").cast("long")).dropna(subset=["ts"])


def clean_users(raw: DataFrame) -> DataFrame:
    df = normalize_columns(raw)
    return df.select(
        _col(df, "user").cast("int").alias("user"),
        _col(df, "birth_year").cast("int").alias("birth_year"),
        F.trim(_col(df, "gender")).alias("gender"),
        F.trim(_col(df, "state")).alias("home_state"),
        _money(df, "per_capita_income_zipcode").alias("zip_income"),
        _money(df, "yearly_income_person").alias("yearly_income"),
        _money(df, "total_debt").alias("total_debt"),
        _col(df, "fico_score").cast("int").alias("fico_score"),
        _col(df, "num_credit_cards").cast("int").alias("num_credit_cards"),
    )


def clean_cards(raw: DataFrame) -> DataFrame:
    """Card number, CVV and expiry are dropped on purpose: sensitive and not predictive."""
    df = normalize_columns(raw)
    return df.select(
        _col(df, "user").cast("int").alias("user"),
        _col(df, "card_index").cast("int").alias("card"),
        F.trim(_col(df, "card_brand")).alias("card_brand"),
        F.trim(_col(df, "card_type")).alias("card_type"),
        _yes(df, "has_chip").alias("has_chip"),
        _col(df, "cards_issued").cast("int").alias("cards_issued"),
        _money(df, "credit_limit").alias("credit_limit"),
        F.split(_col(df, "acct_open_date"), "/").getItem(1).cast("int").alias("acct_open_year"),
        _col(df, "year_pin_last_changed").cast("int").alias("year_pin_last_changed"),
        _yes(df, "card_on_dark_web").alias("card_on_dark_web"),
    )


# --------------------------------------------------------------------------- features
def build_features(tx: DataFrame, users: DataFrame, cards: DataFrame,
                   broadcast_small: bool = True) -> DataFrame:
    """Join customer + card attributes and add behavioural window features (past-only)."""
    u = F.broadcast(users) if broadcast_small else users
    c = F.broadcast(cards) if broadcast_small else cards
    df = tx.join(u, "user", "left").join(c, ["user", "card"], "left")

    abs_amt = F.abs(F.col("amount"))
    df = (df
          .withColumn("merchant_region",
                      F.when(F.col("merchant_state").isNull() | (F.col("merchant_state") == ""), "ONLINE")
                       .when(F.length("merchant_state") == 2,
                             F.when(F.col("merchant_state") == F.col("home_state"), "HOME_STATE")
                              .otherwise("OTHER_US_STATE"))
                       .otherwise("FOREIGN"))
          .withColumn("log_amount", F.log1p(abs_amt))
          .withColumn("is_refund", (F.col("amount") < 0).cast("int"))
          .withColumn("is_night", (F.col("hour") < 6).cast("int"))
          .withColumn("day_of_week", F.dayofweek("event_ts"))
          .withColumn("is_weekend", F.col("day_of_week").isin(1, 7).cast("int"))
          .withColumn("has_error", (F.length("errors") > 0).cast("int"))
          .withColumn("age_at_txn", F.col("year") - F.col("birth_year"))
          .withColumn("debt_to_income", F.col("total_debt") / F.greatest(F.col("yearly_income"), F.lit(1.0)))
          .withColumn("amount_to_limit", abs_amt / F.greatest(F.col("credit_limit"), F.lit(1.0)))
          .withColumn("card_age_years", F.col("year") - F.col("acct_open_year"))
          .withColumn("years_since_pin_change", F.col("year") - F.col("year_pin_last_changed")))
    for name, text in ERROR_FLAGS.items():
        df = df.withColumn(name, F.col("errors").contains(text).cast("int"))

    # Behaviour of the same card. Every window looks only at EARLIER rows (no target leakage).
    w = Window.partitionBy("user", "card").orderBy("ts")
    w_hist = w.rowsBetween(-HISTORY_TXNS, -1)
    w_24h = Window.partitionBy("user", "card").orderBy("ts").rangeBetween(-DAY_SECONDS, -1)
    w_merchant = Window.partitionBy("user", "card", "merchant_id").orderBy("ts")
    df = (df
          .withColumn("secs_since_prev", F.col("ts") - F.lag("ts").over(w))
          .withColumn("hist_mean_amount", F.avg(abs_amt).over(w_hist))
          .withColumn("hist_std_amount", F.stddev(abs_amt).over(w_hist))
          .withColumn("txn_count_24h", F.count(F.lit(1)).over(w_24h))
          .withColumn("amount_sum_24h", F.sum(abs_amt).over(w_24h))
          .withColumn("is_new_merchant", (F.row_number().over(w_merchant) == 1).cast("int")))
    df = (df
          .withColumn("is_first_txn", F.col("secs_since_prev").isNull().cast("int"))
          .withColumn("amount_to_hist_mean",
                      abs_amt / F.greatest(F.coalesce(F.col("hist_mean_amount"), abs_amt), F.lit(1.0)))
          .withColumn("amount_zscore",
                      (abs_amt - F.coalesce(F.col("hist_mean_amount"), abs_amt))
                      / F.greatest(F.coalesce(F.col("hist_std_amount"), F.lit(1.0)), F.lit(1.0))))

    df = df.fillna({"secs_since_prev": -1, "hist_mean_amount": -1.0, "hist_std_amount": -1.0,
                    "amount_sum_24h": 0.0, "txn_count_24h": 0})
    df = df.fillna(0, subset=NUMERIC_COLS)
    df = df.fillna("UNKNOWN", subset=CATEGORICAL_COLS)
    for c in NUMERIC_COLS:
        df = df.withColumn(c, F.col(c).cast("double"))
    return df.select("user", "card", "ts", "event_ts", "year", *CATEGORICAL_COLS, *NUMERIC_COLS, LABEL_COL)


# --------------------------------------------------------------------------- ML pipeline
def preprocessing_stages():
    """Categoricals -> index -> one-hot; everything -> one vector -> scaled. Shared by all models."""
    indexer = StringIndexer(inputCols=CATEGORICAL_COLS, outputCols=INDEXED_COLS, handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=INDEXED_COLS, outputCols=[c + "_ohe" for c in CATEGORICAL_COLS],
                            handleInvalid="keep")
    assembler = VectorAssembler(inputCols=NUMERIC_COLS + [c + "_ohe" for c in CATEGORICAL_COLS],
                                outputCol="features_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True)
    return [indexer, encoder, assembler, scaler]


def make_pipeline(classifier) -> Pipeline:
    return Pipeline(stages=preprocessing_stages() + [classifier])
