# Databricks notebook source
# MAGIC %md
# MAGIC # KKBox churn · paired future-transaction leakage audit
# MAGIC Upload the extracted competition CSVs. The data folder is read-only. The benchmark uses a subscriber-disjoint split within the labeled March expiration cohort.

# COMMAND ----------

dbutils.widgets.text("data_dir", "/Volumes/workspace/evaluation_integrity_lab/raw/kkbox")
dbutils.widgets.text("output_path", "")
dbutils.widgets.dropdown("log_mlflow", "yes", ["yes", "no"])

# COMMAND ----------

import json
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

data_dir = dbutils.widgets.get("data_dir").strip().rstrip("/")
if not data_dir.startswith("/Volumes/"):
    raise ValueError("Set data_dir to the Unity Catalog volume folder containing the CSVs.")
labels_path = f"{data_dir}/train_v2.csv"
transaction_paths = [f"{data_dir}/transactions.csv", f"{data_dir}/transactions_v2.csv"]
PREDICTION_DATE = date(2017, 3, 1)
HISTORY_START = date(2016, 12, 1)
LEAKY_END = date(2017, 4, 1)
ALERT_THRESHOLD = 0.20
FEATURES = [
    "transaction_count", "non_cancellation_count", "cancellation_count",
    "mean_amount_paid", "mean_plan_days", "any_auto_renew",
]


def read_csv(paths, columns):
    frame = spark.read.option("header", True).option("mode", "FAILFAST").csv(paths)
    missing = set(columns) - set(frame.columns)
    if missing:
        raise ValueError(f"Required CSV columns missing: {sorted(missing)}")
    return frame.select(*columns)


labels = read_csv(labels_path, ["msno", "is_churn"]).select(
    F.trim("msno").alias("msno"), F.col("is_churn").cast("int").alias("is_churn")
)
if labels.where(F.col("msno").isNull() | (F.col("msno") == "") | F.col("is_churn").isNull()
                | ~F.col("is_churn").isin(0, 1)).limit(1).count():
    raise ValueError("The official label CSV has a missing key or a nonbinary label.")
if labels.groupBy("msno").count().where("count > 1").limit(1).count():
    raise ValueError("Expected exactly one official label per subscriber.")

# Reserve 20% of subscribers for holdout. Use a separate hash for a 25% sample
# of the remaining subscribers for fitting. Neither split uses labels.
partition = F.pmod(F.xxhash64("msno"), F.lit(5))
cohort = labels.withColumn(
    "split",
    F.when(partition == 0, F.lit("holdout"))
    .when(F.pmod(F.xxhash64("msno", F.lit("train-sample-v1")), F.lit(4)) == 0, F.lit("train")),
).where(F.col("split").isNotNull())
if cohort.groupBy("msno").agg(F.count_distinct("split").alias("splits")).where("splits > 1").limit(1).count():
    raise ValueError("A subscriber appeared in both splits.")

# COMMAND ----------

# Keep all input fields during deduplication so rows with different payment,
# expiry, or plan values are not accidentally collapsed.
transaction_fields = [
    "msno", "transaction_date", "membership_expire_date", "payment_method_id",
    "payment_plan_days", "plan_list_price", "actual_amount_paid", "is_auto_renew", "is_cancel",
]
# Parse each file by its header rather than depending on the files having the same field order.
first, second = [read_csv(path, transaction_fields) for path in transaction_paths]
transactions = first.unionByName(second).dropDuplicates().select(
    F.trim("msno").alias("msno"),
    F.to_date("transaction_date", "yyyyMMdd").alias("event_date"),
    F.col("actual_amount_paid").cast("double").alias("paid"),
    F.col("payment_plan_days").cast("double").alias("plan_days"),
    F.col("is_auto_renew").cast("int").alias("auto_renew"),
    F.col("is_cancel").cast("int").alias("cancel"),
)
# Check that the intended history/future windows are represented before fitting.
coverage = transactions.agg(
    F.min("event_date").alias("first"), F.max("event_date").alias("last"),
    F.sum(F.col("event_date").isNull().cast("long")).alias("invalid_date_rows"),
).first()
if coverage["first"] is None or coverage["first"] > HISTORY_START or coverage["last"] < date(2017, 3, 31):
    raise ValueError(f"Transaction date coverage is incomplete: {coverage.asDict()}")
if coverage["invalid_date_rows"]:
    raise ValueError(f"Unusable transaction dates: {coverage['invalid_date_rows']}")

source = transactions.where(
    (F.col("event_date") >= F.lit(HISTORY_START)) & (F.col("event_date") < F.lit(LEAKY_END))
).join(cohort.select("msno"), "msno", "left_semi")


def summarize_features(frame, end):
    return frame.where(F.col("event_date") < F.lit(end)).groupBy("msno").agg(
        F.count("*").alias("transaction_count"),
        F.sum((F.col("cancel") == 0).cast("long")).alias("non_cancellation_count"),
        F.sum((F.col("cancel") == 1).cast("long")).alias("cancellation_count"),
        F.avg("paid").alias("mean_amount_paid"),
        F.avg("plan_days").alias("mean_plan_days"),
        F.max("auto_renew").alias("any_auto_renew"),
        F.max("event_date").alias("last_source_date"),
        F.sum((F.col("event_date") >= F.lit(PREDICTION_DATE)).cast("long")).alias("future_records"),
    )


clean = summarize_features(source, PREDICTION_DATE)
leaky = summarize_features(source, LEAKY_END)


def prefix(frame, label):
    return frame.select("msno", *(F.col(name).alias(f"{label}_{name}")
                                  for name in frame.columns if name != "msno"))


# Gather the narrow, bounded scoring dataset once. Neither identifiers nor raw
# transaction histories are written to the JSON report.
matched = cohort.join(prefix(clean, "clean"), "msno", "left").join(
    prefix(leaky, "leaky"), "msno", "left"
).select(
    "split", "is_churn",
    *(F.coalesce(F.col(f"{arm}_{feature}"), F.lit(0)).alias(f"{arm}_{feature}")
      for arm in ("clean", "leaky") for feature in FEATURES),
    "clean_last_source_date", "leaky_last_source_date",
    *(F.coalesce(F.col(f"{arm}_future_records"), F.lit(0)).alias(f"{arm}_future_records")
      for arm in ("clean", "leaky")),
    F.when(F.col("clean_transaction_count").isNull(), "no_pre_cutoff_history")
     .when(F.col("clean_any_auto_renew") == 1, "observed_auto_renew").otherwise("no_observed_auto_renew")
     .alias("clean_subgroup"),
)
scoring_rows = matched.toPandas()
if len(scoring_rows) == 0:
    raise ValueError("No labeled subscribers could be scored.")

# COMMAND ----------


def fit_and_measure(train, holdout, arm):
    columns = [f"{arm}_{feature}" for feature in FEATURES]
    if any(frame["is_churn"].nunique() != 2 for frame in (train, holdout)):
        raise ValueError("Both the training sample and holdout need both churn classes.")
    model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=500, random_state=12))
    model.fit(train[columns], train["is_churn"])
    labels = holdout["is_churn"].to_numpy()
    scores = model.predict_proba(holdout[columns])[:, 1]
    alerts = scores >= ALERT_THRESHOLD
    subgroup_metrics = []
    for group in sorted(holdout["clean_subgroup"].unique()):
        members = holdout["clean_subgroup"].to_numpy() == group
        positives = members & (labels == 1)
        negatives = members & (labels == 0)
        positive_count = int(positives.sum())
        negative_count = int(negatives.sum())
        subgroup_metrics.append({
            "group": group, "members": int(members.sum()), "positive_members": positive_count,
            "recall": float(alerts[positives].mean()) if positive_count else None,
            "false_alerts_per_1000_negative_members": (
                float(1000 * alerts[negatives].mean()) if negative_count else None
            ),
        })
    return {
        "average_precision": float(average_precision_score(labels, scores)),
        "roc_auc": float(roc_auc_score(labels, scores)),
        "recall_at_threshold": float(alerts[labels == 1].mean()),
        "false_alerts_per_1000_negative_members": float(1000 * alerts[labels == 0].mean()),
        "subgroups": subgroup_metrics,
    }


def audit_arm(holdout, arm):
    future = holdout[f"{arm}_future_records"]
    contributing = holdout[f"{arm}_last_source_date"]
    observed_dates = contributing.dropna()
    after_cutoff = (future > 0)
    samples = holdout.loc[after_cutoff, [f"{arm}_last_source_date", f"{arm}_future_records"]]
    return {
        "holdout_rows_with_future_sources": int(after_cutoff.sum()),
        "future_source_records": int(future.sum()),
        "holdout_rows_without_source_history": int(contributing.isna().sum()),
        "latest_contributing_date": str(observed_dates.max()) if not observed_dates.empty else None,
        "example_date_groups": [
            {"last_source_date": str(day), "affected_subscribers": int(count)}
            for day, count in samples[f"{arm}_last_source_date"].value_counts().head(5).items()
        ],
    }


train = scoring_rows.loc[scoring_rows["split"] == "train"]
holdout = scoring_rows.loc[scoring_rows["split"] == "holdout"]
paired_results = {}
for arm in ("clean", "leaky"):
    paired_results[arm] = {"metrics": fit_and_measure(train, holdout, arm), "date_audit": audit_arm(holdout, arm)}

assert paired_results["clean"]["date_audit"]["holdout_rows_with_future_sources"] == 0
assert paired_results["leaky"]["date_audit"]["holdout_rows_with_future_sources"] > 0

report = {
    "benchmark": "kkbox-march-cohort-leakage-v1",
    "source": "WSDM KKBox Churn Prediction Challenge",
    "label_file": "train_v2.csv",
    "transaction_files": ["transactions.csv", "transactions_v2.csv"],
    "available_transaction_date_min": coverage["first"].isoformat(),
    "available_transaction_date_max": coverage["last"].isoformat(),
    "prediction_date": PREDICTION_DATE.isoformat(),
    "history_start": HISTORY_START.isoformat(),
    "leaky_end_exclusive": LEAKY_END.isoformat(),
    "split_protocol": "retrospective subscriber-disjoint cohort",
    "holdout_hash_modulus": 5,
    "training_sample_hash_modulus": 4,
    "training_sample_rows": len(train),
    "holdout_rows": len(holdout),
    "holdout_positive_rows": int(holdout["is_churn"].sum()),
    "verified_shared_subscribers": 0,
    "alert_threshold": ALERT_THRESHOLD,
    "features": FEATURES,
    "arms": paired_results,
    "average_precision_delta": (
        paired_results["leaky"]["metrics"]["average_precision"]
        - paired_results["clean"]["metrics"]["average_precision"]
    ),
}
if dbutils.widgets.get("log_mlflow") == "yes":
    import mlflow

    with mlflow.start_run(run_name="KKBox March · paired leakage audit") as active_run:
        mlflow.log_params({k: report[k] for k in (
            "benchmark", "prediction_date", "history_start", "leaky_end_exclusive",
            "split_protocol", "training_sample_rows", "holdout_rows", "alert_threshold",
        )})
        for arm, result in paired_results.items():
            mlflow.log_metrics({f"{arm}_{key}": value for key, value in result["metrics"].items()
                                if key != "subgroups"})
        mlflow.log_metric("average_precision_delta", report["average_precision_delta"])
        report["mlflow_run_id"] = active_run.info.run_id
        mlflow.log_dict(report, "kkbox-paired-evidence.json")

destination = dbutils.widgets.get("output_path").strip()
if destination:
    out = Path(destination)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf-8") as target:
        json.dump(report, target, indent=2, allow_nan=False)
        target.write("\n")
    print(f"Saved {out}")
print(json.dumps(report, indent=2, allow_nan=False))
