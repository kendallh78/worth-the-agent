# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze · clean versus future-window features
# MAGIC Run after the Backblaze ingestion notebook. This experiment retains the full labeled holdout and writes evidence to MLflow.

# COMMAND ----------

dbutils.widgets.text("target_schema", "workspace.evaluation_integrity_lab")

# COMMAND ----------

import re

import mlflow
from pyspark.sql import Window, functions as F
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

schema = dbutils.widgets.get("target_schema").strip()
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema, flags=re.ASCII):
    raise ValueError("Enter the catalog.schema containing the Backblaze tables.")

keys = ["model", "serial_number"]
smart = ["smart_5_raw", "smart_9_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]
raw = spark.table(f"{schema}.eil_backblaze_q1_2024")
cohort = spark.table(f"{schema}.eil_backblaze_q1_2024_cohort")
if raw.groupBy(*keys, "snapshot_date").count().where("count > 1").limit(1).count():
    raise ValueError("Duplicate drive-day feature rows require reconciliation before modeling.")

# Use an end-of-day snapshot for the clean condition. The deliberately flawed
# condition takes the last snapshot from today through seven days in the future.
future_window = Window.partitionBy(*keys).orderBy(
    F.datediff("snapshot_date", F.lit("1970-01-01"))
).rangeBetween(0, 7)
versions = raw.select(
    *keys, F.col("snapshot_date").alias("prediction_date"),
    F.struct(F.col("snapshot_date").alias("source_date"), *smart).alias("clean"),
    F.max(F.struct(F.col("snapshot_date").alias("source_date"), *smart)).over(future_window).alias("leaky"),
)
joined = cohort.join(versions, [*keys, "prediction_date"], "left")
if joined.where(F.col("clean.source_date").isNull()).limit(1).count():
    raise ValueError("At least one cohort row has no matching source snapshot.")
eligible = joined.where(F.col("failure_within_7d").isNotNull())

# COMMAND ----------

NEGATIVE_SAMPLE_DENOMINATOR = 100
SCORE_BINS = 100_000
ALERT_THRESHOLD = 0.01
label = "failure_within_7d"
train_sample = eligible.where(
    (F.col("split") == "train") & (
        (F.col(label) == 1) |
        (F.pmod(F.xxhash64(*keys, "prediction_date"), F.lit(NEGATIVE_SAMPLE_DENOMINATOR)) == 0)
    )
)
holdout = eligible.where(F.col("split") == "holdout")

def features(condition):
    values = [F.col(f"{condition}.{name}") for name in smart]
    return [
        F.log1p(F.greatest(value, F.lit(0))).alias(f"log_{name}")
        for name, value in zip(smart, values)
    ] + [
        (value.isNull() | (value < 0)).cast("double").alias(f"missing_{name}")
        for name, value in zip(smart, values)
    ]

def evaluate(condition):
    columns = features(condition)
    sample = train_sample.select(label, *columns).toPandas()
    y = sample.pop(label)
    weights = y.map({0: NEGATIVE_SAMPLE_DENOMINATOR, 1: 1})
    scaler = StandardScaler()
    x = scaler.fit_transform(sample, sample_weight=weights)
    classifier = LogisticRegression(max_iter=500)
    classifier.fit(x, y, sample_weight=weights)

    coefficients = classifier.coef_[0] / scaler.scale_
    intercept = float(classifier.intercept_[0] - coefficients @ scaler.mean_)
    scored = holdout.select(*keys, label, *columns)
    logit = F.lit(intercept)
    for name, coefficient in zip(sample.columns, coefficients):
        logit = logit + F.col(name) * float(coefficient)
    score = 1 / (1 + F.exp(-logit))
    # Aggregate scores before bringing them to the driver. Average precision is
    # computed on quantized score ranks and is reported as an approximation.
    bins = scored.groupBy(F.floor(score * SCORE_BINS).cast("int").alias("bucket")).agg(
        F.count("*").alias("rows"), F.sum(label).alias("positives")
    ).orderBy(F.desc("bucket")).collect()
    total_positives = sum(row.positives for row in bins)
    total_rows = sum(row.rows for row in bins)
    rows_seen = positives_seen = alert_rows = alert_positives = 0
    average_precision = 0.0
    alert_bucket = round(ALERT_THRESHOLD * SCORE_BINS)
    for row in bins:
        rows_seen += row.rows
        positives_seen += row.positives
        average_precision += row.positives / total_positives * positives_seen / rows_seen
        if row.bucket >= alert_bucket:
            alert_rows += row.rows
            alert_positives += row.positives
    return {
        "training_sample_rows": len(y),
        "holdout_rows": total_rows,
        "holdout_positive_rows": total_positives,
        "approx_average_precision": average_precision,
        "recall_at_threshold": alert_positives / total_positives,
        "false_alert_rows_per_1000_negative_rows": (
            1000 * (alert_rows - alert_positives) / (total_rows - total_positives)
        ),
    }

# COMMAND ----------

with mlflow.start_run(run_name="Backblaze paired temporal leakage comparison") as active:
    mlflow.log_params({
        "source_schema": schema,
        "negative_sample_denominator": NEGATIVE_SAMPLE_DENOMINATOR,
        "score_bins": SCORE_BINS,
        "alert_threshold": ALERT_THRESHOLD,
    })
    results = {condition: evaluate(condition) for condition in ("clean", "leaky")}
    for field in ("training_sample_rows", "holdout_rows", "holdout_positive_rows"):
        assert results["clean"][field] == results["leaky"][field]
    audit = {}
    for condition in ("clean", "leaky"):
        violations = holdout.where(F.col(f"{condition}.source_date") > F.col("prediction_date"))
        audit[condition] = {
            "future_source_rows": violations.count(),
            "examples": [
                row.asDict() for row in violations.select(
                    "model", F.col("prediction_date").cast("string").alias("prediction_date"),
                    F.col(f"{condition}.source_date").cast("string").alias("source_date"),
                ).orderBy("prediction_date", "source_date", "model").limit(5).collect()
            ],
        }
    assert audit["clean"]["future_source_rows"] == 0
    assert audit["leaky"]["future_source_rows"] > 0
    for condition, metrics in results.items():
        mlflow.log_metrics({f"{condition}_{key}": value for key, value in metrics.items()})
    mlflow.log_dict({"metrics": results, "feature_date_audit": audit}, "backblaze-comparison.json")
    print(f"MLflow run: {active.info.run_id}")

display(spark.createDataFrame([{"condition": name, **metrics} for name, metrics in results.items()]))
print(audit)
