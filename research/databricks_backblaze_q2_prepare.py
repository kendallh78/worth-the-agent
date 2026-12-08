# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze Q2 2024 ingestion and seven-day cohort
# MAGIC Set both widgets before running the ingestion cell. This notebook creates two managed Delta tables.

# COMMAND ----------

dbutils.widgets.text("archive_path", "/Volumes/workspace/evaluation_integrity_lab/raw/data_Q2_2024.zip")
dbutils.widgets.text("target_schema", "workspace.evaluation_integrity_lab")

# COMMAND ----------

import hashlib
import re
import shutil
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from pyspark.sql import functions as F

archive_path = dbutils.widgets.get("archive_path").strip()
target_schema = dbutils.widgets.get("target_schema").strip()
archive = Path(archive_path)
if not archive_path.startswith("/Volumes/") or archive.name != "data_Q2_2024.zip":
    raise ValueError("Set archive_path to /Volumes/<catalog>/<schema>/<volume>/data_Q2_2024.zip.")
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", target_schema, flags=re.ASCII):
    raise ValueError("Set target_schema to a writable catalog.schema with simple identifiers.")

raw_table = f"{target_schema}.eil_backblaze_q2_2024"
cohort_table = f"{target_schema}.eil_backblaze_q2_2024_cohort"

# COMMAND ----------

if spark.catalog.tableExists(raw_table):
    raise ValueError(f"{raw_table} already exists. Use it to resume from the cohort cell.")

with archive.open("rb") as raw_archive:
    archive_sha256 = hashlib.file_digest(raw_archive, "sha256").hexdigest()
if archive_sha256 != "3fb91aeb4f6e19ea5be53ba87d1e077a250f4fc476c3b42a4973432cd4d54155":
    raise ValueError("The Q2 ZIP checksum does not match the pinned source.")

smart_columns = ("smart_5_raw", "smart_9_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw")
# Stage files on the volume so Spark workers can read them in parallel.
with TemporaryDirectory(prefix="eil_q2_stage_", dir=archive.parent) as staging:
    with ZipFile(archive) as source:
        members = {}
        for entry in source.infolist():
            path = PurePosixPath(entry.filename)
            if "__MACOSX" in path.parts or not re.fullmatch(r"2024-0[4-6]-\d{2}\.csv", path.name):
                continue
            if path.name in members:
                raise ValueError(f"Duplicate daily file: {path.name}")
            members[path.name] = entry
        if len(members) != 91:
            raise ValueError(f"Expected 91 daily files, found {len(members)}.")
        for name, entry in members.items():
            with source.open(entry) as incoming, open(Path(staging) / name, "wb") as outgoing:
                shutil.copyfileobj(incoming, outgoing, length=1024 * 1024)

    raw = (
        spark.read.option("header", True).option("mode", "FAILFAST").csv(f"{staging}/*.csv")
        .select(
            F.to_date("date", "yyyy-MM-dd").alias("snapshot_date"),
            "model", "serial_number",
            F.col("capacity_bytes").cast("long").alias("capacity_bytes"),
            F.col("failure").cast("int").alias("failure"),
            *(F.col(name).cast("long").alias(name) for name in smart_columns),
        )
    )
    raw.writeTo(raw_table).using("delta").create()

# COMMAND ----------

raw = spark.table(raw_table)
summary = raw.agg(
    F.count("*").alias("rows"), F.sum("failure").alias("failure_records"),
    F.count_distinct("snapshot_date").alias("days"),
    F.min("snapshot_date").cast("string").alias("first_day"),
    F.max("snapshot_date").cast("string").alias("last_day"),
).first()
expected = (26022269, 1230, 91, '2024-04-01', '2024-06-30')
if tuple(summary) != expected:
    raise ValueError(f"Unexpected archive totals: {summary.asDict()}")
if raw.where(
    F.col("snapshot_date").isNull() | F.col("model").isNull() | F.col("serial_number").isNull()
    | F.col("failure").isNull() | ~F.col("failure").isin(0, 1)
).limit(1).count():
    raise ValueError("Missing drive key, date, or invalid failure flag.")
display(spark.createDataFrame([summary]))

# COMMAND ----------

if spark.catalog.tableExists(cohort_table):
    raise ValueError(f"{cohort_table} already exists. Skip to the summary cell.")

raw.createOrReplaceTempView("eil_drive_daily_input")
# Group observations by drive and day so source duplicates cannot multiply cohort rows.
# Chosen fields are sufficient for labels. Feature training can inspect raw duplicates separately.
cohort = spark.sql("""
WITH daily AS (
    SELECT model, serial_number, snapshot_date, MAX(failure) AS failure
    FROM eil_drive_daily_input
    GROUP BY model, serial_number, snapshot_date
), drive_failures AS (
    SELECT model, serial_number, MIN(snapshot_date) AS failure_date
    FROM daily
    WHERE failure = 1
    GROUP BY model, serial_number
), candidates AS (
    SELECT model, serial_number, snapshot_date AS prediction_date,
           DATE_ADD(snapshot_date, 7) AS horizon_end,
           CASE WHEN snapshot_date <= DATE '2024-05-24' THEN 'train' ELSE 'holdout' END AS split
    FROM daily
    WHERE failure = 0
      AND (snapshot_date <= DATE '2024-05-24'
           OR snapshot_date BETWEEN DATE '2024-06-01' AND DATE '2024-06-23')
)
SELECT c.*,
       CASE
           WHEN f.failure_date <= c.horizon_end THEN 1
           WHEN followup.snapshot_date IS NOT NULL THEN 0
       END AS failure_within_7d,
       CASE
           WHEN f.failure_date <= c.horizon_end THEN 'observed_failure'
           WHEN followup.snapshot_date IS NOT NULL THEN 'observed_through_horizon'
           ELSE 'unknown_followup'
       END AS outcome_status
FROM candidates c
LEFT JOIN drive_failures f ON f.model = c.model AND f.serial_number = c.serial_number
LEFT JOIN daily followup ON followup.model = c.model AND followup.serial_number = c.serial_number
                       AND followup.snapshot_date = c.horizon_end
WHERE f.failure_date IS NULL OR f.failure_date > c.prediction_date
""")
cohort.writeTo(cohort_table).using("delta").create()

# COMMAND ----------

cohort = spark.table(cohort_table)
display(cohort.groupBy("split", "outcome_status").agg(
    F.count("*").alias("prediction_rows"),
    F.count_distinct("model", "serial_number").alias("distinct_drives"),
).orderBy("split", "outcome_status"))
display(cohort.groupBy("split", "model", "outcome_status").count()
        .orderBy("split", "model", "outcome_status"))
print(f"Raw table: {raw_table}\nCohort table: {cohort_table}")

# COMMAND ----------

import re

from pyspark.sql import Window, functions as F
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

schema = dbutils.widgets.get("target_schema").strip()
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema, flags=re.ASCII):
    raise ValueError("Enter the catalog.schema containing the Backblaze tables.")

keys = ["model", "serial_number"]
smart = ["smart_5_raw", "smart_9_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw"]
raw = spark.table(f"{schema}.eil_backblaze_q2_2024")
cohort = spark.table(f"{schema}.eil_backblaze_q2_2024_cohort")
clean_scores_table = f"{schema}.eil_backblaze_q2_2024_clean_scores"
if spark.catalog.tableExists(clean_scores_table):
    raise ValueError(f"{clean_scores_table} already exists. Reuse it in the Q2 audit.")

if raw.groupBy(*keys, "snapshot_date").count().where("count > 1").limit(1).count():
    raise ValueError("Duplicate drive-day feature rows require reconciliation before modeling.")

versions = raw.select(
    *keys, F.col("snapshot_date").alias("prediction_date"),
    F.struct(F.col("snapshot_date").alias("source_date"), *smart).alias("clean"),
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
    scored = holdout.select(*keys, "prediction_date", label, *columns)
    logit = F.lit(intercept)
    for name, coefficient in zip(sample.columns, coefficients):
        logit = logit + F.col(name) * float(coefficient)
    score = 1 / (1 + F.exp(-logit))
    scored.select(*keys, "prediction_date", label, score.alias("score")).writeTo(
        clean_scores_table
    ).using("delta").create()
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

q2_clean_model_metrics = evaluate("clean")
print(clean_scores_table)
print(q2_clean_model_metrics)
