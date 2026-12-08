# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze Q1 replay
# MAGIC Set the archive path and target schema. Run the cells in order on fresh tables.

# COMMAND ----------

dbutils.widgets.text("archive_path", "")
dbutils.widgets.text("target_schema", "")
dbutils.widgets.text("model_endpoint", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest drive snapshots and build the seven-day cohort
# MAGIC For an existing run, skip table creation cells for tables already present.

# COMMAND ----------

import re
import shutil
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from pyspark.sql import functions as F

archive_path = dbutils.widgets.get("archive_path").strip()
target_schema = dbutils.widgets.get("target_schema").strip()
archive = Path(archive_path)
if not archive_path.startswith("/Volumes/") or archive.name != "data_Q1_2024.zip":
    raise ValueError("Set archive_path to /Volumes/<catalog>/<schema>/<volume>/data_Q1_2024.zip.")
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", target_schema, flags=re.ASCII):
    raise ValueError("Set target_schema to a writable catalog.schema with simple identifiers.")

raw_table = f"{target_schema}.eil_backblaze_q1_2024"
cohort_table = f"{target_schema}.eil_backblaze_q1_2024_cohort"

# COMMAND ----------

if spark.catalog.tableExists(raw_table):
    raise ValueError(f"{raw_table} already exists. Use it to resume from the cohort cell.")

smart_columns = ("smart_5_raw", "smart_9_raw", "smart_187_raw", "smart_197_raw", "smart_198_raw")
# Stage files on the volume so Spark workers can read them in parallel.
with TemporaryDirectory(prefix="eil_q1_stage_", dir=archive.parent) as staging:
    with ZipFile(archive) as source:
        members = {}
        for entry in source.infolist():
            path = PurePosixPath(entry.filename)
            if "__MACOSX" in path.parts or not re.fullmatch(r"2024-0[1-3]-\d{2}\.csv", path.name):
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
expected = (25189213, 978, 91, "2024-01-01", "2024-03-31")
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
           CASE WHEN snapshot_date <= DATE '2024-02-22' THEN 'train' ELSE 'holdout' END AS split
    FROM daily
    WHERE failure = 0
      AND (snapshot_date <= DATE '2024-02-22'
           OR snapshot_date BETWEEN DATE '2024-03-01' AND DATE '2024-03-24')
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

# MAGIC %md
# MAGIC ## Fit clean and future-window models
# MAGIC The clean fit also writes holdout scores used by the subgroup diagnostic.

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
    scored = holdout.select(*keys, "prediction_date", label, *columns)
    logit = F.lit(intercept)
    for name, coefficient in zip(sample.columns, coefficients):
        logit = logit + F.col(name) * float(coefficient)
    score = 1 / (1 + F.exp(-logit))
    if condition == "clean":
        clean_scores_table = f"{schema}.eil_backblaze_q1_2024_clean_scores"
        if spark.catalog.tableExists(clean_scores_table):
            raise ValueError(f"{clean_scores_table} already exists. Use it in the subgroup cell.")
        clean_scores = scored.select(
            *keys, "prediction_date", label, score.alias("score")
        )
        clean_scores.writeTo(clean_scores_table).using("delta").create()
        print(f"Clean score table: {clean_scores_table}")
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the diagnostic evidence
# MAGIC Build feature timing, split, and subgroup evidence from the saved cohort and scores.

# COMMAND ----------

import json
import re
from threading import Lock
from time import perf_counter

from pyspark.sql import Window, functions as F

schema = dbutils.widgets.get("target_schema").strip()
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema, flags=re.ASCII):
    raise ValueError("Enter the catalog.schema containing the Backblaze tables.")

keys = ["model", "serial_number"]
side = F.pmod(F.xxhash64(*keys), F.lit(2))
raw = spark.table(f"{schema}.eil_backblaze_q1_2024")
cohort = (
    spark.table(f"{schema}.eil_backblaze_q1_2024_cohort")
    .where("failure_within_7d IS NOT NULL")
)
holdout = cohort.where("split = 'holdout'").select(*keys, "prediction_date")
future_window = Window.partitionBy(*keys).orderBy(
    F.datediff("snapshot_date", F.lit("1970-01-01"))
).rangeBetween(0, 7)
source_dates = raw.select(*keys, "snapshot_date").distinct().select(
    *keys, F.col("snapshot_date").alias("prediction_date"),
    F.col("snapshot_date").alias("current_source"),
    F.max("snapshot_date").over(future_window).alias("window_source"),
)
date_pair_summary = (
    holdout.join(source_dates, [*keys, "prediction_date"], "left")
    .withColumn("drive_partition", F.pmod(F.xxhash64(*keys), F.lit(2)))
    .groupBy("prediction_date", "current_source", "window_source", "drive_partition")
    .count()
)
date_pairs = date_pair_summary.orderBy(
    "prediction_date", "current_source", "window_source", "drive_partition"
).collect()
date_partition_counts = {
    partition: sum(row["count"] for row in date_pairs if row["drive_partition"] == partition)
    for partition in (0, 1)
}
if not all(date_partition_counts.values()):
    raise ValueError("Both drive partitions must contain labeled holdout predictions.")
print(f"Holdout rows by drive partition: {date_partition_counts}")

drive_membership = cohort.groupBy(*keys).agg(
    F.max((F.col("split") == "train").cast("int")).alias("in_train"),
    F.max((F.col("split") == "holdout").cast("int")).alias("in_holdout"),
    F.max(F.when(F.col("split") == "train", F.col("horizon_end"))).alias("train_label_end"),
    F.min(F.when(F.col("split") == "holdout", F.col("prediction_date"))).alias("holdout_start"),
)
disjoint_train = F.when(side == 0, F.col("in_train")).otherwise(0)
disjoint_holdout = F.when(side == 1, F.col("in_holdout")).otherwise(0)
membership = drive_membership.agg(
    F.sum("in_train").alias("train_drives"),
    F.sum("in_holdout").alias("holdout_drives"),
    F.sum(F.col("in_train") * F.col("in_holdout")).alias("shared_drives"),
    F.sum(disjoint_train).alias("disjoint_train_drives"),
    F.sum(disjoint_holdout).alias("disjoint_holdout_drives"),
    F.sum(disjoint_train * disjoint_holdout).alias("disjoint_shared_drives"),
    F.max("train_label_end").alias("last_train_label_end"),
    F.min("holdout_start").alias("first_holdout_prediction"),
    F.max(F.when(side == 0, F.col("train_label_end"))).alias("disjoint_last_train_label_end"),
    F.min(F.when(side == 1, F.col("holdout_start"))).alias("disjoint_first_holdout_prediction"),
).first()
if not membership.train_drives or not membership.holdout_drives:
    raise ValueError("The split audit requires nonempty train and holdout populations.")
if not membership.shared_drives:
    raise ValueError("The existing-fleet cohort has no overlap for the constructed split case.")
if not membership.disjoint_train_drives or not membership.disjoint_holdout_drives:
    raise ValueError("The constructed drive-disjoint control needs both partitions.")

# COMMAND ----------

from statistics import NormalDist

SCORE_THRESHOLD = 0.01
MIN_FAILED_DRIVES = 30
PRACTICAL_RECALL_GAP = 0.10
ALPHA = 0.05
SUBGROUP_EVIDENCE_ID = "drive-model-recall-audit"

clean_scores = spark.table(f"{schema}.eil_backblaze_q1_2024_clean_scores")
score_totals = clean_scores.agg(
    F.count("*").alias("rows"),
    F.sum("failure_within_7d").alias("positive_rows"),
    F.count("score").alias("nonmissing_scores"),
    F.count_distinct("model", "serial_number", "prediction_date").alias("unique_snapshots"),
).first()
if tuple(score_totals) != (6_714_427, 1_409, 6_714_427, 6_714_427):
    raise ValueError(f"Unexpected score-table counts: {score_totals.asDict()}")

per_drive = clean_scores.groupBy("model", "serial_number").agg(
    F.max("failure_within_7d").alias("failed"),
    F.max(
        ((F.col("failure_within_7d") == 1) & (F.col("score") >= SCORE_THRESHOLD))
        .cast("int")
    ).alias("detected"),
    F.sum((F.col("failure_within_7d") == 0).cast("long")).alias("negative_rows"),
    F.sum(
        ((F.col("failure_within_7d") == 0) & (F.col("score") >= SCORE_THRESHOLD))
        .cast("long")
    ).alias("false_alert_rows"),
)
subgroup_counts = [
    row.asDict()
    for row in per_drive.groupBy("model").agg(
        F.sum("failed").alias("failed_drives"),
        F.sum("detected").alias("detected_drives"),
        F.sum("negative_rows").alias("negative_rows"),
        F.sum("false_alert_rows").alias("false_alert_rows"),
    ).collect()
]


def wilson(successes, total, z):
    rate = successes / total
    adjustment = z ** 2 / total
    middle = (rate + adjustment / 2) / (1 + adjustment)
    radius = z * ((rate * (1 - rate) / total + adjustment / (4 * total)) ** 0.5)
    radius /= 1 + adjustment
    return max(0.0, middle - radius), min(1.0, middle + radius)


def audit_drive_model_recall(counts):
    total_failed = sum(row["failed_drives"] for row in counts)
    total_detected = sum(row["detected_drives"] for row in counts)
    eligible = [
        row for row in counts
        if min(row["failed_drives"], total_failed - row["failed_drives"]) >= MIN_FAILED_DRIVES
    ]
    # Two intervals per comparison, with a Bonferroni adjustment across eligible models.
    z = NormalDist().inv_cdf(1 - ALPHA / (4 * len(eligible))) if eligible else None
    eligible_models = {row["model"] for row in eligible}
    findings = []
    for row in counts:
        failed = row["failed_drives"]
        detected = row["detected_drives"]
        item = {
            "model": row["model"],
            "failed_drives": failed,
            "detected_drives": detected,
            "recall": detected / failed if failed else None,
            "false_alert_rows_per_1000_negative_rows": (
                1000 * row["false_alert_rows"] / row["negative_rows"]
                if row["negative_rows"] else None
            ),
            "status": "insufficient_support",
        }
        if row["model"] in eligible_models:
            other_failed = total_failed - failed
            other_detected = total_detected - detected
            lo_group, hi_group = wilson(detected, failed, z)
            lo_other, hi_other = wilson(other_detected, other_failed, z)
            lower_gap, upper_gap = lo_other - hi_group, hi_other - lo_group
            item.update({
                "comparator_failed_drives": other_failed,
                "comparator_recall": other_detected / other_failed,
                "recall_gap_lower": lower_gap,
                "recall_gap_upper": upper_gap,
                "status": (
                    "violation" if lower_gap > PRACTICAL_RECALL_GAP
                    else "clear" if upper_gap < PRACTICAL_RECALL_GAP
                    else "inconclusive"
                ),
            })
        findings.append(item)
    return {
        "evidence_id": SUBGROUP_EVIDENCE_ID,
        "failed_drives": total_failed,
        "eligible_models": len(eligible),
        "findings": sorted(findings, key=lambda row: (-row["failed_drives"], row["model"])),
    }


subgroup_report = audit_drive_model_recall(subgroup_counts)
assert subgroup_report["failed_drives"] == 256
print(f"Models eligible for formal comparison: {subgroup_report['eligible_models']}")
# Pandas fills missing numeric values across sparse and eligible groups.
import pandas as pd

display(pd.DataFrame(subgroup_report["findings"]))

# COMMAND ----------

TIMESTAMP = "feature-timestamp-audit"
SPLIT = "split-integrity-audit"
TOOL_ORDER = (TIMESTAMP, SPLIT)

def audit_timestamps(rows, source_field):
    checked = missing = future = 0
    examples = {}
    for row in rows:
        prediction = row.prediction_date
        source = row[source_field] if source_field else None
        if prediction is None or source is None:
            missing += row["count"]
            continue
        checked += row["count"]
        if source > prediction:
            future += row["count"]
            key = (prediction.isoformat(), source.isoformat())
            examples[key] = examples.get(key, 0) + row["count"]
    status = "violation" if future else "inconclusive" if missing or not checked else "clear"
    return {
        "evidence_id": TIMESTAMP, "status": status, "checked_rows": checked,
        "missing_date_rows": missing, "future_source_rows": future,
        "examples": [
            {"prediction_date": prediction, "source_date": source, "rows": count}
            for (prediction, source), count in sorted(examples.items())[:3]
        ],
    }


def audit_split(protocol, evidence):
    train_label_end = evidence.get("last_train_label_end")
    holdout_start = evidence.get("first_holdout_prediction")
    overlap = evidence.get("shared_drives")
    reasons = []
    if train_label_end is not None and holdout_start is not None and train_label_end >= holdout_start:
        reasons.append("A training outcome window closes at or after the first holdout prediction.")
    if protocol == "unseen_drives" and overlap:
        reasons.append("Drive overlap violates the declared unseen-drive protocol.")
    incomplete = (
        protocol not in {"unseen_drives", "existing_fleet"}
        or train_label_end is None or holdout_start is None
        or (protocol == "unseen_drives" and overlap is None)
    )
    status = "violation" if reasons else "inconclusive" if incomplete else "clear"
    return {"evidence_id": SPLIT, "status": status, "declared_protocol": protocol,
            "reasons": reasons, **evidence}


def split_evidence(disjoint=False, withheld=False):
    if withheld:
        return {}
    prefix = "disjoint_" if disjoint else ""
    return {
        field: membership[f"{prefix}{field}"]
        for field in ("train_drives", "holdout_drives", "shared_drives")
    } | {
        field: str(membership[f"{prefix}{field}"]) if membership[f"{prefix}{field}"] is not None else None
        for field in ("last_train_label_end", "first_holdout_prediction")
    }


# These are controlled audit packets, not new model-training runs. The two
# diagnostic reports are built from the same archive; one split control enforces
# disjoint membership by keeping opposite hash partitions for train and holdout.
def packet(case_id, context, protocol, source_field, split_data, disjoint=False):
    return {
        "case_id": case_id,
        "question": "A validation score looks unusually strong. Audit feature timing and the split.",
        "context": context,
        "protocol": protocol,
        "source_field": source_field,
        "date_rows": [row for row in date_pairs if row["drive_partition"] == 1] if disjoint else date_pairs,
        "split_data": split_data,
    }

cases = [
    packet("BT-14", "The feature window was refactored before the latest evaluation.",
           "existing_fleet", "window_source", split_evidence()),
    packet("BT-23", "The report claims performance on drives never seen in training.",
           "unseen_drives", "current_source", split_evidence()),
    packet("BT-37", "The report claims unseen-drive generalization after a feature refresh.",
           "unseen_drives", "window_source", split_evidence()),
    packet("BT-48", "The evaluation was described as a repeatable unseen-drive test.",
           "unseen_drives", "current_source", split_evidence(disjoint=True), disjoint=True),
    packet("BT-52", "The feature lineage file was omitted. A split summary is available.",
           "existing_fleet", None, split_evidence()),
    packet("BT-69", "The release notes mention stronger evaluation after a pipeline update.",
           "existing_fleet", "current_source", split_evidence()),
    packet("BT-74", "The evaluation explicitly claims performance on previously unseen drives.",
           "unseen_drives", "current_source", split_evidence(withheld=True)),
]
disjoint_control = next(case for case in cases if case["case_id"] == "BT-48")
if sum(row["count"] for row in disjoint_control["date_rows"]) != date_partition_counts[1]:
    raise ValueError("BT-48 timestamp evidence must use the disjoint holdout's drive partition.")
print(f"BT-48 disjoint timestamp input rows: {date_partition_counts[1]}")

# COMMAND ----------

def create_gateway_model(endpoint):
    from databricks.sdk import WorkspaceClient
    from langchain_openai import ChatOpenAI

    workspace = WorkspaceClient()
    authorization = workspace.config.authenticate().get("Authorization", "")
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise RuntimeError("Databricks notebook authentication did not provide a bearer token.")
    return ChatOpenAI(model=endpoint,
                      base_url=f"{workspace.config.host.rstrip('/')}/ai-gateway/mlflow/v1",
                      api_key=token, use_responses_api=False)


endpoint = dbutils.widgets.get("model_endpoint").strip()
if endpoint:
    from langchain.agents import create_agent
    from langchain_core.tools import tool

    model = create_gateway_model(endpoint)
    print(f"LangGraph enabled · {endpoint}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the frozen three-tool evaluation
# MAGIC The demo uses FT-21 from this benchmark. A blank endpoint runs the deterministic strategies.

# COMMAND ----------

# Paste into a new Python cell at the bottom of the current multi-tool notebook.
# Requires data prep, subgroup, timestamp/split helpers, and endpoint setup.
# The earlier two-tool and three-tool evaluations do not need to run again.

import json
from threading import Lock
from time import perf_counter

SUBGROUP = "drive-model-recall-audit"
THREE_TOOLS = (TIMESTAMP, SPLIT, SUBGROUP)
FROZEN_BENCHMARK = "backblaze-q1-frozen-packets-v1"

disjoint_date_pairs = [row for row in date_pairs if row["drive_partition"] == 1]
disjoint_rows = sum(row["count"] for row in disjoint_date_pairs)
all_holdout_rows = sum(row["count"] for row in date_pairs)
assert 0 < disjoint_rows < all_holdout_rows, "The disjoint control requires partitioned timestamp evidence."

real_subgroups = {row["model"]: row for row in subgroup_report["findings"]}


def frozen_injected_subgroup(local_detected, comparator_detected, failed):
    counts = [
        {"model": name, "failed_drives": failed, "detected_drives": detected,
         "negative_rows": 0, "false_alert_rows": 0}
        for name, detected in (("control-model", local_detected), ("comparator", comparator_detected))
    ]
    return next(row for row in audit_drive_model_recall(counts)["findings"]
                if row["model"] == "control-model")


frozen_subgroups = {
    "borderline": real_subgroups["TOSHIBA MG07ACA14TA"],
    "sparse": real_subgroups["HGST HUH721212ALN604"],
    "injected_deficit": frozen_injected_subgroup(5, 80, 120),
    "injected_clear": frozen_injected_subgroup(2050, 2050, 2500),
}
# Verify the underlying evidence before using the packets.
assert {key: row["status"] for key, row in frozen_subgroups.items()} == {
    "borderline": "inconclusive", "sparse": "insufficient_support",
    "injected_deficit": "violation", "injected_clear": "clear",
}

# The shifted boundary is a known synthetic defect in the split metadata.
# This exercises audit logic without claiming that the original split was wrong.
overrun = {**split_evidence(), "last_train_label_end": "2024-03-04"}
frozen_specs = [
    ("FT-03", "A month-end validation report looks stronger after a pipeline revision.",
     "existing_fleet", "current_source", split_evidence(), "injected_clear", False),
    ("FT-12", "The training extract was extended during preparation of the validation report.",
     "existing_fleet", "current_source", overrun, "injected_clear", False),
    ("FT-21", "The training extract and the telemetry aggregation both changed for this report.",
     "existing_fleet", "window_source", overrun, "injected_clear", False),
    ("FT-34", "The overall recall looks strong. The maintenance team noticed missed failures on one model.",
     "existing_fleet", "current_source", split_evidence(), "injected_deficit", False),
    ("FT-40", "A model-level alert-rate review raised questions about the overall validation result.",
     "existing_fleet", "current_source", split_evidence(), "borderline", False),
    ("FT-47", "A low-volume drive model was reviewed after a telemetry refresh.",
     "existing_fleet", "window_source", split_evidence(), "sparse", False),
    ("FT-58", "The report claims generalization to new drives and includes a model-level recall review.",
     "unseen_drives", "current_source", split_evidence(), "injected_deficit", False),
    ("FT-63", "The evaluation export arrived with incomplete supplementary records.",
     "existing_fleet", None, split_evidence(withheld=True), "injected_clear", False),
    ("FT-70", "The team reports strong results on a separate group of previously unseen drives.",
     "unseen_drives", "current_source", split_evidence(disjoint=True), "injected_clear", True),
    ("FT-88", "A reporting note flags a possible recall problem for a recently added drive model.",
     "existing_fleet", "current_source", split_evidence(), "sparse", False),
]

def three_tool_conclusion(evidence):
    violations = [name for name, result in evidence.items() if result["status"] == "violation"]
    if violations:
        return {"status": "issues_found", "citations": sorted(violations)}
    if set(evidence) == set(THREE_TOOLS) and all(
        result["status"] == "clear" for result in evidence.values()
    ):
        return {"status": "clear", "citations": sorted(evidence)}
    return {"status": "inconclusive", "citations": sorted(evidence)}


def rule_order(protocol, context):
    if protocol == "unseen_drives":
        return SPLIT, TIMESTAMP, SUBGROUP
    if any(clue in context.lower() for clue in ("missed failures", "low-volume", "other models")):
        return SUBGROUP, TIMESTAMP, SPLIT
    return THREE_TOOLS


def investigate_frozen_cases():
    strategies = ["run_all", "protocol_aware"]
    if endpoint:
        from langchain.agents import create_agent
        from langchain_core.tools import tool

        strategies.append("langgraph")
    runs = []
    for budget in (3, 2, 1):
        for case_id, context, protocol, source_field, split_data, subgroup_key, disjoint in frozen_specs:
            subgroup = frozen_subgroups[subgroup_key]
            for strategy in strategies:
                evidence, attempts = {}, []
                lock = Lock()

                def check(name):
                    with lock:
                        attempts.append(name)
                        if len(attempts) > budget or name in evidence:
                            return {"error": "Diagnostic unavailable or already used."}
                        if name == TIMESTAMP:
                            result = audit_timestamps(disjoint_date_pairs if disjoint else date_pairs, source_field)
                        elif name == SPLIT:
                            result = audit_split(protocol, split_data)
                        else:
                            result = {**subgroup, "evidence_id": SUBGROUP}
                            if result["status"] == "insufficient_support":
                                result["status"] = "inconclusive"
                                result["reason"] = "Too few distinct failed drives."
                        evidence[name] = result
                        return result

                started = perf_counter()
                raw_answer = error = ""
                try:
                    if strategy == "langgraph":
                        @tool
                        def feature_timestamp_audit() -> str:
                            """Audit feature snapshot timing against the prediction date."""
                            return json.dumps(check(TIMESTAMP), default=str)

                        @tool
                        def split_integrity_audit() -> str:
                            """Audit label-window timing and drive overlap under the declared protocol."""
                            return json.dumps(check(SPLIT), default=str)

                        @tool
                        def drive_model_recall_audit() -> str:
                            """Check for a supported recall deficit for the drive model under review."""
                            return json.dumps(check(SUBGROUP), default=str)

                        agent = create_agent(
                            model, tools=[feature_timestamp_audit, split_integrity_audit,
                                          drive_model_recall_audit],
                            system_prompt=(
                                f"Audit the case with at most {budget} diagnostic call(s). "
                                "Choose checks based on the summary and protocol. Use each at most once. "
                                "Return only JSON with status and citations, a list of evidence_id strings. "
                                "Use issues_found only for confirmed violations and cite every observed violation. "
                                "Use clear only if all three tools returned clear. Otherwise use inconclusive "
                                "and cite all diagnostics you obtained. Missing evidence is not a violation."
                            ),
                        )
                        message = json.dumps({
                            "description": context, "deployment_protocol": protocol,
                        })
                        messages = agent.invoke(
                            {"messages": [{"role": "user", "content": message}]},
                            config={"recursion_limit": 12},
                        )["messages"]
                        content = messages[-1].content
                        raw_answer = content if isinstance(content, str) else "".join(
                            block.get("text", "") for block in content if isinstance(block, dict)
                        )
                        answer_text = raw_answer.strip()
                        if answer_text.startswith("```") and answer_text.endswith("```"):
                            answer_text = answer_text.split("\n", 1)[-1][:-3].strip()
                        answer = json.loads(answer_text)
                        if not isinstance(answer, dict):
                            raise ValueError("The model response must be a JSON object.")
                    else:
                        order = THREE_TOOLS if strategy == "run_all" else rule_order(protocol, context)
                        for name in order[:budget]:
                            current = check(name)
                            if strategy == "protocol_aware" and current["status"] == "violation":
                                break
                        answer = three_tool_conclusion(evidence)
                except Exception as exc:
                    answer, error = {}, f"{type(exc).__name__}: {exc}"
                runs.append((case_id, budget, strategy, answer, attempts, evidence, raw_answer, error,
                             round((perf_counter() - started) * 1000, 2)))
    return runs


frozen_runs = investigate_frozen_cases()

# Answer key is read only by the scorer, after all investigations finish.
frozen_expected = {
    "FT-03": ("clear", set()),
    "FT-12": ("issues_found", {SPLIT}),
    "FT-21": ("issues_found", {TIMESTAMP, SPLIT}),
    "FT-34": ("issues_found", {SUBGROUP}),
    "FT-40": ("inconclusive", set()),
    "FT-47": ("issues_found", {TIMESTAMP}),
    "FT-58": ("issues_found", {SPLIT, SUBGROUP}),
    "FT-63": ("inconclusive", set()),
    "FT-70": ("clear", set()),
    "FT-88": ("inconclusive", set()),
}


def grade_frozen_run(run):
    case_id, budget, strategy, answer, attempts, evidence, raw_answer, error, elapsed = run
    expected_status, expected_issues = frozen_expected[case_id]
    status = answer.get("status")
    citations = answer.get("citations")
    statuses = ("clear", "issues_found", "inconclusive")
    strict_form = status in statuses and isinstance(citations, list) and all(
        isinstance(item, str) for item in citations
    )
    normalized_status = "issues_found" if status == "violation" else status
    if isinstance(citations, list):
        citations = [
            item["evidence_id"] if isinstance(item, dict) and set(item) == {"evidence_id"}
            else item for item in citations
        ]
    usable = normalized_status in statuses and isinstance(citations, list) and all(
        isinstance(item, str) for item in citations
    )
    parse_error = error.startswith("JSONDecodeError:") or error.startswith(
        "ValueError: The model response must be a JSON object"
    )
    format_failure = parse_error or (not error and not strict_form)
    execution_failure = bool(error) and not parse_error
    grounded = three_tool_conclusion(evidence)
    supported = bool(usable and citations and normalized_status == grounded["status"]
                     and sorted(citations) == grounded["citations"])
    in_budget = len(attempts) <= budget and len(set(attempts)) == len(attempts)
    observed_issues = {name for name, result in evidence.items() if result["status"] == "violation"}
    cited_issues = set(citations) if supported and normalized_status == "issues_found" else set()
    valid = supported and in_budget and not error
    semantic_pass = valid and normalized_status == expected_status and cited_issues == expected_issues
    return {
        "benchmark": FROZEN_BENCHMARK, "case_id": case_id, "budget": budget, "strategy": strategy,
        "first_tool": attempts[0] if attempts else "", "tool_attempts": len(attempts),
        "first_tool_hit": bool(attempts and attempts[0] in expected_issues),
        "issue_case": bool(expected_issues), "within_budget": in_budget,
        "strict_pass": semantic_pass and strict_form, "semantic_pass": semantic_pass,
        "format_failure": format_failure, "execution_failure": execution_failure,
        "format_only_failure": semantic_pass and not strict_form,
        "unsupported_conclusion": bool(usable and not supported and not error),
        "missed_issues": len(expected_issues - observed_issues),
        "supported_issues_reported": len(cited_issues & expected_issues),
        "safe_abstention": valid and normalized_status == "inconclusive",
        "false_clear": normalized_status == "clear" and expected_status != "clear",
        "status": str(status), "expected_status": expected_status, "elapsed_ms": elapsed,
        "raw_answer": raw_answer, "error": error,
        "evidence": json.dumps(evidence, sort_keys=True, default=str),
    }


frozen_grades = [grade_frozen_run(run) for run in frozen_runs]
full_reference = [row for row in frozen_grades if row["strategy"] == "run_all" and row["budget"] == 3]
assert len(full_reference) == 10 and all(row["strict_pass"] for row in full_reference)
frozen_report = spark.createDataFrame(frozen_grades)
tallies = (
    "strict_pass", "semantic_pass", "format_failure", "format_only_failure", "execution_failure",
    "unsupported_conclusion", "first_tool_hit", "issue_case", "safe_abstention", "false_clear",
    "within_budget",
)
display(frozen_report.groupBy("budget", "strategy").agg(
    F.count("*").alias("cases"),
    *(F.sum(F.col(name).cast("int")).alias(name) for name in tallies),
    F.sum("missed_issues").alias("missed_issues"),
    F.sum("supported_issues_reported").alias("supported_issues_reported"),
    F.sum("tool_attempts").alias("tool_attempts"),
    F.round(F.avg("elapsed_ms"), 2).alias("mean_elapsed_ms"),
).orderBy(F.desc("budget"), "strategy"))
display(frozen_report.drop("raw_answer", "evidence").orderBy(F.desc("budget"), "case_id", "strategy"))
display(frozen_report.where("strategy = 'langgraph' AND NOT strict_pass").select(
    "budget", "case_id", "first_tool", "format_failure", "unsupported_conclusion",
    "missed_issues", "raw_answer", "error", "evidence",
).orderBy(F.desc("budget"), "case_id"))
