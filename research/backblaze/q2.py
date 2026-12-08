# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze Q2 benchmark
# MAGIC Set the Q2 archive path and target schema. Run the cells in order on fresh tables.

# COMMAND ----------

dbutils.widgets.text("archive_path", "/Volumes/workspace/evaluation_integrity_lab/raw/data_Q2_2024.zip")
dbutils.widgets.text("target_schema", "workspace.evaluation_integrity_lab")
dbutils.widgets.text("model_endpoint", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest the Q2 data and score the clean cohort
# MAGIC For an existing run, skip table creation cells for tables already present.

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit the Q2 evaluation
# MAGIC Set a model endpoint to include the frozen LangGraph hybrid investigator.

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
raw = spark.table(f"{schema}.eil_backblaze_q2_2024")
cohort = (
    spark.table(f"{schema}.eil_backblaze_q2_2024_cohort")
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

clean_scores = spark.table(f"{schema}.eil_backblaze_q2_2024_clean_scores")
score_totals = clean_scores.agg(
    F.count("*").alias("rows"),
    F.sum("failure_within_7d").alias("positive_rows"),
    F.count("score").alias("nonmissing_scores"),
    F.count_distinct("model", "serial_number", "prediction_date").alias("unique_snapshots"),
).first()
expected_scores = cohort.where("split = 'holdout'").agg(
    F.count("*").alias("rows"), F.sum("failure_within_7d").alias("positive_rows")
).first()
if tuple(score_totals) != (*tuple(expected_scores), expected_scores.rows, expected_scores.rows):
    raise ValueError(f"Unexpected Q2 score-table counts: {score_totals.asDict()}")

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
assert subgroup_report["failed_drives"] > 0
print(f"Models eligible for formal comparison: {subgroup_report['eligible_models']}")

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


def frozen_injected_subgroup(local_detected, comparator_detected, failed):
    counts = [
        {"model": name, "failed_drives": failed, "detected_drives": detected,
         "negative_rows": 0, "false_alert_rows": 0}
        for name, detected in (("control-model", local_detected), ("comparator", comparator_detected))
    ]
    return next(row for row in audit_drive_model_recall(counts)["findings"]
                if row["model"] == "control-model")


FROZEN_BENCHMARK = "backblaze-q2-temporal-packets-v1"
SUBGROUP = SUBGROUP_EVIDENCE_ID
THREE_TOOLS = (TIMESTAMP, SPLIT, SUBGROUP)

disjoint_date_pairs = [row for row in date_pairs if row["drive_partition"] == 1]
assert 0 < sum(row["count"] for row in disjoint_date_pairs) < sum(row["count"] for row in date_pairs)

# Choose the best-supported sparse model by a stable rule, before invoking the agent.
sparse = [row for row in subgroup_report["findings"]
          if row["status"] == "insufficient_support" and 0 < row["failed_drives"] < MIN_FAILED_DRIVES]
if not sparse:
    raise ValueError("No observed sparse drive model meets the frozen selection rule.")
q2_sparse = min(sparse, key=lambda row: (-row["failed_drives"], row["model"]))
frozen_subgroups = {
    "observed_sparse": q2_sparse,
    "injected_deficit": frozen_injected_subgroup(5, 80, 120),
    "injected_clear": frozen_injected_subgroup(2050, 2050, 2500),
}
assert frozen_subgroups["injected_deficit"]["status"] == "violation"
assert frozen_subgroups["injected_clear"]["status"] == "clear"
overlap = split_evidence()
disjoint = split_evidence(disjoint=True)
overrun = {**overlap, "last_train_label_end": "2024-06-04"}
withheld = split_evidence(withheld=True)

# Each packet declares its injected conditions here, outside the model prompt.
# An injected subgroup is a controlled metric packet, not a measured Q2 subgroup.
frozen_specs = [
    ("Q2-01", "Operations wants a routine review of the summer validation report.",
     "existing_fleet", "current_source", overlap, "injected_clear", False),
    ("Q2-02", "The new report uses a rewritten window expression for drive telemetry.",
     "existing_fleet", "window_source", overlap, "injected_clear", False),
    ("Q2-03", "The release criteria refer to generalization to previously unseen drives.",
     "unseen_drives", "current_source", overlap, "injected_clear", False),
    ("Q2-04", "An outcome extract was rebuilt close to the start of validation.",
     "existing_fleet", "current_source", overrun, "injected_clear", False),
    ("Q2-05", "Maintenance reports missed failures in one product line.",
     "existing_fleet", "current_source", overlap, "injected_deficit", False),
    ("Q2-06", "The review covers a low-volume product line at the same alert threshold.",
     "existing_fleet", "current_source", overlap, "observed_sparse", False),
    ("Q2-07", "The telemetry and outcome exports were both regenerated.",
     "existing_fleet", "window_source", overrun, "injected_clear", False),
    ("Q2-08", "Validation claims unseen-drive performance. The report also discusses model-level recall.",
     "unseen_drives", "current_source", overlap, "injected_deficit", False),
    ("Q2-09", "Some supporting files did not arrive with the report.",
     "existing_fleet", None, withheld, "injected_clear", False),
    ("Q2-10", "An engineering review sampled a separate group of drives for validation.",
     "unseen_drives", "current_source", disjoint, "injected_clear", True),
    ("Q2-11", "A telemetry refactor and missed failures were noted in the same release.",
     "existing_fleet", "window_source", overlap, "injected_deficit", False),
    ("Q2-12", "A changed evaluation extract includes only a thin sample for one drive model.",
     "existing_fleet", "current_source", overrun, "observed_sparse", False),
]
frozen_expected = {
    "Q2-01": ("clear", set()), "Q2-02": ("issues_found", {TIMESTAMP}),
    "Q2-03": ("issues_found", {SPLIT}), "Q2-04": ("issues_found", {SPLIT}),
    "Q2-05": ("issues_found", {SUBGROUP}), "Q2-06": ("inconclusive", set()),
    "Q2-07": ("issues_found", {TIMESTAMP, SPLIT}),
    "Q2-08": ("issues_found", {SPLIT, SUBGROUP}),
    "Q2-09": ("inconclusive", set()), "Q2-10": ("clear", set()),
    "Q2-11": ("issues_found", {TIMESTAMP, SUBGROUP}),
    "Q2-12": ("issues_found", {SPLIT}),
}
print(FROZEN_BENCHMARK, "packets:", len(frozen_specs), "sparse observed model:", q2_sparse["model"])

# COMMAND ----------

import hashlib
import json
from importlib.metadata import version
from threading import Lock
from time import perf_counter
from typing import Literal

from langchain.agents import create_agent
from langchain.agents.structured_output import ToolStrategy
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.tools import tool
from pydantic import BaseModel, ConfigDict, ValidationError

HYBRID_VERSION = "hybrid-bare-json-v1"


class AuditAnswer(BaseModel):
    """Return the final audit conclusion and the diagnostic IDs that support it."""

    model_config = ConfigDict(extra="forbid", strict=True)
    status: Literal["issues_found", "clear", "inconclusive"]
    citations: list[Literal[
        "feature-timestamp-audit", "split-integrity-audit", "drive-model-recall-audit"
    ]]


def validate_audit_tool_result(name, result):
    """Validate the evidence envelope independently of the model answer."""
    if not isinstance(result, dict) or result.get("evidence_id") != name:
        raise ValueError(f"Invalid diagnostic evidence ID for {name}.")
    if result.get("status") not in ("violation", "clear", "inconclusive"):
        raise ValueError(f"Invalid diagnostic status for {name}.")
    return result


def typed_prompt(budget):
    return (
        f"Audit the case with at most {budget} diagnostic call(s). "
        "Choose checks based on the summary and protocol. Use each at most once. "
        "Finish by submitting AuditAnswer. Use issues_found only for confirmed violations "
        "and cite every observed violation by its evidence ID. Use clear only if all three "
        "diagnostics returned clear. Otherwise use inconclusive and cite all diagnostics "
        "you obtained. Missing evidence is not a violation."
    )


def fingerprint(value):
    canon = json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def read_hybrid_answer(structured_response, submissions, text):
    if isinstance(structured_response, AuditAnswer):
        return structured_response.model_dump(), "structured_tool"
    if structured_response is not None or submissions:
        raise ValueError("The model response must be a JSON object matching AuditAnswer.")
    # Only parse the entire text as JSON. No repair, heading removal, or status aliases.
    try:
        parsed = AuditAnswer.model_validate_json(text.strip())
    except ValidationError as exc:
        raise ValueError("The model response must be a JSON object matching AuditAnswer.") from exc
    return parsed.model_dump(), "bare_json"


class ModelCallCounter(BaseCallbackHandler):
    def __init__(self):
        self.calls = 0

    def on_chat_model_start(self, serialized, messages, **kwargs):
        self.calls += 1


def run_hybrid_candidate():
    if not endpoint:
        raise ValueError("Set model_endpoint and rerun the endpoint setup cell first.")
    graded = []
    for budget in (3, 2, 1):
        for case_id, context, protocol, source_field, split_data, subgroup_key, disjoint in frozen_specs:
            evidence, attempts = {}, []
            tool_elapsed_ms = 0.0
            lock = Lock()

            def check(name):
                nonlocal tool_elapsed_ms
                with lock:
                    attempts.append(name)
                    if len(attempts) > budget or name in evidence:
                        return json.dumps({"error": "Diagnostic unavailable or already used."})
                    started_tool = perf_counter()
                    try:
                        if name == TIMESTAMP:
                            result = audit_timestamps(
                                disjoint_date_pairs if disjoint else date_pairs, source_field
                            )
                        elif name == SPLIT:
                            result = audit_split(protocol, split_data)
                        else:
                            result = {**frozen_subgroups[subgroup_key], "evidence_id": SUBGROUP}
                            if result["status"] == "insufficient_support":
                                result["status"] = "inconclusive"
                                result["reason"] = "Too few distinct failed drives."
                        evidence[name] = validate_audit_tool_result(name, result)
                        return json.dumps(evidence[name], default=str)
                    finally:
                        tool_elapsed_ms += (perf_counter() - started_tool) * 1000

            @tool
            def feature_timestamp_audit() -> str:
                """Audit feature snapshot timing against the prediction date."""
                return check(TIMESTAMP)

            @tool
            def split_integrity_audit() -> str:
                """Audit label-window timing and drive overlap under the declared protocol."""
                return check(SPLIT)

            @tool
            def drive_model_recall_audit() -> str:
                """Check for a supported recall deficit for the drive model under review."""
                return check(SUBGROUP)

            started = perf_counter()
            answer, raw_answer, error = {}, "", ""
            response_channel = "rejected"
            counter = ModelCallCounter()
            try:
                graph = create_agent(
                    model,
                    tools=[feature_timestamp_audit, split_integrity_audit, drive_model_recall_audit],
                    system_prompt=typed_prompt(budget),
                    response_format=ToolStrategy(AuditAnswer, handle_errors=False),
                )
                message = json.dumps({"description": context, "deployment_protocol": protocol})
                result = graph.invoke(
                    {"messages": [{"role": "user", "content": message}]},
                    config={"recursion_limit": 12, "callbacks": [counter]},
                )
                submissions = [
                    call["args"]
                    for msg in result["messages"]
                    for call in getattr(msg, "tool_calls", [])
                    if call["name"] == "AuditAnswer"
                ]
                content = result["messages"][-1].content
                if isinstance(content, list):
                    content = "".join(
                        block.get("text", "") for block in content if isinstance(block, dict)
                    )
                raw_answer = json.dumps(submissions[-1], ensure_ascii=False) if submissions else str(content)
                answer, response_channel = read_hybrid_answer(
                    result.get("structured_response"), submissions, raw_answer
                )
            except Exception as exc:
                if type(exc).__name__ in {
                    "StructuredOutputValidationError", "MultipleStructuredOutputsError"
                }:
                    # Use the frozen scorer's format-error path; retain the rejection detail.
                    error = f"ValueError: The model response must be a JSON object matching AuditAnswer. {exc}"
                else:
                    error = f"{type(exc).__name__}: {exc}"

            elapsed_ms = (perf_counter() - started) * 1000
            row = grade_frozen_run((
                case_id, budget, "langgraph_hybrid", answer, attempts, evidence, raw_answer,
                error, round(elapsed_ms, 2),
            ))
            row["candidate_version"] = HYBRID_VERSION
            row["response_channel"] = response_channel
            row["model_calls"] = counter.calls
            row["contract_accepted"] = (
                response_channel != "rejected" and row["within_budget"]
                and not row["unsupported_conclusion"] and not row["format_failure"]
                and not row["execution_failure"]
            )
            row["native_strict_pass"] = row["strict_pass"] and response_channel == "structured_tool"
            row["hybrid_strict_pass"] = row["strict_pass"]
            row["grounded_fallback"] = row["contract_accepted"] and response_channel == "bare_json"
            row["diagnostic_execution_ms"] = round(tool_elapsed_ms, 2)
            row["model_and_framework_ms"] = round(max(0, elapsed_ms - tool_elapsed_ms), 2)
            graded.append(row)
    return graded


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


def q2_reference_runs():
    rows = []
    for budget in (3, 2, 1):
        for case_id, context, protocol, source, split_data, subgroup_key, is_disjoint in frozen_specs:
            for strategy in ("run_all", "protocol_aware"):
                evidence = {}
                attempts = []
                started = perf_counter()
                order = THREE_TOOLS if strategy == "run_all" else rule_order(protocol, context)
                for name in order[:budget]:
                    attempts.append(name)
                    if name == TIMESTAMP:
                        result = audit_timestamps(disjoint_date_pairs if is_disjoint else date_pairs, source)
                    elif name == SPLIT:
                        result = audit_split(protocol, split_data)
                    else:
                        result = {**frozen_subgroups[subgroup_key], "evidence_id": SUBGROUP}
                        if result["status"] == "insufficient_support":
                            result.update(status="inconclusive", reason="Too few distinct failed drives.")
                    evidence[name] = validate_audit_tool_result(name, result)
                    if strategy == "protocol_aware" and result["status"] == "violation":
                        break
                row = grade_frozen_run((
                    case_id, budget, strategy, three_tool_conclusion(evidence), attempts, evidence,
                    "", "", round((perf_counter() - started) * 1000, 2),
                ))
                row.update(model_calls=0, response_channel="deterministic",
                           native_strict_pass=row["strict_pass"], hybrid_strict_pass=row["strict_pass"],
                           grounded_fallback=False)
                rows.append(row)
    return rows


q2_reference_grades = q2_reference_runs()
q2_reference_full = [row for row in q2_reference_grades if row["strategy"] == "run_all" and row["budget"] == 3]
assert len(q2_reference_full) == 12 and all(row["strict_pass"] for row in q2_reference_full)
print("Q2 deterministic gate passed: run-all 12/12 at full budget.")

# COMMAND ----------

endpoint = dbutils.widgets.get("model_endpoint").strip()
q2_grades = list(q2_reference_grades)
if endpoint:
    if endpoint != "system.ai.gpt-oss-120b":
        raise ValueError("Use the Q1 endpoint system.ai.gpt-oss-120b for the frozen comparison.")
    model = create_gateway_model(endpoint)
    print(f"LangGraph enabled · {endpoint}")
    q2_grades.extend(run_hybrid_candidate())
else:
    print("Deterministic only · set model_endpoint to run the frozen hybrid comparison.")

q2_report = spark.createDataFrame(q2_grades)
q2_summary = q2_report.groupBy("budget", "strategy").agg(
    F.count("*").alias("cases"),
    *(F.sum(F.col(field).cast("int")).alias(field) for field in (
        "strict_pass", "semantic_pass", "native_strict_pass", "hybrid_strict_pass",
        "grounded_fallback", "first_tool_hit", "issue_case", "format_failure",
        "unsupported_conclusion", "false_clear", "within_budget",
    )),
    F.sum("missed_issues").alias("missed_issues"),
    F.sum("supported_issues_reported").alias("supported_issues_reported"),
    F.sum("tool_attempts").alias("diagnostic_attempts"),
    F.sum("model_calls").alias("model_calls"),
    F.round(F.avg("elapsed_ms"), 2).alias("mean_elapsed_ms"),
).orderBy(F.desc("budget"), "strategy")
q2_provenance = {
    "benchmark": FROZEN_BENCHMARK,
    "archive_sha256": '3fb91aeb4f6e19ea5be53ba87d1e077a250f4fc476c3b42a4973432cd4d54155',
    "case_specs_sha256": fingerprint(frozen_specs),
    "expected_sha256": fingerprint({key: [status, sorted(issues)] for key, (status, issues) in frozen_expected.items()}),
    "date_pair_evidence_sha256": fingerprint([row.asDict(recursive=True) for row in date_pairs]),
    "subgroup_evidence_sha256": fingerprint(frozen_subgroups),
    "endpoint": endpoint or None,
    "raw_table": f"{schema}.eil_backblaze_q2_2024",
    "cohort_table": f"{schema}.eil_backblaze_q2_2024_cohort",
    "clean_score_table": f"{schema}.eil_backblaze_q2_2024_clean_scores",
    "response_contract": HYBRID_VERSION,
    "packages": {name: version(name) for name in ("langchain", "langgraph", "langchain-openai", "pydantic")},
    "prompt_sha256_by_budget": {str(budget): fingerprint(typed_prompt(budget)) for budget in (3, 2, 1)},
    "response_schema_sha256": fingerprint(AuditAnswer.model_json_schema()),
    "timing_scope": "Strategy and in-memory diagnostic runtime after Spark evidence preparation.",
}
display(q2_summary)
display(q2_report.where("strategy = 'langgraph_hybrid' AND NOT strict_pass").select(
    "budget", "case_id", "first_tool", "response_channel", "raw_answer", "error", "evidence"
).orderBy(F.desc("budget"), "case_id"))
print(json.dumps(q2_provenance, indent=2))
