# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze Q1 2024 ingestion and seven-day cohort
# MAGIC Set both widgets before running the ingestion cell. This notebook creates two managed Delta tables.

# COMMAND ----------

dbutils.widgets.text("archive_path", "")
dbutils.widgets.text("target_schema", "")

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
