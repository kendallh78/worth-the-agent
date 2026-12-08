# Databricks notebook source
import re

import mlflow

from leakage_experiment import EVENT_COLUMNS, SNAPSHOT_COLUMNS, generate_fixture, run

dbutils.widgets.text("target_schema", "")
target_schema = dbutils.widgets.get("target_schema")
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", target_schema, flags=re.ASCII):
    raise ValueError("Set target_schema to an existing writable Unity Catalog catalog.schema.")

snapshots, events = generate_fixture()
with mlflow.start_run(run_name="Temporal target leakage pilot") as active_run:
    suffix = active_run.info.run_id
    snapshot_table = f"{target_schema}.eil_snapshots_{suffix}"
    event_table = f"{target_schema}.eil_events_{suffix}"
    spark.createDataFrame(snapshots, SNAPSHOT_COLUMNS).write.format("delta").saveAsTable(snapshot_table)
    spark.createDataFrame(events, EVENT_COLUMNS).write.format("delta").saveAsTable(event_table)
    spark.table(snapshot_table).createOrReplaceTempView("snapshots")
    spark.table(event_table).createOrReplaceTempView("events")
    result = run(lambda sql: spark.sql(sql).collect())
    mlflow.log_params({"seed": result["seed"], "holdout_start": result["holdout_start"],
                       "snapshot_table": snapshot_table, "event_table": event_table,
                       "model": "LogisticRegression(max_iter=500)"})
    mlflow.log_metrics({"flawed_roc_auc": result["flawed"]["roc_auc"],
                        "corrected_roc_auc": result["corrected"]["roc_auc"],
                        "auc_inflation": result["auc_inflation"]})
    mlflow.log_dict(result, "leakage-evidence.json")

display(result)
