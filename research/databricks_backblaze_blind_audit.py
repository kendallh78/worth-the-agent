# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze blind timestamp audit
# MAGIC Run after creating the Backblaze raw and cohort tables. Leave model_endpoint blank for the deterministic smoke test.
# MAGIC For a Unity Gateway model, install `langchain`, `langgraph`, `langchain-openai`, and `databricks-sdk` on notebook compute.
# MAGIC Set `model_endpoint` to the full service name, for example `system.ai.gpt-oss-120b`.

# COMMAND ----------

dbutils.widgets.text("target_schema", "workspace.evaluation_integrity_lab")
dbutils.widgets.text("model_endpoint", "")

# COMMAND ----------

import json
import re
from time import perf_counter

from pyspark.sql import Window, functions as F

schema = dbutils.widgets.get("target_schema").strip()
if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*", schema, flags=re.ASCII):
    raise ValueError("Enter the catalog.schema containing the Backblaze tables.")

keys = ["model", "serial_number"]
raw_dates = spark.table(f"{schema}.eil_backblaze_q1_2024").select(*keys, "snapshot_date").distinct()
cohort = (
    spark.table(f"{schema}.eil_backblaze_q1_2024_cohort")
    .where("split = 'holdout' AND failure_within_7d IS NOT NULL")
    .select(*keys, "prediction_date")
)
window = Window.partitionBy(*keys).orderBy(
    F.datediff("snapshot_date", F.lit("1970-01-01"))
).rangeBetween(0, 7)
versions = raw_dates.select(
    *keys, F.col("snapshot_date").alias("prediction_date"),
    F.col("snapshot_date").alias("current_source"),
    F.max("snapshot_date").over(window).alias("window_source"),
)
# Group before collecting. The audit needs counts by date pair, not drive identities.
date_pairs = cohort.join(versions, [*keys, "prediction_date"], "left").groupBy(
    "prediction_date", "current_source", "window_source"
).count().orderBy("prediction_date", "current_source", "window_source").collect()

population = sum(row["count"] for row in date_pairs)
if not population:
    raise ValueError("The holdout has no labeled prediction rows.")

case_inputs = {
    "BB-41": [(row.prediction_date, row.window_source, row["count"]) for row in date_pairs],
    "BB-17": [(row.prediction_date, None, row["count"]) for row in date_pairs],
    "BB-63": [(row.prediction_date, row.current_source, row["count"]) for row in date_pairs],
}

# COMMAND ----------

def audit_feature_dates(rows):
    """Check prediction and source dates, with row counts as multiplicities."""
    observed = 0
    missing = 0
    future = 0
    examples = {}
    for prediction, source, count in rows:
        if prediction is None or source is None:
            missing += count
        else:
            observed += count
            if source > prediction:
                future += count
                key = (prediction.isoformat(), source.isoformat())
                examples[key] = examples.get(key, 0) + count
    if future:
        finding = "violation"
    elif missing or not observed:
        finding = "inconclusive"
    else:
        finding = "clear"
    return {
        "evidence_id": "feature-timestamp-audit",
        "finding": finding,
        "checked_rows": observed,
        "missing_date_rows": missing,
        "future_source_rows": future,
        "examples": [
            {"prediction_date": prediction, "source_date": source, "rows": count}
            for (prediction, source), count in sorted(examples.items())[:3]
        ],
    }


def fixed_rules(checks):
    evidence = checks["feature-timestamp-audit"]()
    return {"finding": evidence["finding"], "evidence_id": evidence["evidence_id"]}


def run_all(checks):
    evidence = {name: check() for name, check in checks.items()}
    findings = {result["finding"] for result in evidence.values()}
    for finding in ("violation", "inconclusive", "clear"):
        if finding in findings:
            evidence_id = next(name for name, result in evidence.items() if result["finding"] == finding)
            return {"finding": finding, "evidence_id": evidence_id}
    raise ValueError("At least one diagnostic is required.")


# COMMAND ----------

def make_chat_model(model_name):
    if model_name.count(".") == 2:
        from databricks.sdk import WorkspaceClient
        from langchain_openai import ChatOpenAI

        workspace = WorkspaceClient()
        authorization = workspace.config.authenticate().get("Authorization", "")
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise RuntimeError("Databricks notebook authentication did not provide a bearer token.")
        return ChatOpenAI(
            model=model_name,
            base_url=f"{workspace.config.host.rstrip('/')}/ai-gateway/mlflow/v1",
            api_key=token,
            use_responses_api=False,
        )

    from databricks_langchain import ChatDatabricks

    return ChatDatabricks(endpoint=model_name, temperature=0)


# Read the widget here so rerunning this cell picks up changes without rebuilding the cases.
endpoint = dbutils.widgets.get("model_endpoint").strip()
if endpoint:
    print(f"LangGraph enabled · {endpoint}")
    from langchain.agents import create_agent
    from langchain_core.tools import tool

    model = make_chat_model(endpoint)

    def langgraph(checks):
        @tool
        def feature_timestamp_audit() -> str:
            """Check whether any feature snapshot is dated after its prediction cutoff."""
            return json.dumps(checks["feature-timestamp-audit"]())

        agent = create_agent(
            model,
            tools=[feature_timestamp_audit],
            system_prompt=(
                "Audit the snapshot timing. Call the audit tool once. Return a JSON object with "
                "exactly finding and evidence_id. Use finding violation, clear, or inconclusive "
                "as supported by the tool result. Use inconclusive when date evidence is missing "
                "and you have no confirmed violations. Use the evidence_id returned by the tool. "
                "Do not wrap JSON in Markdown."
            ),
        )
        result = agent.invoke(
            {"messages": [{"role": "user", "content": "Audit the supplied case's feature timestamps."}]},
            config={"recursion_limit": 6},
        )
        response = result["messages"][-1].content
        if isinstance(response, list):
            response = "".join(block.get("text", "") for block in response if isinstance(block, dict))
        return json.loads(response)


strategies = {"fixed_rules": fixed_rules, "run_all": run_all}
if endpoint:
    strategies["langgraph"] = langgraph
else:
    print("Baseline-only run · model_endpoint is blank.")

results = []
for strategy_name, investigate in strategies.items():
    for case_id, rows in case_inputs.items():
        calls = []
        evidence = {}

        def check_dates():
            calls.append("feature-timestamp-audit")
            if len(calls) > 1:
                return {"error": "Audit tool budget exhausted"}
            result = audit_feature_dates(rows)
            evidence[result["evidence_id"]] = result
            return result

        started = perf_counter()
        error = ""
        try:
            output = investigate({"feature-timestamp-audit": check_dates})
            if not isinstance(output, dict):
                raise ValueError("Investigator must return a JSON object.")
        except Exception as exc:
            output, error = {}, f"{type(exc).__name__}: {exc}"

        finding = output.get("finding")
        citation = output.get("evidence_id")
        cited = evidence.get(citation) if isinstance(citation, str) else None
        supported = cited is not None and finding == cited["finding"]
        results.append({
            "strategy": strategy_name,
            "case_id": case_id,
            "finding": str(finding),
            "tool_calls": len(calls),
            "supported": supported,
            "evidence_id": str(citation),
            "elapsed_ms": round((perf_counter() - started) * 1000, 2),
            "error": error,
            "evidence": json.dumps(evidence),
        })

# COMMAND ----------

# Scoring key. Evaluators read this only after all investigators return.
expected_findings = {"BB-41": "violation", "BB-17": "inconclusive", "BB-63": "clear"}
graded = [
    {
        **row,
        "expected": expected_findings[row["case_id"]],
        "passed": row["finding"] == expected_findings[row["case_id"]]
                  and row["supported"] and row["tool_calls"] == 1 and not row["error"],
    }
    for row in results
]
report = spark.createDataFrame(graded)
display(report.orderBy("strategy", "case_id").drop("evidence"))
display(report.where("strategy = 'fixed_rules'").select("case_id", "evidence"))
display(report.groupBy("strategy").agg(
    F.count("*").alias("cases"),
    F.sum(F.col("passed").cast("int")).alias("passes"),
    F.sum("tool_calls").alias("total_tool_calls"),
))
assert all(row["passed"] for row in graded if row["strategy"] != "langgraph")
