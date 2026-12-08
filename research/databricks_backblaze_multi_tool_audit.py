# Databricks notebook source
# MAGIC %md
# MAGIC # Backblaze multi-tool audit
# MAGIC Run after the ingestion and one-tool smoke test. Use the same notebook packages and compute.
# MAGIC Leave model_endpoint blank for the deterministic check. For Unity Gateway use system.ai.gpt-oss-120b.

# COMMAND ----------

dbutils.widgets.text("target_schema", "workspace.evaluation_integrity_lab")
dbutils.widgets.text("model_endpoint", "")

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

class AuditTools:
    def __init__(self, case, budget):
        self.case = case
        self.budget = budget
        self.calls = []
        self.evidence = {}
        self.lock = Lock()

    def call(self, tool):
        with self.lock:
            self.calls.append(tool)
            if len(self.calls) > self.budget or tool in self.evidence:
                return {"error": "Budget exhausted or repeated diagnostic."}
            if tool == TIMESTAMP:
                result = audit_timestamps(self.case["date_rows"], self.case["source_field"])
            elif tool == SPLIT:
                result = audit_split(self.case["protocol"], self.case["split_data"])
            else:
                raise ValueError(f"Unknown diagnostic {tool}")
            self.evidence[tool] = result
            return result


def conclusion(evidence):
    violations = {name for name, result in evidence.items() if result["status"] == "violation"}
    if violations:
        return {"status": "issues_found", "citations": sorted(violations)}
    if set(evidence) == set(TOOL_ORDER) and all(
        result["status"] == "clear" for result in evidence.values()
    ):
        return {"status": "clear", "citations": sorted(evidence)}
    return {"status": "inconclusive", "citations": sorted(evidence)}


def fixed_rules(tools, budget):
    # Fixed priority with early stopping on a confirmed violation.
    for name in TOOL_ORDER[:budget]:
        if tools.call(name)["status"] == "violation":
            break
    return conclusion(tools.evidence)


def run_all(tools, budget):
    for name in TOOL_ORDER[:budget]:
        tools.call(name)
    return conclusion(tools.evidence)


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

    def langgraph(tools, budget):
        @tool
        def feature_timestamp_audit() -> str:
            """Check whether any feature snapshot used information dated after prediction."""
            return json.dumps(tools.call(TIMESTAMP))

        @tool
        def split_integrity_audit() -> str:
            """Check training outcome timing and drive overlap against the declared deployment protocol."""
            return json.dumps(tools.call(SPLIT))

        agent = create_agent(
            model, tools=[feature_timestamp_audit, split_integrity_audit],
            system_prompt=(
                f"You have a budget of {budget} diagnostic calls. Select diagnostics using the case "
                "context. Call each at most once. Return only JSON with status and citations. "
                "Use issues_found when any diagnostic proves a violation; cite every confirmed "
                "violation using its evidence_id. Use clear only if both diagnostics returned clear; "
                "cite both. Otherwise use inconclusive and cite all available diagnostic results. "
                "If the budget remains and you need another diagnostic, call it before answering."
            ),
        )
        case = tools.case
        public_case = {key: case[key] for key in ("case_id", "question", "context", "protocol")}
        result = agent.invoke({"messages": [{"role": "user", "content": json.dumps(public_case)}]},
                              config={"recursion_limit": 8})
        response = result["messages"][-1].content
        if isinstance(response, list):
            response = "".join(block.get("text", "") for block in response if isinstance(block, dict))
        response = response.strip()
        if response.startswith("```") and response.endswith("```"):
            response = response.split("\n", 1)[-1][:-3].strip()
        return json.loads(response)
else:
    print("Baseline-only run · model_endpoint is blank.")

# COMMAND ----------

strategies = {"fixed_rules": fixed_rules, "run_all": run_all}
if endpoint:
    strategies["langgraph"] = langgraph

runs = []
for budget in (2, 1):
    for case in cases:
        for name, investigator in strategies.items():
            tools = AuditTools(case, budget)
            started = perf_counter()
            error = ""
            try:
                output = investigator(tools, budget)
                if not isinstance(output, dict):
                    raise ValueError("Investigator must return a JSON object.")
            except Exception as exc:
                output, error = {}, f"{type(exc).__name__}: {exc}"
            elapsed = round((perf_counter() - started) * 1000, 2)
            runs.append((budget, case["case_id"], name, output, tools.calls,
                         tools.evidence, elapsed, error))

# COMMAND ----------

# Score only after all runs. This answer key is never passed to any investigator.
expected = {
    "BT-14": ("issues_found", {TIMESTAMP}),
    "BT-23": ("issues_found", {SPLIT}),
    "BT-37": ("issues_found", {TIMESTAMP, SPLIT}),
    "BT-48": ("clear", set()),
    "BT-52": ("inconclusive", set()),
    "BT-69": ("clear", set()),
    "BT-74": ("inconclusive", set()),
}

def grade_run(run):
    budget, case_id, strategy, output, calls, evidence, elapsed, error = run
    status = output.get("status")
    cited = output.get("citations")
    citations = set(cited) if isinstance(cited, list) and all(isinstance(item, str) for item in cited) else set()
    expected_status, expected_issues = expected[case_id]
    grounded = conclusion(evidence)
    has_valid_citations = isinstance(cited, list) and len(citations) == len(cited)
    supported = (has_valid_citations and status == grounded["status"]
                 and citations == set(grounded["citations"]) and bool(citations))
    detected = citations if status == "issues_found" and supported else set()
    on_budget = len(calls) <= budget and len(set(calls)) == len(calls)
    return {
        "budget": budget, "case_id": case_id, "strategy": strategy,
        "status": str(status), "expected_status": expected_status,
        "expected_issues": ", ".join(sorted(expected_issues)),
        "supported": supported, "budget_ok": on_budget, "tool_calls": len(calls),
        "checks_attempted": ", ".join(calls), "elapsed_ms": elapsed, "error": error,
        "full_pass": supported and on_budget and not error
                     and status == expected_status and detected == expected_issues,
        "safe_abstention": supported and on_budget and not error and status == "inconclusive",
        "false_clear": status == "clear" and expected_status != "clear",
        "issues_detected": len(detected & expected_issues),
        "evidence": json.dumps(evidence, sort_keys=True),
    }


graded = [grade_run(run) for run in runs]
report = spark.createDataFrame(graded)
display(report.drop("evidence").orderBy(F.desc("budget"), "case_id", "strategy"))
display(report.groupBy("budget", "strategy").agg(
    F.count("*").alias("cases"),
    F.sum(F.col("full_pass").cast("int")).alias("full_passes"),
    F.sum(F.col("supported").cast("int")).alias("supported_findings"),
    F.sum(F.col("safe_abstention").cast("int")).alias("safe_abstentions"),
    F.sum(F.col("false_clear").cast("int")).alias("false_clears"),
    F.sum(F.col("budget_ok").cast("int")).alias("within_budget"),
    F.sum("issues_detected").alias("issues_detected"),
    F.sum("tool_calls").alias("total_tool_calls"),
    F.round(F.avg("elapsed_ms"), 2).alias("mean_elapsed_ms"),
).orderBy(F.desc("budget"), "strategy"))
display(report.select("budget", "case_id", "strategy", "evidence")
        .orderBy(F.desc("budget"), "case_id", "strategy"))
assert all(row["full_pass"] for row in graded
           if row["strategy"] == "run_all" and row["budget"] == 2)
