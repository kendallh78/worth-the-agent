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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the audit packets and run offline baselines
# MAGIC Leave the architecture endpoint blank here. Use the paced cell below for the recorded five-point agent comparison.

# COMMAND ----------

# Paste into one new Python cell just below the KKBox paired-model results.
# It uses the existing report variable. No data upload or model retraining.
KKBOX_AGENT_ENDPOINT = ""  # Set to "system.ai.gpt-oss-120b" to add LangGraph.
KKBOX_BUDGETS = (3, 5, 7)  # Set to (3,) for a shorter first agent run.
KKBOX_AUDIT_OUTPUT = ""   # Optional full /Volumes/.../exports/kkbox-architecture-v1.json path.

import hashlib
import json
from pathlib import Path
from time import perf_counter
from typing import Literal, TypedDict

TOOLS = ("availability", "validation", "subgroup")
COST = {"profile": 1, **dict.fromkeys(TOOLS, 2)}
SYMPTOMS = ("billing lag", "strong validation", "uneven alerts", "mixed signals")
BENCHMARK = "kkbox-march-routing-packets-v1"
if "report" not in globals() or report.get("benchmark") != "kkbox-march-cohort-leakage-v1":
    raise RuntimeError("Run the paired KKBox results cell first, or load its saved JSON into report.")
kkbox_paired = report

# The 20-point/30-positive rule is a descriptive pilot criterion, not a
# confidence bound. The chosen groups were examined in the earlier report.
RECALL_GAP = .20
MIN_POSITIVES = 30


def observed_subgroup(target):
    groups = kkbox_paired["arms"]["clean"]["metrics"]["subgroups"]
    local = next(row for row in groups if row["group"] == target)
    others = [row for row in groups if row["group"] != target]
    local_positive = local["positive_members"]
    comparison_positive = sum(row["positive_members"] for row in others)
    comparison_detected = sum(
        round(row["positive_members"] * row["recall"]) for row in others if row["positive_members"]
    )
    if min(local_positive, comparison_positive) < MIN_POSITIVES:
        return {"status": "inconclusive", "group": target, "positive_members": local_positive,
                "comparison_positive_members": comparison_positive,
                "evidence_request": "Collect more labeled churn outcomes in the under-supported group."}
    comparator = comparison_detected / comparison_positive
    gap = comparator - local["recall"]
    return {"status": "violation" if gap >= RECALL_GAP else "clear",
            "finding_scope": "descriptive recall shortfall at the fixed threshold",
            "group": target, "positive_members": local_positive,
            "comparison_positive_members": comparison_positive,
            "recall": local["recall"], "comparison_recall": comparator,
            "recall_gap": gap, "recall_gap_margin": RECALL_GAP,
            "false_alerts_per_1000_negative_members": local["false_alerts_per_1000_negative_members"]}


def kkbox_cases():
    clean_dates = kkbox_paired["arms"]["clean"]["date_audit"]
    leaky_dates = kkbox_paired["arms"]["leaky"]["date_audit"]
    clean_split = {"shared_subscribers": kkbox_paired["verified_shared_subscribers"],
                   "declared_protocol": kkbox_paired["split_protocol"]}
    overlap_control = {**clean_split, "shared_subscribers": 200}

    low_recall = observed_subgroup("observed_auto_renew")
    recall_control = observed_subgroup("no_observed_auto_renew")
    # Refuse to relabel packets from a different model run with different effects.
    assert clean_dates["holdout_rows_with_future_sources"] == 0
    assert leaky_dates["holdout_rows_with_future_sources"] > 0
    assert clean_split["shared_subscribers"] == 0
    assert low_recall["status"] == "violation" and recall_control["status"] == "clear"

    recipes = [
        ("KB-01", "The feature window was extended during a billing refresh.",
         (1, 0, 0), leaky_dates, clean_split, recall_control, ("availability",)),
        ("KB-02", "A membership export was rebuilt before scoring.",
         (0, 1, 0), clean_dates, overlap_control, recall_control, ("validation",)),
        ("KB-03", "The headline score looks strong but retention alerts are uneven.",
         (0, 0, 1), clean_dates, clean_split, low_recall, ("subgroup",)),
        ("KB-04", "Telemetry and training membership changed for the same review.",
         (1, 1, 0), leaky_dates, overlap_control, recall_control, ("availability", "validation")),
        ("KB-05", "Operations suspects the split and alerts are concentrated in one group.",
         (0, 1, 1), clean_dates, overlap_control, low_recall, ("validation", "subgroup")),
        ("KB-06", "Billing history and alert coverage were both flagged.",
         (1, 0, 1), leaky_dates, clean_split, low_recall, ("availability", "subgroup")),
        ("KB-07", "The strongest symptom was a split change; operations also flagged uneven alerts.",
         (0, 1, 1), clean_dates, clean_split, low_recall, ("subgroup",)),
        ("KB-08", "A strong validation result prompted a routine review.",
         (0, 1, 0), clean_dates, clean_split, recall_control, ()),
        ("KB-09", "A monthly billing lag was reported during evaluation.",
         (1, 0, 0), clean_dates, clean_split, recall_control, ()),
        ("KB-10", "The audit packet omits source lineage for the billing feature.",
         (1, 0, 0), None, clean_split, recall_control, ()),
        ("KB-11", "The membership review arrived without overlap counts.",
         (0, 1, 0), clean_dates, None, recall_control, ()),
        ("KB-12", "A subgroup concern was raised without subgroup outcomes.",
         (0, 0, 1), clean_dates, clean_split, None, ()),
    ]
    cases = []
    for case_id, summary, profile, dates, split, subgroup, issues in recipes:
        headline = "mixed signals" if sum(profile) > 1 else next(
            (label for label, has_signal in zip(SYMPTOMS, profile) if has_signal), "mixed signals"
        )
        public = {"case_id": case_id, "summary": summary, "deployment": "unseen", "headline": headline}
        packet = {"availability": dates, "validation": split, "subgroup": subgroup}
        expected = {"issues": list(issues),
                    "finding": "issues_found" if issues else "inconclusive" if None in packet.values() else "clear"}
        cases.append((public, packet, list(profile), expected))
    return cases


def diagnostic(name, public, packet, signals):
    if name == "profile":
        return {"status": "orientation", "signals": signals,
                "observations": dict(zip(SYMPTOMS[:3], map(bool, signals)))}
    source = packet[name]
    if source is None:
        requests = {
            "availability": "Retrieve feature source dates and the prediction cutoff.",
            "validation": "Retrieve subscriber assignments and fit/holdout overlap counts.",
            "subgroup": "Retrieve labeled outcomes, alerts, and subgroup denominators.",
        }
        return {"status": "inconclusive", "evidence_request": requests[name]}
    if name == "availability":
        late = source["holdout_rows_with_future_sources"]
        return {**source, "status": "violation" if late else "clear",
                "prediction_cutoff": kkbox_paired["prediction_date"]}
    if name == "validation":
        overlap = public["deployment"] == "unseen" and source["shared_subscribers"] > 0
        return {**source, "status": "violation" if overlap else "clear",
                "prohibited_overlap": overlap}
    return source


DEV = [
    ("existing", (0, 0, 0), ("availability",), ()),
    ("existing", (0, 1, 0), ("validation",), ()),
    ("unseen", (1, 1, 0), ("validation",), ()),
    ("existing", (1, 1, 1), ("subgroup",), ()),
    ("existing", (0, 1, 1), ("subgroup",), ()),
    ("existing", (1, 1, 0), ("availability",), ()),
    ("unseen", (1, 0, 1), ("availability",), ()),
    ("existing", (0, 0, 0), (), ()),
    ("unseen", (0, 0, 1), (), ()),
    ("existing", (0, 1, 0), (), ("validation",)),
    ("existing", (1, 0, 1), ("availability",), ("subgroup",)),
    ("unseen", (0, 1, 1), ("validation",), ("availability",)),
]


def materialize(recipe):
    case_id, summary, protocol, signals, faults, withheld = recipe
    # Dates are days relative to a prediction date. Billing records include when
    # the source was first visible to the scoring pipeline, separate from event day.
    billing = [
        {"event_day": -3, "available_day": -2},
        {"event_day": -1, "available_day": 2 if "availability" in faults else -1},
    ]
    split = {
        "shared_subscribers": 14 if protocol == "existing" or "validation" in faults else 0,
        "training_label_end_day": 2 if "validation" in faults and protocol == "existing" else -1,
        "holdout_start_day": 0,
    }
    # Counts are actual synthetic labeled subscribers, aggregated per group.
    subgroup = {"new_churned": 90, "new_alerted": 9 if "subgroup" in faults else 60,
                "other_churned": 140, "other_alerted": 96}
    packet = {
        "availability": {"records": billing},
        "validation": split,
        "subgroup": subgroup,
    }
    for name in withheld:
        packet[name] = None
    public = {
        "case_id": case_id, "summary": summary, "deployment": protocol,
        "headline": "mixed signals" if sum(signals) > 1 else next(
            (label for label, value in zip(SYMPTOMS, signals) if value), "mixed signals"
        ),
    }
    expected = {
        "issues": list(faults),
        "finding": "issues_found" if faults else "inconclusive" if withheld else "clear",
    }
    return public, packet, list(signals), expected


def synthetic_development_diagnostic(name, public, packet, signals):
    if name == "profile":
        return {"status": "orientation", "signals": signals,
                "observations": dict(zip(SYMPTOMS[:3], map(bool, signals)))}
    source = packet[name]
    if source is None:
        requests = {
            "availability": "Retrieve the original billing event and first-availability timestamps.",
            "validation": "Retrieve split assignments and training label-window end dates.",
            "subgroup": "Collect denominator counts and alert outcomes for new subscribers.",
        }
        return {"status": "inconclusive", "evidence_request": requests[name]}
    if name == "availability":
        late = sum(row["available_day"] > 0 for row in source["records"])
        return {"status": "violation" if late else "clear", "late_feature_records": late, **source}
    if name == "validation":
        overlap = public["deployment"] == "unseen" and source["shared_subscribers"] > 0
        immature = source["training_label_end_day"] >= source["holdout_start_day"]
        return {"status": "violation" if overlap or immature else "clear",
                "prohibited_overlap": overlap, "label_window_overlap": immature, **source}
    gap = source["other_alerted"] / source["other_churned"] - source["new_alerted"] / source["new_churned"]
    enough_support = min(source["new_churned"], source["other_churned"]) >= 30
    return {"status": ("inconclusive" if not enough_support else
                       "violation" if gap >= .20 else "clear"), "recall_gap": gap, **source}


def conclude(evidence):
    resolved = {name: value for name, value in evidence.items() if name in TOOLS}
    issues = sorted(name for name, value in resolved.items() if value["status"] == "violation")
    if issues:
        return "issues_found", issues
    if len(resolved) == len(TOOLS) and all(value["status"] == "clear" for value in resolved.values()):
        return "clear", []
    return "inconclusive", []


def branching_rules(public, evidence, available):
    if "profile" in available:
        return "profile"
    alarms = evidence.get("profile", {}).get("signals", [0, 0, 0])
    def priority(tool):
        score = 2 * alarms[TOOLS.index(tool)]
        if tool == "validation" and public["deployment"] == "unseen":
            score += 1
        return score
    return max(available, key=priority, default="stop")


def run_all(public, evidence, available):
    return next((tool for tool in TOOLS if tool in available), "stop")


def fit_supervised_router():
    from sklearn.linear_model import LogisticRegression

    def features(public, alarms, tool):
        return [int(public["deployment"] == "unseen"), *alarms,
                *(int(tool == name) for name in TOOLS),
                *(alarms[index] * int(tool == name) for index, name in enumerate(TOOLS))]
    x, y = [], []
    for i, (protocol, signals, faults, withheld) in enumerate(DEV):
        public, packet, alarms, _ = materialize((f"dev-{i}", "Development fixture.", protocol, signals, faults, withheld))
        for tool in TOOLS:
            x.append(features(public, alarms, tool))
            y.append(int(synthetic_development_diagnostic(tool, public, packet, alarms)["status"] == "violation"))
    model = LogisticRegression(C=1, random_state=12).fit(x, y)

    def route(public, evidence, available):
        if "profile" in available:
            return "profile"
        alarms = evidence.get("profile", {}).get("signals", [0, 0, 0])
        return max(available, default="stop", key=lambda tool: model.predict_proba(
            [features(public, alarms, tool)]
        )[0, 1])

    return route


class RouteState(TypedDict):
    public: dict
    evidence: dict
    available: list
    remaining: int
    choice: str


def configure_langgraph(endpoint, databricks=False):
    from langchain_openai import ChatOpenAI
    from langgraph.graph import END, START, StateGraph
    from pydantic import BaseModel

    class NextCheck(BaseModel):
        """Select the most useful available diagnostic, or stop."""
        choice: Literal["profile", "availability", "validation", "subgroup", "stop"]

    if databricks:
        from databricks.sdk import WorkspaceClient
        workspace = WorkspaceClient()
        scheme, _, token = workspace.config.authenticate().get("Authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise RuntimeError("Databricks notebook authentication did not provide a bearer token.")
        model = ChatOpenAI(model=endpoint, base_url=f"{workspace.config.host.rstrip('/')}/ai-gateway/mlflow/v1",
                           api_key=token, use_responses_api=False, timeout=30, max_retries=0)
    else:
        model = ChatOpenAI(model=endpoint, use_responses_api=False, timeout=30, max_retries=0)
    planner = model.with_structured_output(NextCheck, method="function_calling")

    def choose(state):
        response = planner.invoke([
            ("system", "Select one listed diagnostic for a churn evaluation audit. Profile costs one point "
             "and reveals noisy routing signals. Availability checks transaction dates against prediction, validation checks "
             "subscriber overlap under the declared protocol, and subgroup checks recall shortfall. Each of those costs two points. "
             "Inspect uncovered plausible issues, or stop if no further diagnostic would help."),
            ("human", json.dumps(state)),
        ])
        if response is None:
            raise ValueError("The model returned no typed routing decision.")
        return {"choice": response.choice}

    graph = StateGraph(RouteState)
    graph.add_node("choose", choose)
    graph.add_edge(START, "choose")
    graph.add_edge("choose", END)
    agent = graph.compile()

    def route(public, evidence, available, remaining):
        return agent.invoke({"public": public, "evidence": evidence,
                             "available": available, "remaining": remaining})["choice"]
    return route


def investigate(public, packet, signals, policy, budget, agent=False):
    evidence, calls = {}, []
    remaining, invalid_actions, model_calls = budget, 0, 0
    error = ""
    started = perf_counter()
    while remaining > 0:
        available = [tool for tool, cost in COST.items() if cost <= remaining and tool not in evidence]
        if not available:
            break
        try:
            if agent:
                model_calls += 1
                choice = policy(public, evidence, available, remaining)
            else:
                choice = policy(public, evidence, available)
        except Exception as exc:
            error = type(exc).__name__
            break
        if choice == "stop":
            break
        if choice not in available:
            invalid_actions += 1
            break
        remaining -= COST[choice]
        calls.append(choice)
        evidence[choice] = diagnostic(choice, public, packet, signals)
    finding, issues = conclude(evidence)
    return {
        "case_id": public["case_id"], "budget": budget, "finding": finding,
        "issues": issues, "tool_calls": calls, "budget_used": budget - remaining,
        "model_calls": model_calls, "invalid_actions": invalid_actions, "error": error,
        "elapsed_ms": round((perf_counter() - started) * 1000, 3), "evidence": evidence,
        "evidence_requests": [item["evidence_request"] for item in evidence.values() if "evidence_request" in item],
    }


def run_kkbox_audit(endpoint="", budgets=KKBOX_BUDGETS):
    strategies = {"run_all": run_all, "branching_rules": branching_rules, "supervised_router": fit_supervised_router()}
    if endpoint:
        strategies["langgraph"] = configure_langgraph(endpoint, databricks=True)
    cases = kkbox_cases()
    rows = []
    for budget in budgets:
        for public, packet, profile, expected in cases:
            for strategy, policy in strategies.items():
                result = investigate(public, packet, profile, policy, budget, agent=strategy == "langgraph")
                found, wanted = set(result["issues"]), set(expected["issues"])
                rows.append({
                    **result, "strategy": strategy, "expected": expected,
                    "full_pass": not result["error"] and not result["invalid_actions"]
                                 and result["finding"] == expected["finding"] and found == wanted,
                    "confirmed_issues": len(found & wanted),
                    "missed_issues": len(wanted - found),
                    "false_clear": result["finding"] == "clear" and expected["finding"] != "clear",
                    "safe_abstention": result["finding"] == "inconclusive" and not result["error"] and not result["invalid_actions"],
                    "first_diagnostic_hit": next(
                        (tool for tool in result["tool_calls"] if tool in TOOLS), None
                    ) in wanted,
                    "issue_case": bool(wanted),
                })
    summaries = []
    for budget in budgets:
        for strategy in strategies:
            group = [row for row in rows if (row["budget"], row["strategy"]) == (budget, strategy)]
            totals = {name: sum(row[name] for row in group) for name in (
                "full_pass", "confirmed_issues", "missed_issues", "false_clear",
                "safe_abstention", "first_diagnostic_hit", "issue_case", "invalid_actions", "budget_used", "model_calls",
            )}
            summaries.append({"budget": budget, "strategy": strategy, "cases": len(group), **totals,
                              "execution_errors": sum(bool(row["error"]) for row in group),
                              "mean_elapsed_ms": round(sum(row["elapsed_ms"] for row in group) / len(group), 3)})
    return {
        "benchmark": BENCHMARK, "endpoint": endpoint or None, "tool_costs": COST,
        "case_and_evidence_sha256": hashlib.sha256(
            json.dumps(cases, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest(),
        "paired_mlflow_run_id": kkbox_paired.get("mlflow_run_id"),
        "scope": "Constructed audit packets over one retrospective KKBox cohort, with injected split and missing-evidence controls.",
        "summaries": summaries, "cases": rows,
    }


# Preflight all constructed packets against the unchanged deterministic tools.
# The model only receives public context and evidence it obtains from tools.
for public, packet, profile, expected in kkbox_cases():
    reference = {name: diagnostic(name, public, packet, profile) for name in TOOLS}
    finding, issues = conclude(reference)
    assert finding == expected["finding"] and set(issues) == set(expected["issues"]), public["case_id"]

kkbox_audit_results = run_kkbox_audit(
    endpoint=KKBOX_AGENT_ENDPOINT.strip(), budgets=KKBOX_BUDGETS
)
if 7 in KKBOX_BUDGETS:
    complete_reference = [row for row in kkbox_audit_results["cases"]
                          if row["budget"] == 7 and row["strategy"] == "run_all"]
    assert len(complete_reference) == 12 and all(row["full_pass"] for row in complete_reference)

display(spark.createDataFrame(kkbox_audit_results["summaries"]).orderBy("budget", "strategy"))
if KKBOX_AUDIT_OUTPUT:
    destination = Path(KKBOX_AUDIT_OUTPUT)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("x", encoding="utf-8") as target:
        json.dump(kkbox_audit_results, target, indent=2, allow_nan=False)
        target.write("\n")
    print(f"Saved {destination}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the paced five-point comparison
# MAGIC Set the retry endpoint and optionally an unused export path before running this cell.

# COMMAND ----------

# Paste below the KKBox architecture comparison cell and run only this cell.
# Keep the original kkbox_audit_results. This retries the five-point benchmark.

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
from time import monotonic, sleep

KKBOX_RETRY_ENDPOINT = "system.ai.gpt-oss-120b"
KKBOX_RETRY_OUTPUT = ""  # Optional new /Volumes/.../kkbox-routing-paced-v1.json path.


class DeferredByRateLimit(RuntimeError):
    """The run paused provider calls after exhausting the bounded retry policy."""


def retry_after_seconds(exc):
    headers = getattr(getattr(exc, "response", None), "headers", {})
    value = headers.get("Retry-After") or headers.get("retry-after")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())
        except (OverflowError, TypeError, ValueError):
            return None


def paced_route(route, telemetry, now=monotonic, pause=sleep):
    min_interval = 4.0
    max_retry_wait = 60.0
    last_started = None

    def call(*args):
        nonlocal last_started
        if telemetry["circuit_open"]:
            telemetry["deferred_invocations"] += 1
            raise DeferredByRateLimit("The endpoint failed the bounded retry policy.")
        for attempt, fallback in enumerate((6.0, 12.0, None)):
            if last_started is not None:
                pause(max(0.0, min_interval - (now() - last_started)))
            last_started = now()
            telemetry["provider_attempts"] += 1
            if attempt:
                telemetry["retry_attempts"] += 1
            try:
                return route(*args)
            except Exception as exc:
                rate_limited = (
                    getattr(exc, "status_code", None) == 429
                    or type(exc).__name__ in {"OpenAIRateLimitError", "RateLimitError"}
                )
                if not rate_limited:
                    raise
                telemetry["rate_limit_responses"] += 1
                requested = retry_after_seconds(exc)
                wait = max(fallback or 0.0, requested or 0.0)
                if fallback is None or wait > max_retry_wait:
                    telemetry["circuit_open"] = True
                    raise
                pause(wait)

    return call


kkbox_retry_telemetry = {
    "provider_attempts": 0, "retry_attempts": 0, "rate_limit_responses": 0,
    "deferred_invocations": 0, "circuit_open": False,
}
original_router_factory = configure_langgraph


def configured_paced_router(endpoint, databricks=False):
    return paced_route(original_router_factory(endpoint, databricks=databricks), kkbox_retry_telemetry)


# Reuse the existing frozen strategy, tools, cases, and scorer. This override
# exists only during this run, and is restored even if the run raises.
configure_langgraph = configured_paced_router
try:
    kkbox_paced_results = run_kkbox_audit(endpoint=KKBOX_RETRY_ENDPOINT, budgets=(5,))
finally:
    configure_langgraph = original_router_factory

kkbox_paced_results["execution_profile"] = {
    "name": "serial-paced-4s-v1", "minimum_start_interval_seconds": 4,
    "retry_delays_seconds": [6, 12], "max_provider_retry_after_seconds": 60,
    "timing_scope": "Includes pacing and retry waits. Compare with unpaced latency only as separate execution profiles.",
    **kkbox_retry_telemetry,
}
display(spark.createDataFrame(kkbox_paced_results["summaries"]).orderBy("strategy"))
print(json.dumps(kkbox_paced_results["execution_profile"], indent=2))
if KKBOX_RETRY_OUTPUT:
    destination = Path(KKBOX_RETRY_OUTPUT)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("x", encoding="utf-8") as out:
        json.dump(kkbox_paced_results, out, indent=2, allow_nan=False)
        out.write("\n")
