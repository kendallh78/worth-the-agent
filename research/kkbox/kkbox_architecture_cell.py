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
