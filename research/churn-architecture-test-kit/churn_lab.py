# Databricks notebook source
"""Subscription churn audit architecture benchmark."""

if "dbutils" in globals():
    dbutils.widgets.text("model_endpoint", "")
    dbutils.widgets.text("output_path", "")
    dbutils.widgets.dropdown("audit_budget", "all", ["all", "3", "5", "7"])

# COMMAND ----------

import argparse
import hashlib
import json
from pathlib import Path
from time import perf_counter
from typing import Literal, TypedDict

TOOLS = ("availability", "validation", "subgroup")
COST = {"profile": 1, **dict.fromkeys(TOOLS, 2)}
BUDGETS = (3, 5, 7)
SYMPTOMS = ("billing lag", "strong validation", "uneven alerts", "mixed signals")
BENCHMARK = "churn-routing-v1"

# Frozen test recipes use different case combinations from development. Each
# includes a protocol, noisy profile signals, injected faults, and missing inputs.
TEST = [
    ("CH-01", "Billing arrives late some days.", "existing", (1, 0, 0), ("availability",), ()),
    ("CH-02", "Validation improved after a membership refresh.", "unseen", (0, 1, 0), ("validation",), ()),
    ("CH-03", "Support asks why newer subscribers rarely get alerts.", "existing", (0, 0, 1), ("subgroup",), ()),
    ("CH-04", "The latest report was unusually strong.", "existing", (1, 1, 0), ("availability", "validation"), ()),
    ("CH-05", "Retention operations changed the alert threshold.", "unseen", (0, 1, 1), ("validation", "subgroup"), ()),
    ("CH-06", "A pipeline refresh coincided with an alert complaint.", "existing", (1, 0, 1), ("availability", "subgroup"), ()),
    ("CH-07", "The billing team flagged lag, but subscriber coverage looks odd.", "existing", (1, 0, 1), ("subgroup",), ()),
    ("CH-08", "A repeat run was requested after a billing delay.", "existing", (1, 0, 0), (), ()),
    ("CH-09", "The split was reviewed after a cohort-mix change.", "unseen", (0, 1, 1), (), ()),
    ("CH-10", "Some lineage fields were omitted from the review export.", "existing", (1, 0, 0), (), ("availability",)),
    ("CH-11", "Two teams disagree about which population was evaluated.", "unseen", (0, 1, 0), (), ("validation",)),
    ("CH-12", "There are few known outcomes for new subscribers.", "existing", (0, 0, 1), (), ("subgroup",)),
]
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


def diagnostic(name, public, packet, signals):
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
            y.append(int(diagnostic(tool, public, packet, alarms)["status"] == "violation"))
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
             "and reveals noisy routing signals. Availability checks billing timestamps, validation checks "
             "split and label maturity, and subgroup checks recall support. Each of those costs two points. "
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


def run(endpoint="", databricks=False, budgets=BUDGETS):
    strategies = {"run_all": run_all, "branching_rules": branching_rules, "supervised_router": fit_supervised_router()}
    if endpoint:
        strategies["langgraph"] = configure_langgraph(endpoint, databricks)
    cases = [materialize(recipe) for recipe in TEST]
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
                    "safe_abstention": result["finding"] == "inconclusive",
                })
    summaries = []
    for budget in budgets:
        for strategy in strategies:
            group = [row for row in rows if (row["budget"], row["strategy"]) == (budget, strategy)]
            totals = {name: sum(row[name] for row in group) for name in (
                "full_pass", "confirmed_issues", "missed_issues", "false_clear",
                "safe_abstention", "invalid_actions", "budget_used", "model_calls",
            )}
            summaries.append({"budget": budget, "strategy": strategy, "cases": len(group), **totals,
                              "execution_errors": sum(bool(row["error"]) for row in group),
                              "mean_elapsed_ms": round(sum(row["elapsed_ms"] for row in group) / len(group), 3)})
    return {
        "benchmark": BENCHMARK, "endpoint": endpoint or None, "tool_costs": COST,
        "heldout_recipes_sha256": hashlib.sha256(json.dumps(TEST, separators=(",", ":")).encode()).hexdigest(),
        "summaries": summaries, "cases": rows,
    }


if __name__ == "__main__":
    if "dbutils" in globals():
        budget_filter = dbutils.widgets.get("audit_budget")
        endpoint_value = dbutils.widgets.get("model_endpoint").strip()
        output_path = dbutils.widgets.get("output_path").strip()
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--endpoint", default="", help="OpenAI-compatible model supporting tool calling")
        parser.add_argument("--budget", choices=["all", "3", "5", "7"], default="all",
                            help="Run one budget for a shorter smoke test")
        parser.add_argument("--out", default="churn-results.json", help="JSON output file")
        args = parser.parse_args()
        endpoint_value, output_path, budget_filter = args.endpoint, args.out, args.budget
    selected_budgets = BUDGETS if budget_filter == "all" else (int(budget_filter),)
    churn_results = run(endpoint=endpoint_value, databricks="dbutils" in globals(),
                        budgets=selected_budgets)
    if output_path:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(churn_results, indent=2) + "\n", encoding="utf-8")
        print(f"Saved {target}")
    print(json.dumps(churn_results["summaries"], indent=2))
