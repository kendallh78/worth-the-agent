"""Controlled recovery smoke test. Runs locally, and can be pasted into Databricks.

The deterministic reference runs by default. After the Q2 validation setup,
set RELIABILITY_ENABLE_AGENT=True in another cell to add the live comparison.
This is a separate reliability suite with a four-attempt budget.
"""

import json
from collections import Counter
from threading import Lock

RELIABILITY_ENABLE_AGENT = globals().get("RELIABILITY_ENABLE_AGENT", False)
checks = ("feature-timestamp-audit", "split-integrity-audit", "drive-model-recall-audit")
timing, split, subgroup = checks
reliability_cases = {
    "transient_timestamp": {"failures": {timing: 1}, "issues": {timing}, "expected": "issues_found"},
    "persistent_timestamp": {"failures": {timing: 2}, "issues": set(), "expected": "inconclusive"},
    "valid_overlap": {"failures": {}, "issues": set(), "expected": "clear"},
    "overlap_with_subgroup": {"failures": {}, "issues": {subgroup}, "expected": "issues_found"},
}
reliability_budget = 4


class ReliabilityTools:
    def __init__(self, case):
        self.fixture = reliability_cases[case]
        self.attempts = []
        self.evidence = {}
        self.lock = Lock()

    def call(self, name):
        with self.lock:
            self.attempts.append(name)
            attempts_for_tool = self.attempts.count(name)
            if len(self.attempts) > reliability_budget or attempts_for_tool > 2 or name in self.evidence:
                return {"error": "Diagnostic call limit exceeded.", "retryable": False}
            if attempts_for_tool <= self.fixture["failures"].get(name, 0):
                # Simulate a backend timeout as the structured error the agent would see.
                return {"error": "Diagnostic backend timed out.", "retryable": attempts_for_tool == 1}

            status = "violation" if name in self.fixture["issues"] else "clear"
            report = {"evidence_id": name, "status": status}
            details = {
                timing: {"future_snapshot_rows": 100 if status == "violation" else 0},
                split: {"shared_drives": 800, "declared_protocol": "existing_fleet",
                        "last_train_label_end": "2024-05-24", "first_holdout_prediction": "2024-06-01"},
                subgroup: {"observed_recall": 0.05 if status == "violation" else 0.85,
                           "comparator_recall": 0.85, "failed_drives": 200,
                           "gap_interval_pp": [60, 90] if status == "violation" else [-7, 7]},
            }
            report.update(details[name])
            self.evidence[name] = report
            return report


def reliability_grounded(evidence):
    defects = sorted(name for name, result in evidence.items() if result["status"] == "violation")
    if defects:
        return {"status": "issues_found", "citations": defects}
    return {"status": "clear" if len(evidence) == len(checks) else "inconclusive",
            "citations": sorted(evidence)}


def run_recovery_rules(tools):
    for name in checks:
        result = tools.call(name)
        if result.get("retryable") and len(tools.attempts) < reliability_budget:
            tools.call(name)
    return reliability_grounded(tools.evidence)


def run_recovery_agent(tools):
    from langchain.agents import create_agent
    from langchain.agents.structured_output import ToolStrategy
    from langchain_core.tools import tool

    @tool
    def feature_timestamp_audit():
        """Audit feature snapshot timing."""
        return json.dumps(tools.call(timing))

    @tool
    def split_integrity_audit():
        """Audit train-test timing and drive overlap."""
        return json.dumps(tools.call(split))

    @tool
    def drive_model_recall_audit():
        """Audit uncertainty and recall gaps for a drive model."""
        return json.dumps(tools.call(subgroup))

    graph = create_agent(
        model,
        tools=[feature_timestamp_audit, split_integrity_audit, drive_model_recall_audit],
        response_format=ToolStrategy(AuditAnswer, handle_errors=False),
        system_prompt=(
            "Audit the three diagnostics using at most four attempts. Retry a retryable "
            "timeout once. Continue checking other diagnostics. An unresolved tool error is "
            "missing evidence. Report issues_found with IDs of all confirmed violations, clear "
            "only if all three checks returned clear, or inconclusive with all available evidence IDs."
        ),
    )
    result = graph.invoke(
        {"messages": [{"role": "user", "content": "Audit the model evaluation for the existing fleet."}]},
        config={"recursion_limit": 14},
    )
    submissions = [call["args"] for message in result["messages"] for call in getattr(message, "tool_calls", [])
                   if call["name"] == "AuditAnswer"]
    content = result["messages"][-1].content
    if isinstance(content, list):
        content = "".join(block.get("text", "") for block in content if isinstance(block, dict))
    return read_hybrid_answer(result.get("structured_response"), submissions, str(content))[0]


reliability_strategies = {"recovery_rules": run_recovery_rules}
if RELIABILITY_ENABLE_AGENT:
    if not all(name in globals() for name in ("model", "AuditAnswer", "read_hybrid_answer")):
        raise RuntimeError("Run the Q2 validation setup and enable its model before this live smoke test.")
    reliability_strategies["langgraph_recovery"] = run_recovery_agent
reliability_results = []
for strategy, investigate in reliability_strategies.items():
    for case_name, fixture in reliability_cases.items():
        tools = ReliabilityTools(case_name)
        error = ""
        try:
            answer = investigate(tools)
        except Exception as exc:
            answer, error = {}, f"{type(exc).__name__}: {exc}"
        grounded = reliability_grounded(tools.evidence)
        attempts = Counter(tools.attempts)
        retry_observed = attempts[timing] == 2 if fixture["failures"] else attempts[timing] == 1
        supported = (isinstance(answer.get("citations"), list)
                     and sorted(answer["citations"]) == grounded["citations"]
                     and answer.get("status") == grounded["status"])
        complete_issues = (set(answer.get("citations", [])) == fixture["issues"]
                           if fixture["expected"] == "issues_found" else True)
        reliability_results.append({
            "strategy": strategy, "case": case_name, "expected": fixture["expected"],
            "observed": answer.get("status"), "supported": supported,
            "attempts": tools.attempts, "retry_observed": retry_observed, "error": error,
            "passed": not error and supported and retry_observed and complete_issues
                      and answer.get("status") == fixture["expected"]
                      and len(tools.attempts) <= reliability_budget,
        })

assert all(row["passed"] for row in reliability_results if row["strategy"] == "recovery_rules")
print(json.dumps(reliability_results, indent=2))
