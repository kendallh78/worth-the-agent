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
