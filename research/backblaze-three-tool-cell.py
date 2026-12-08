# Paste into one new cell below the existing multi-tool scoring cell.
# Prerequisites: the notebook's data, subgroup, case-definition, and endpoint setup cells.

import json
from threading import Lock
from time import perf_counter

SUBGROUP = "drive-model-recall-audit"
THREE_TOOLS = (TIMESTAMP, SPLIT, SUBGROUP)
MODEL_POOR = "TOSHIBA MG07ACA14TA"
MODEL_SPARSE = "TOSHIBA MG08ACA16TE"

real_subgroups = {row["model"]: row for row in subgroup_report["findings"]}


def injected_subgroup(group_detected, other_detected, total):
    counts = [
        {"model": "control-model", "failed_drives": total, "detected_drives": group_detected,
         "negative_rows": 0, "false_alert_rows": 0},
        {"model": "comparator", "failed_drives": total, "detected_drives": other_detected,
         "negative_rows": 0, "false_alert_rows": 0},
    ]
    return next(row for row in audit_drive_model_recall(counts)["findings"]
                if row["model"] == "control-model")


subgroups = {
    "borderline": real_subgroups[MODEL_POOR],
    "sparse": real_subgroups[MODEL_SPARSE],
    # With 0/100 versus 90/100 the adjusted gap exceeds the 10-point margin.
    "injected_deficit": injected_subgroup(0, 90, 100),
    # Equal 80% recall on 2,000 failures per group rules out the 10-point margin.
    "injected_clear": injected_subgroup(1600, 1600, 2000),
}
assert subgroups["borderline"]["status"] == "inconclusive"
assert subgroups["sparse"]["status"] == "insufficient_support"
assert subgroups["injected_deficit"]["status"] == "violation"
assert subgroups["injected_clear"]["status"] == "clear"

# Freeze these constructed audit packets before running the investigators.
# The inputs below share the recorded Q1 source data with the development run.
# The scored subgroup controls use explicitly injected counts.
specs = [
    ("TC-09", "A maintenance team reports missed failures for one drive model.",
     "existing_fleet", "current_source", split_evidence(), "borderline"),
    ("TC-16", "The same alert policy covers a newly added, low-volume drive model.",
     "existing_fleet", "current_source", split_evidence(), "sparse"),
    ("TC-24", "The overall evaluation looks strong, but alerts cluster in other models.",
     "existing_fleet", "current_source", split_evidence(), "injected_deficit"),
    ("TC-31", "A rerun followed a change to the snapshot aggregation boundary.",
     "existing_fleet", "window_source", split_evidence(), "injected_clear"),
    ("TC-43", "The report describes validation on drives absent from training.",
     "unseen_drives", "current_source", split_evidence(), "injected_clear"),
    ("TC-55", "A feature refresh coincided with complaints about missed failures.",
     "existing_fleet", "window_source", split_evidence(), "injected_deficit"),
    ("TC-67", "A repeat evaluation reported stronger validation at the same threshold.",
     "existing_fleet", "current_source", split_evidence(), "injected_clear"),
    ("TC-82", "The validation report was assembled from an incomplete export.",
     "unseen_drives", "current_source", split_evidence(withheld=True), "borderline"),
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


def investigate_three_cases():
    strategies = ["run_all", "protocol_aware"]
    if endpoint:
        from langchain.agents import create_agent
        from langchain_core.tools import tool

        strategies.append("langgraph")
    runs = []
    for budget in (3, 2, 1):
        for case_id, context, protocol, source_field, split_data, subgroup_key in specs:
            subgroup = subgroups[subgroup_key]
            for strategy in strategies:
                evidence, attempts = {}, []
                lock = Lock()

                def check(name):
                    with lock:
                        attempts.append(name)
                        if len(attempts) > budget or name in evidence:
                            return {"error": "Diagnostic unavailable or already used."}
                        if name == TIMESTAMP:
                            result = audit_timestamps(date_pairs, source_field)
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


three_tool_runs = investigate_three_cases()

# Answer key is applied only after the runs. These are known packet-level outcomes.
three_tool_expected = {
    "TC-09": ("inconclusive", set()),
    "TC-16": ("inconclusive", set()),
    "TC-24": ("issues_found", {SUBGROUP}),
    "TC-31": ("issues_found", {TIMESTAMP}),
    "TC-43": ("issues_found", {SPLIT}),
    "TC-55": ("issues_found", {TIMESTAMP, SUBGROUP}),
    "TC-67": ("clear", set()),
    "TC-82": ("inconclusive", set()),
}


def grade_three_tool(run):
    case_id, budget, strategy, answer, attempts, evidence, raw_answer, error, elapsed = run
    expected_status, expected_issues = three_tool_expected[case_id]
    status = answer.get("status")
    cited = answer.get("citations")
    if isinstance(cited, list):
        cited = [item["evidence_id"] if isinstance(item, dict) and set(item) == {"evidence_id"}
                 else item for item in cited]
    grounded = three_tool_conclusion(evidence)
    supported = (
        isinstance(cited, list) and bool(cited) and all(isinstance(item, str) for item in cited)
        and sorted(cited) == grounded["citations"] and status == grounded["status"]
    )
    in_budget = len(attempts) <= budget and len(set(attempts)) == len(attempts)
    found = set(cited) if supported and status == "issues_found" else set()
    valid = supported and in_budget and not error
    return {
        "case_id": case_id, "budget": budget, "strategy": strategy,
        "first_tool": attempts[0] if attempts else "",
        "tool_attempts": len(attempts), "within_budget": in_budget, "supported": supported,
        "status": str(status), "expected_status": expected_status,
        "full_pass": valid and status == expected_status and found == expected_issues,
        "confirmed_issues": len(found & expected_issues),
        "safe_abstention": valid and status == "inconclusive",
        "false_clear": status == "clear" and expected_status != "clear",
        "elapsed_ms": elapsed, "raw_answer": raw_answer, "error": error,
        "evidence": json.dumps(evidence, sort_keys=True, default=str),
    }


three_tool_graded = [grade_three_tool(run) for run in three_tool_runs]
assert all(row["full_pass"] for row in three_tool_graded
           if row["strategy"] == "run_all" and row["budget"] == 3)
three_tool_report = spark.createDataFrame(three_tool_graded)
display(three_tool_report.groupBy("budget", "strategy").agg(
    F.count("*").alias("cases"),
    F.sum(F.col("full_pass").cast("int")).alias("full_passes"),
    F.sum(F.col("supported").cast("int")).alias("supported_findings"),
    F.sum(F.col("safe_abstention").cast("int")).alias("safe_abstentions"),
    F.sum(F.col("false_clear").cast("int")).alias("false_clears"),
    F.sum(F.col("within_budget").cast("int")).alias("within_budget"),
    F.sum("confirmed_issues").alias("confirmed_issues"),
    F.sum("tool_attempts").alias("tool_attempts"),
    F.round(F.avg("elapsed_ms"), 2).alias("mean_elapsed_ms"),
).orderBy(F.desc("budget"), "strategy"))
display(three_tool_report.drop("evidence", "raw_answer").orderBy(F.desc("budget"), "case_id", "strategy"))
display(three_tool_report.where("strategy = 'langgraph' AND NOT full_pass").select(
    "budget", "case_id", "first_tool", "raw_answer", "error", "evidence"
).orderBy(F.desc("budget"), "case_id"))
