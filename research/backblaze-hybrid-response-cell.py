# Paste below the frozen evaluation cell, after its definitions are in memory.
# This runs the frozen hybrid contract on the original cases for integration testing.

import hashlib
import json
from importlib.metadata import version
from threading import Lock
from time import perf_counter
from typing import Literal

from langchain.agents import create_agent
from langchain.agents.structured_output import ToolStrategy
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.tools import tool
from pydantic import BaseModel, ConfigDict, ValidationError

HYBRID_VERSION = "hybrid-bare-json-v1"


class AuditAnswer(BaseModel):
    """Return the final audit conclusion and the diagnostic IDs that support it."""

    model_config = ConfigDict(extra="forbid", strict=True)
    status: Literal["issues_found", "clear", "inconclusive"]
    citations: list[Literal[
        "feature-timestamp-audit", "split-integrity-audit", "drive-model-recall-audit"
    ]]


def validate_audit_tool_result(name, result):
    """Validate the evidence envelope independently of the model answer."""
    if not isinstance(result, dict) or result.get("evidence_id") != name:
        raise ValueError(f"Invalid diagnostic evidence ID for {name}.")
    if result.get("status") not in ("violation", "clear", "inconclusive"):
        raise ValueError(f"Invalid diagnostic status for {name}.")
    return result


def typed_prompt(budget):
    return (
        f"Audit the case with at most {budget} diagnostic call(s). "
        "Choose checks based on the summary and protocol. Use each at most once. "
        "Finish by submitting AuditAnswer. Use issues_found only for confirmed violations "
        "and cite every observed violation by its evidence ID. Use clear only if all three "
        "diagnostics returned clear. Otherwise use inconclusive and cite all diagnostics "
        "you obtained. Missing evidence is not a violation."
    )


def fingerprint(value):
    canon = json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def read_hybrid_answer(structured_response, submissions, text):
    if isinstance(structured_response, AuditAnswer):
        return structured_response.model_dump(), "structured_tool"
    if structured_response is not None or submissions:
        raise ValueError("The model response must be a JSON object matching AuditAnswer.")
    # Only parse the entire text as JSON. No repair, heading removal, or status aliases.
    try:
        parsed = AuditAnswer.model_validate_json(text.strip())
    except ValidationError as exc:
        raise ValueError("The model response must be a JSON object matching AuditAnswer.") from exc
    return parsed.model_dump(), "bare_json"


class ModelCallCounter(BaseCallbackHandler):
    def __init__(self):
        self.calls = 0

    def on_chat_model_start(self, serialized, messages, **kwargs):
        self.calls += 1


def run_hybrid_candidate():
    if not endpoint:
        raise ValueError("Set model_endpoint and rerun the endpoint setup cell first.")
    graded = []
    for budget in (3, 2, 1):
        for case_id, context, protocol, source_field, split_data, subgroup_key, disjoint in frozen_specs:
            evidence, attempts = {}, []
            tool_elapsed_ms = 0.0
            lock = Lock()

            def check(name):
                nonlocal tool_elapsed_ms
                with lock:
                    attempts.append(name)
                    if len(attempts) > budget or name in evidence:
                        return json.dumps({"error": "Diagnostic unavailable or already used."})
                    started_tool = perf_counter()
                    try:
                        if name == TIMESTAMP:
                            result = audit_timestamps(
                                disjoint_date_pairs if disjoint else date_pairs, source_field
                            )
                        elif name == SPLIT:
                            result = audit_split(protocol, split_data)
                        else:
                            result = {**frozen_subgroups[subgroup_key], "evidence_id": SUBGROUP}
                            if result["status"] == "insufficient_support":
                                result["status"] = "inconclusive"
                                result["reason"] = "Too few distinct failed drives."
                        evidence[name] = validate_audit_tool_result(name, result)
                        return json.dumps(evidence[name], default=str)
                    finally:
                        tool_elapsed_ms += (perf_counter() - started_tool) * 1000

            @tool
            def feature_timestamp_audit() -> str:
                """Audit feature snapshot timing against the prediction date."""
                return check(TIMESTAMP)

            @tool
            def split_integrity_audit() -> str:
                """Audit label-window timing and drive overlap under the declared protocol."""
                return check(SPLIT)

            @tool
            def drive_model_recall_audit() -> str:
                """Check for a supported recall deficit for the drive model under review."""
                return check(SUBGROUP)

            started = perf_counter()
            answer, raw_answer, error = {}, "", ""
            response_channel = "rejected"
            counter = ModelCallCounter()
            try:
                graph = create_agent(
                    model,
                    tools=[feature_timestamp_audit, split_integrity_audit, drive_model_recall_audit],
                    system_prompt=typed_prompt(budget),
                    response_format=ToolStrategy(AuditAnswer, handle_errors=False),
                )
                message = json.dumps({"description": context, "deployment_protocol": protocol})
                result = graph.invoke(
                    {"messages": [{"role": "user", "content": message}]},
                    config={"recursion_limit": 12, "callbacks": [counter]},
                )
                submissions = [
                    call["args"]
                    for msg in result["messages"]
                    for call in getattr(msg, "tool_calls", [])
                    if call["name"] == "AuditAnswer"
                ]
                content = result["messages"][-1].content
                if isinstance(content, list):
                    content = "".join(
                        block.get("text", "") for block in content if isinstance(block, dict)
                    )
                raw_answer = json.dumps(submissions[-1], ensure_ascii=False) if submissions else str(content)
                answer, response_channel = read_hybrid_answer(
                    result.get("structured_response"), submissions, raw_answer
                )
            except Exception as exc:
                if type(exc).__name__ in {
                    "StructuredOutputValidationError", "MultipleStructuredOutputsError"
                }:
                    # Use the frozen scorer's format-error path; retain the rejection detail.
                    error = f"ValueError: The model response must be a JSON object matching AuditAnswer. {exc}"
                else:
                    error = f"{type(exc).__name__}: {exc}"

            elapsed_ms = (perf_counter() - started) * 1000
            row = grade_frozen_run((
                case_id, budget, "langgraph_hybrid", answer, attempts, evidence, raw_answer,
                error, round(elapsed_ms, 2),
            ))
            row["candidate_version"] = HYBRID_VERSION
            row["response_channel"] = response_channel
            row["model_calls"] = counter.calls
            row["contract_accepted"] = (
                response_channel != "rejected" and row["within_budget"]
                and not row["unsupported_conclusion"] and not row["format_failure"]
                and not row["execution_failure"]
            )
            row["native_strict_pass"] = row["strict_pass"] and response_channel == "structured_tool"
            row["hybrid_strict_pass"] = row["strict_pass"]
            row["grounded_fallback"] = row["contract_accepted"] and response_channel == "bare_json"
            row["diagnostic_execution_ms"] = round(tool_elapsed_ms, 2)
            row["model_and_framework_ms"] = round(max(0, elapsed_ms - tool_elapsed_ms), 2)
            graded.append(row)
    return graded


# Ensure the frozen Q1 case and budget pairs are available before making model calls.
baseline = [row for row in frozen_grades if row["strategy"] == "langgraph"]
expected_pairs = {(row["budget"], row["case_id"]) for row in baseline}
assert len(baseline) == len(expected_pairs) == 30, "The original candidate comparison needs 30 baseline rows."

hybrid_grades = run_hybrid_candidate()
hybrid_report = spark.createDataFrame(hybrid_grades)
hybrid_provenance = {
    "benchmark": FROZEN_BENCHMARK,
    "candidate": HYBRID_VERSION,
    "endpoint": endpoint,
    "packages": {name: version(name) for name in ("langchain", "langgraph", "langchain-openai", "pydantic")},
    "case_specs_sha256": fingerprint(frozen_specs),
    "date_pair_evidence_sha256": fingerprint([row.asDict(recursive=True) for row in date_pairs]),
    "subgroup_evidence_sha256": fingerprint(frozen_subgroups),
    "prompt_sha256_by_budget": {str(budget): fingerprint(typed_prompt(budget)) for budget in (3, 2, 1)},
    "response_schema_sha256": fingerprint(AuditAnswer.model_json_schema()),
    "grader": "Existing grade_frozen_run, unchanged",
    "response_policy": "Typed submission first; whole bare JSON only when no structured submission; same schema and grounding.",
    "model_calls_scope": "LangChain chat invocations. Provider-internal retries are not counted.",
    "timing_scope": "Strategy and in-memory diagnostic runtime after Spark evidence preparation.",
}

assert {(row["budget"], row["case_id"]) for row in hybrid_grades} == expected_pairs
assert len(hybrid_grades) == len(expected_pairs)
hybrid_summary = hybrid_report.groupBy("budget").agg(
    F.count("*").alias("cases"),
    *(F.sum(F.col(field).cast("int")).alias(field) for field in (
        "native_strict_pass", "hybrid_strict_pass", "grounded_fallback",
        "format_failure", "unsupported_conclusion", "false_clear", "within_budget",
    )),
    F.sum(F.when(F.col("response_channel") == "bare_json", 1).otherwise(0)).alias("parsed_fallbacks"),
    F.sum("model_calls").alias("model_calls"),
    F.sum("tool_attempts").alias("diagnostic_attempts"),
    F.round(F.avg("elapsed_ms"), 2).alias("mean_elapsed_ms"),
).orderBy(F.desc("budget"))

display(hybrid_summary)
display(hybrid_report.select(
    "budget", "case_id", "response_channel", "contract_accepted", "native_strict_pass",
    "hybrid_strict_pass", "model_calls", "format_failure", "unsupported_conclusion",
    "raw_answer", "error", "evidence",
).orderBy(F.desc("budget"), "case_id"))
print(json.dumps(hybrid_provenance, indent=2))
