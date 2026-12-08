# Paste into a new Python cell below the results you want to export.
# Run only this cell while the report variables are still in memory.

import io
import json
import math
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

EXPORT_ROOT = Path("/Volumes/workspace/evaluation_integrity_lab/raw/exports")
MAX_REPORT_ROWS = 2_000


def json_ready(value):
    if isinstance(value, dict):
        converted = {key: json_ready(item) for key, item in value.items()}
        # Preserve model output verbatim. Parse serialized audit evidence into objects.
        if isinstance(converted.get("evidence"), str):
            try:
                converted["evidence"] = json.loads(converted["evidence"])
            except json.JSONDecodeError:
                pass
        return converted
    if isinstance(value, (list, tuple)):
        return [json_ready(item) for item in value]
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def report_rows(report):
    order = [name for name in ("budget", "case_id", "strategy") if name in report.columns]
    ordered = report.orderBy(*order) if order else report
    rows = ordered.limit(MAX_REPORT_ROWS + 1).collect()
    if len(rows) > MAX_REPORT_ROWS:
        raise ValueError(f"Refusing to collect a report with more than {MAX_REPORT_ROWS:,} rows.")
    return [json_ready(row.asDict(recursive=True)) for row in rows]


def summarize_runs(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[(row.get("budget"), row["strategy"])].append(row)

    summaries = []
    for (budget, strategy), cases in groups.items():
        summary = {"strategy": strategy, "cases": len(cases)}
        if budget is not None:
            summary["budget"] = budget
        time = [row["elapsed_ms"] for row in cases if row.get("elapsed_ms") is not None]
        if time:
            summary["mean_elapsed_ms"] = round(sum(time) / len(time), 2)
        metrics = {
            "passed": "passes",
            "full_pass": "full_passes",
            "strict_pass": "strict_passes",
            "semantic_pass": "semantic_passes",
            "supported": "supported_findings",
            "safe_abstention": "safe_abstentions",
            "false_clear": "false_clears",
            "within_budget": "within_budget",
            "budget_ok": "within_budget",
            "first_tool_hit": "first_tool_hits",
            "issue_case": "issue_cases",
            "format_failure": "format_failures",
            "format_only_failure": "format_only_failures",
            "execution_failure": "execution_failures",
            "unsupported_conclusion": "unsupported_conclusions",
            "tool_calls": "total_tool_calls",
            "tool_attempts": "total_tool_attempts",
            "issues_detected": "issues_detected",
            "confirmed_issues": "confirmed_issues",
            "missed_issues": "missed_issues",
            "supported_issues_reported": "supported_issues_reported",
        }
        for field, label in metrics.items():
            if field in cases[0]:
                summary[label] = sum(int(row.get(field) or 0) for row in cases)
        summaries.append(summary)
    return sorted(summaries, key=lambda row: (-row.get("budget", 0), row["strategy"]))


def export_eil_reports(namespace):
    payloads = {}
    sources = {}
    reports = {
        "frozen_report": "frozen_evaluation",
        "three_tool_report": "three_tool_development",
    }
    earlier = namespace.get("report")
    if earlier is not None and {"case_id", "strategy"} <= set(getattr(earlier, "columns", ())):
        reports["report"] = "two_tool_development" if "budget" in earlier.columns else "blind_timestamp"
    for variable, name in reports.items():
        report = namespace.get(variable)
        if report is not None:
            rows = report_rows(report)
            for suffix, content in (("cases", rows), ("summary", summarize_runs(rows))):
                filename = f"{name}_{suffix}.json"
                payloads[filename] = content
                sources[filename] = variable

    for variable, filename in (
        ("candidate_report", "typed_candidate_cases.json"),
        ("candidate_comparison", "typed_candidate_comparison.json"),
        ("hybrid_report", "hybrid_candidate_cases.json"),
        ("hybrid_summary", "hybrid_candidate_summary.json"),
        ("q2_report", "q2_validation_cases.json"),
        ("q2_summary", "q2_validation_summary.json"),
    ):
        table = namespace.get(variable)
        if table is not None:
            payloads[filename] = report_rows(table)
            sources[filename] = variable
    for variable, filename in (
        ("candidate_provenance", "typed_candidate_provenance.json"),
        ("hybrid_provenance", "hybrid_candidate_provenance.json"),
        ("q2_provenance", "q2_validation_provenance.json"),
    ):
        provenance = namespace.get(variable)
        if isinstance(provenance, dict):
            payloads[filename] = json_ready(provenance)
            sources[filename] = variable

    subgroup = namespace.get("subgroup_report")
    if isinstance(subgroup, dict) and "findings" in subgroup:
        payloads["clean_model_subgroups.json"] = json_ready(subgroup)
        sources["clean_model_subgroups.json"] = "subgroup_report"

    paired = namespace.get("results")
    if isinstance(paired, dict) and {"clean", "leaky"} <= paired.keys():
        payloads["paired_model_comparison.json"] = json_ready({
            "metrics": paired,
            "feature_date_audit": namespace.get("audit"),
        })
        sources["paired_model_comparison.json"] = "results and audit"

    raw_summary = namespace.get("summary")
    if hasattr(raw_summary, "asDict"):
        raw_values = raw_summary.asDict(recursive=True)
        if {"rows", "failure_records", "days"} <= raw_values.keys():
            payloads["backblaze_ingestion_summary.json"] = json_ready(raw_values)
            sources["backblaze_ingestion_summary.json"] = "summary"

    if not payloads:
        raise RuntimeError("No completed Lab reports were found in this notebook session.")

    created = datetime.now(timezone.utc)
    folder = EXPORT_ROOT / f"{created:%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    manifest = {
        "created_at_utc": created.isoformat(),
        "target_schema": namespace.get("schema") or namespace.get("target_schema"),
        "model_endpoint": namespace.get("endpoint") or None,
        "benchmark": namespace.get("FROZEN_BENCHMARK"),
        "files": sources,
        "scope": "Only result variables available in this notebook session were exported.",
    }
    payloads["manifest.json"] = manifest
    serialized = {
        name: json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        for name, value in payloads.items()
    }
    folder.mkdir(parents=True, exist_ok=False)
    bundle = io.BytesIO()
    with ZipFile(bundle, "w", compression=ZIP_DEFLATED) as archive:
        for name, content in serialized.items():
            (folder / name).write_text(content, encoding="utf-8")
            archive.writestr(name, content)
    bundle_path = folder / "evaluation_integrity_lab_exports.zip"
    bundle_path.write_bytes(bundle.getvalue())

    print(f"Export folder: {folder}")
    print(f"ZIP: {bundle_path}")
    for name in payloads:
        print(f"  {name}")
    return str(bundle_path)


eil_export_zip = export_eil_reports(globals())
