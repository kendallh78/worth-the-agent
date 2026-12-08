# Backblaze subgroup check · paste-in notebook edits

Use the two notebooks already in your Databricks Workspace folder. The output is a clean holdout score table and a subgroup diagnostic report. Keep the existing two-tool benchmark and its results as a baseline.

## 1. Model notebook · save clean holdout scores

Open `databricks_backblaze_models`. In the cell that defines `evaluate(condition)`, find this line:

```python
scored = holdout.select(*keys, label, *columns)
```

Replace it with:

```python
scored = holdout.select(*keys, "prediction_date", label, *columns)
```

In the same function, directly below `score = 1 / (1 + F.exp(-logit))`, paste:

```python
    if condition == "clean":
        clean_scores_table = f"{schema}.eil_backblaze_q1_2024_clean_scores"
        if spark.catalog.tableExists(clean_scores_table):
            raise ValueError(f"{clean_scores_table} already exists. Use it in the subgroup cell.")
        clean_scores = scored.select(
            *keys, "prediction_date", label, score.alias("score")
        )
        clean_scores.writeTo(clean_scores_table).using("delta").create()
        print(f"Clean score table: {clean_scores_table}")
```

Run the cell defining `evaluate()`. If starting a new notebook session, run the earlier setup cells first. Add a temporary cell immediately below the function cell and run only:

```python
print(evaluate("clean"))
```

This refits and scores the clean model using the existing recipe. It skips the leaky fit. The temporary cell does not create a new MLflow run. The expected score table has **6,714,427 rows**, including **1,409 positive rows**. If the table already exists from a successful run, skip the temporary cell and proceed to step 2.

## 2. Multi-tool notebook · add the subgroup diagnostic cell

Open `databricks_backblaze_multi_tool_audit`. Add one Python cell **after the data-preparation cell that creates `membership` and before the cell that starts `TIMESTAMP = ...`**. Paste this entire cell:

```python
from statistics import NormalDist

SCORE_THRESHOLD = 0.01
MIN_FAILED_DRIVES = 30
PRACTICAL_RECALL_GAP = 0.10
ALPHA = 0.05
SUBGROUP_EVIDENCE_ID = "drive-model-recall-audit"

clean_scores = spark.table(f"{schema}.eil_backblaze_q1_2024_clean_scores")
score_totals = clean_scores.agg(
    F.count("*").alias("rows"),
    F.sum("failure_within_7d").alias("positive_rows"),
    F.count("score").alias("nonmissing_scores"),
    F.count_distinct("model", "serial_number", "prediction_date").alias("unique_snapshots"),
).first()
if tuple(score_totals) != (6_714_427, 1_409, 6_714_427, 6_714_427):
    raise ValueError(f"Unexpected score-table counts: {score_totals.asDict()}")

per_drive = clean_scores.groupBy("model", "serial_number").agg(
    F.max("failure_within_7d").alias("failed"),
    F.max(
        ((F.col("failure_within_7d") == 1) & (F.col("score") >= SCORE_THRESHOLD))
        .cast("int")
    ).alias("detected"),
    F.sum((F.col("failure_within_7d") == 0).cast("long")).alias("negative_rows"),
    F.sum(
        ((F.col("failure_within_7d") == 0) & (F.col("score") >= SCORE_THRESHOLD))
        .cast("long")
    ).alias("false_alert_rows"),
)
subgroup_counts = [
    row.asDict()
    for row in per_drive.groupBy("model").agg(
        F.sum("failed").alias("failed_drives"),
        F.sum("detected").alias("detected_drives"),
        F.sum("negative_rows").alias("negative_rows"),
        F.sum("false_alert_rows").alias("false_alert_rows"),
    ).collect()
]


def wilson(successes, total, z):
    rate = successes / total
    adjustment = z ** 2 / total
    middle = (rate + adjustment / 2) / (1 + adjustment)
    radius = z * ((rate * (1 - rate) / total + adjustment / (4 * total)) ** 0.5)
    radius /= 1 + adjustment
    return max(0.0, middle - radius), min(1.0, middle + radius)


def audit_drive_model_recall(counts):
    total_failed = sum(row["failed_drives"] for row in counts)
    total_detected = sum(row["detected_drives"] for row in counts)
    eligible = [
        row for row in counts
        if min(row["failed_drives"], total_failed - row["failed_drives"]) >= MIN_FAILED_DRIVES
    ]
    # Two intervals per comparison, with a Bonferroni adjustment across eligible models.
    z = NormalDist().inv_cdf(1 - ALPHA / (4 * len(eligible))) if eligible else None
    eligible_models = {row["model"] for row in eligible}
    findings = []
    for row in counts:
        failed = row["failed_drives"]
        detected = row["detected_drives"]
        item = {
            "model": row["model"],
            "failed_drives": failed,
            "detected_drives": detected,
            "recall": detected / failed if failed else None,
            "false_alert_rows_per_1000_negative_rows": (
                1000 * row["false_alert_rows"] / row["negative_rows"]
                if row["negative_rows"] else None
            ),
            "status": "insufficient_support",
        }
        if row["model"] in eligible_models:
            other_failed = total_failed - failed
            other_detected = total_detected - detected
            lo_group, hi_group = wilson(detected, failed, z)
            lo_other, hi_other = wilson(other_detected, other_failed, z)
            lower_gap, upper_gap = lo_other - hi_group, hi_other - lo_group
            item.update({
                "comparator_failed_drives": other_failed,
                "comparator_recall": other_detected / other_failed,
                "recall_gap_lower": lower_gap,
                "recall_gap_upper": upper_gap,
                "status": (
                    "violation" if lower_gap > PRACTICAL_RECALL_GAP
                    else "clear" if upper_gap < PRACTICAL_RECALL_GAP
                    else "inconclusive"
                ),
            })
        findings.append(item)
    return {
        "evidence_id": SUBGROUP_EVIDENCE_ID,
        "failed_drives": total_failed,
        "eligible_models": len(eligible),
        "findings": sorted(findings, key=lambda row: (-row["failed_drives"], row["model"])),
    }


subgroup_report = audit_drive_model_recall(subgroup_counts)
assert subgroup_report["failed_drives"] == 256
print(f"Models eligible for formal comparison: {subgroup_report['eligible_models']}")
# Pandas fills missing numeric values across sparse and eligible groups.
import pandas as pd

display(pd.DataFrame(subgroup_report["findings"]))
```

Run the new cell by itself after its prerequisites. It defines the tool and produces real evidence without calling a model endpoint. A failed drive is counted as detected if it had at least one alert on an eligible positive prediction day. False alerts are reported per negative prediction row. Each model is compared with all other models combined, so the two groups do not share drives.

The 30-drive floor and 10-point gap are declared pilot choices. A `violation` means the lower bound on the recall shortfall exceeds 10 percentage points. A `clear` result applies only to that model, this threshold, and the tested margin. Insufficient support or a gap interval crossing the margin yields limited or inconclusive evidence. The intervals treat distinct drives as the analysis units and do not model shared fleet or time effects.

## 3. Use the evidence to make the next cases

Keep this subgroup report separate from the existing two-tool scoring keys. Save the table or paste the top rows, including `model`, `failed_drives`, `detected_drives`, and `status`.

- A supported underperforming group can anchor a subgroup-only audit case.
- A sparse group can anchor an insufficient-evidence case.
- A well-supported group whose interval rules out the declared gap can anchor a healthy subgroup control.
- If the real scores don’t produce each outcome, construct controlled score variants on held-out drives and label them as injected cases. Keep expected findings separate from investigator inputs.

Add subgroup routing to all strategies only after those cases have reviewed expected findings. Then give each strategy the same set of three diagnostics and compare first-tool selection, supported findings, abstention, and tool use on a separate set of cases.
