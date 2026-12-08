# Evaluation Integrity Lab

**Research question.** When does an agent add enough value to justify its complexity, and when can rules or a straightforward ML model do the job?

Open [Worth the Agent?](../index.html) for the complete interactive case study. Earlier prototypes include the [Agent Experiment](agent-experiment/index.html), [Evaluation Review Room](casebook/index.html), and [Cost of Knowing](cost-of-knowing/index.html).

The Backblaze benchmark evaluates hard-drive failure audits across two quarters. The [KKBox benchmark](kkbox/README.md) compares routing approaches on a fixed five-point budget using subscription-churn audit cases. See the [architecture study design](architecture-study.md) and [completion evidence](completion-evidence.md).

## Primary benchmark · Backblaze Drive Stats

Use public daily drive snapshots from [Backblaze Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data). Attribute Backblaze in derived outputs and link readers to its downloads and published data-use conditions. The first archive is Q1 2024. The reproducible local profile checks daily coverage, required fields, failure flags, and candidate holdout failure counts before Databricks ingestion.

- **Prediction task.** At the close of daily snapshot date `t`, predict a recorded drive failure in days `t+1` through `t+7`. Treat unresolved outcomes after a drive disappears or the archive ends as censored. Keep a positive when a failure is observed inside the horizon.
- **Temporal leakage.** Compare a trailing SMART feature at or before `t` with a deliberately flawed transformation that includes later readings. Train the two conditions separately and compare on the same chronological holdout. Retain source snapshot dates so the audit can identify the violation from evidence.
- **Split integrity.** Use a chronological holdout for future predictions in the existing fleet and ensure training label windows close before evaluation begins. Use a separate drive-disjoint protocol if making claims about unseen drives.
- **Subgroups and metrics.** Report average precision, failure recall and false alerts at a prespecified operating threshold, and support by drive model. Account for repeated snapshots per drive when estimating uncertainty. Report incident-level failure coverage alongside row-level metrics so multiple pre-failure alerts for one drive are visible.

The dataset documents daily snapshot dates. The benchmark interprets them as the model's end-of-day cutoff for this retrospective task. The known corruption is future-window leakage. Delayed ingestion and missing availability metadata remain controlled synthetic tests.

### Reproduce the archive profile

Download the Q1 2024 ZIP from the official Backblaze page. With PyArrow installed, run:

```sh
python profile_backblaze.py /path/to/data_Q1_2024.zip --holdout-start 2024-03-01
```

The profile reads the daily CSVs in place from the ZIP. It records a SHA-256 checksum, schema, and per-day and per-model failure counts. The outcome-window count is a feasibility check. Constructing and censoring the actual seven-day prediction cohort is a separate step.

The [recorded Q1 profile](backblaze-q1-2024-profile.json) contains **25,189,213 drive-day records** and **978 failure records** across 91 daily CSVs. For a March 1–24 prediction holdout, **260** failures occurred in the possible outcome window (March 2–31). That supports constructing the quarter-only pilot. Final label support and subgroup coverage depend on cohort eligibility and censoring. The latest proposed training cutoff is 2024-02-22.

### Run the Backblaze cohort in Databricks

1. In Databricks, use **New → Add or upload data → Upload files to a volume** to upload the original `data_Q1_2024.zip`. Keep the ZIP intact. An example location is `/Volumes/main/evaluation_integrity_lab/raw/data_Q1_2024.zip`. Use an existing writable volume or create a managed volume. See the [Databricks upload guide](https://docs.databricks.com/aws/en/volumes/volume-files).
2. In a Workspace folder, choose **Import** and select [databricks_backblaze.py](databricks_backblaze.py). Open the imported notebook on Unity Catalog-enabled Python notebook compute with permission to read and write the volume and create managed tables in the destination schema.
3. Run the widget cell. Set `archive_path` to the full volume path and `target_schema` to your own writable `catalog.schema` (for example, `main.evaluation_integrity_lab`). Run the remaining cells in order.
4. The notebook stages the daily CSVs in a temporary folder beside the ZIP. The volume needs room for roughly 10 GB of temporary extracted data in addition to the ZIP. It creates `eil_backblaze_q1_2024` and `eil_backblaze_q1_2024_cohort` in the destination schema. Existing tables are protected from overwrite. If ingestion already succeeded, resume at the validation cell.
5. Confirm the raw validation shows **25,189,213 rows**, **978 failure records**, and **91 days**. Save the cohort summary with training and holdout snapshot counts, distinct drives, and unknown outcomes. The final modeling cohort will exclude unknown outcomes.

The first workspace run reported 4,241 positive and 14,510,437 negative training rows, and 1,409 positive and 6,713,018 negative holdout rows. Positive holdout rows represent 256 distinct drives. A further 21,888 training and 14,296 holdout rows had unknown follow-up.

### Run the paired model comparison

Import [databricks_backblaze_models.py](databricks_backblaze_models.py) into the same Workspace folder. Use Python compute with scikit-learn and MLflow available. The `target_schema` widget defaults to `workspace.evaluation_integrity_lab`. Run the notebook in order. It uses the two existing Delta tables.

The clean condition uses the SMART readings from the prediction date. The deliberate corruption uses the last snapshot available in the retrospective seven-day window, including future snapshots. Each condition fits its own logistic regression on the same deterministic training sample (all positives and roughly 1% of negatives, weighted to account for sampling). Both score every labeled holdout row. The report includes binned approximate average precision, row-level recall and false alert rates at a fixed 1% score threshold, and an audit of feature source dates. The fixed threshold is an experimental comparison point.

The comparison logs metrics and feature-date evidence to MLflow. Keep the run ID and the printed clean/leaky results. The first Databricks comparison is summarized in the [recorded results](backblaze-q1-2024-results.md). Its MLflow run ID has yet to be recorded here.

### Run the blind timestamp audit

Import [databricks_backblaze_blind_audit.py](databricks_backblaze_blind_audit.py) into the same Workspace folder. The notebook reads the two existing Backblaze tables and compares a clean case, a future-window case, and a case with withheld source dates. Investigators receive the same timestamp tool. The expected findings are applied in a separate scoring cell after the investigations finish.

Leave `model_endpoint` blank for the fixed-rules and run-all smoke test. To include LangGraph with Unity Gateway, install `langchain`, `langgraph`, `langchain-openai`, and `databricks-sdk` on the notebook compute and set `model_endpoint` to the tool-enabled model service name, such as `system.ai.gpt-oss-120b`. The notebook uses default Databricks notebook authentication. For a legacy serving endpoint, install `databricks-langchain` in place of `langchain-openai` and provide the legacy endpoint name. Only date-pair counts and audit summaries reach the tool interface; the notebook does not send raw drive rows or serial numbers to the model. A pass requires a correct finding, a matching evidence citation, and exactly one tool call. With one diagnostic available, the deterministic strategies are expected to agree. This check verifies the harness before broader tool selection is evaluated. The first Databricks run passed all six deterministic checks. The Unity Gateway rerun passed all nine checks across fixed rules, run-all, and LangGraph. See the [recorded audit results](backblaze-q1-2024-results.md#blind-timestamp-audit).

### Run the two-tool comparison

Import [databricks_backblaze_multi_tool_audit.py](databricks_backblaze_multi_tool_audit.py) into the same Workspace folder. It reads the two existing Backblaze tables and uses the same Unity Gateway configuration as the one-tool notebook. Set `model_endpoint` to `system.ai.gpt-oss-120b` for all three strategies or leave it blank for deterministic checks.

Seven controlled development cases cover future timestamps, overlapping drives under an unseen-drive protocol, both issues, healthy controls, and missing evidence. A two-call run gives all strategies access to both checks. In a separate one-call run, fixed rules and run-all use their declared timestamp-first order while LangGraph can route based on the case context. Fixed rules stop at the first proven issue, so they may miss a second issue. Results distinguish full diagnosis, supported partial findings, safe abstention, false clears, tool usage, and latency.

This development benchmark reuses the existing holdout data with constructed audit packets. It tests diagnostic routing and does not retrain a model under each split. The run-all baseline should earn 7/7 full passes with both tools available. The first Databricks results are recorded in the [development report](backblaze-multi-tool-results.md). The corrected rerun verified that BT-48’s timestamp and split evidence use the disjoint holdout.

### Run the frozen three-tool evaluation

Paste [backblaze-frozen-evaluation-cell.py](backblaze-frozen-evaluation-cell.py) as one new Python cell at the bottom of the current multi-tool notebook. The cell uses the existing data-preparation, subgroup, audit-helper, and endpoint setup cells. Earlier strategy and scoring runs can be skipped.

The frozen test compares run-all, protocol-aware rules, and LangGraph at three budgets on ten new audit packets. Routing rules are unchanged from development. Some packets use observed subgroup evidence. Others use labeled injected metrics or split metadata. This is an independent packet set over the same Q1 archive, so its results measure routing across new cases in this experiment.

Run-all should pass ten of ten with a three-call budget. The output reports strict and evidence-based passes side by side and records format-only failures, missed issues, unsupported conclusions, false clears, budget compliance, and first-check hits. The Databricks run is complete. See the [final core benchmark report](backblaze-frozen-benchmark-report.md) for the results, decision, and case exports.

### Test the typed-response candidate before the casebook

Keep the original frozen results as the baseline. Paste [backblaze-typed-response-cell.py](backblaze-typed-response-cell.py) below the frozen evaluation in the same notebook session and run only the new cell. It reuses the 30 original LangGraph case-budget outcomes, executes 30 candidate runs, and reports both versions with the same scorer. The candidate uses a typed final answer, validates diagnostic IDs and statuses independently, and logs the prompt, schema, input-evidence fingerprints, model alias, and package versions. The model alias alone does not establish a fixed backend revision.

Treat this as a paired follow-up against the historical baseline, with response instructions and validation changed together. Compare formatting failures, evidence-based passes, unsupported conclusions, false clears, and budget compliance. A strict-pass improvement alone is insufficient if evidence-based quality or reliability gets worse. The candidate timings split in-memory diagnostic execution from remaining model and framework time; the earlier baseline did not capture that breakdown. Neither timing includes Spark evidence preparation.

Use the [export cell](backblaze-export-json-cell.py) after the candidate finishes to save its comparison, case evidence, and provenance. The live Unity Gateway comparison is complete. See the [typed-response results](backblaze-typed-response-results.md) for observed scores and offline channel analysis.

For a subsequent generalization test, freeze the chosen contract before constructing the final case set. Use another Backblaze quarter with documented versions, sample units independent of the development cases where feasible, and preserve known healthy, overlapping, and ambiguous cases. Review expected diagnoses before submitting packets to investigators. Keep constructed defects labeled and retain the current 10-case run as a development and release-comparison reference.

### Freeze the hybrid response contract

[backblaze-hybrid-response-cell.py](backblaze-hybrid-response-cell.py) implements `hybrid-bare-json-v1`. It accepts a validated structured submission first. If there was no structured submission, it accepts only a complete bare JSON answer that passes the same schema. Invalid structured submissions, decorated text, and unsupported conclusions remain failures. Fallback use is reported separately. Diagnostic budget and evidence requirements are the same for both channels.

For an optional Q1 integration check, paste the cell below the frozen evaluation in the same notebook session and run only the new cell. It uses the original Q1 packets and grader and preserves the prior strict results. The Q1 check is a development run. Use the export cell after execution to save the cases, summary, and provenance. The response-channel logic passed local fixture checks and the live Q1 integration run. See the [live hybrid results](backblaze-typed-response-results.md#live-hybrid-integration-run).

Frozen cell SHA-256: `38800fa7ac96af0597cb280e13864219aaf2e387a52480696588cb6c8316240b`.

For independent validation, prepare another quarter before model execution. Freeze its packet manifest, reviewed expected answers, and evidence before running the agent. Keep run-all unchanged and report native and hybrid strict passes, fallback frequency, missed evidence, unsupported conclusions, and budget compliance. Record observed model invocations and strategy latency separately from Spark preparation and diagnostic execution. Provider retries and actual billing require gateway telemetry.

### Run the separate-quarter validation

The [pinned Q2 2024 archive profile](backblaze-q2-2024-profile.json) covers 26,022,269 records and 1,230 recorded failures. Training cutoffs end May 24 and holdout cutoffs run June 1–23. This is a later temporal sample from the same fleet, where drive identities can recur across quarters.

1. Upload the original `data_Q2_2024.zip` to `/Volumes/workspace/evaluation_integrity_lab/raw/`. Import [databricks_backblaze_q2_prepare.py](databricks_backblaze_q2_prepare.py) and run it. The notebook verifies the ZIP checksum and creates three separate Q2 Delta tables for source snapshots, the seven-day cohort, and clean holdout scores. Existing tables are protected from overwrite. If ingestion already succeeded on a prior attempt, start with the first unfinished stage.
2. Import [databricks_backblaze_q2_validation.py](databricks_backblaze_q2_validation.py). Set `model_endpoint` to `system.ai.gpt-oss-120b` and keep the existing evaluation schema. Use the same notebook dependencies as the Q1 hybrid run. The earlier cells build the evidence and score the deterministic references. The final cell adds the frozen hybrid agent when the endpoint is set.
3. Check the full-budget run-all gate of **12/12**. Export the resulting cases, summary, and provenance using the [updated export cell](backblaze-export-json-cell.py).

The twelve new audit packets include observed Q2 evidence and explicitly injected split and subgroup controls. The candidate's schema, response prompt, parser, and agent runner match Q1. The Q2 packets and answer key are fixed before the model is invoked. The Databricks run is complete. See the [Q2 validation results](backblaze-q2-validation-results.md) for the comparison, operating decision, and failed model traces.

## Existing synthetic subscription pilot

The first dataset is generated by `leakage_experiment.py` from seed 31. It contains 3,000 fictional SaaS subscribers with one prediction snapshot each and dated activity, billing, support, and cancellation events. The target is cancellation within 30 days after prediction. The generator checks each label against the recorded cancellation event. The pilot models use only session and support counts as inputs. The generator gives some customers a backfilled support record whose event date falls in the historical window but whose availability date is after prediction. Backfills are deliberately more likely for churned customers so this controlled fixture can demonstrate leakage. The measured AUC change applies to this fixture.

| Input | Fields |
| --- | --- |
| Customer snapshots | Customer ID, prediction cutoff, feature window start, label horizon end, churn label |
| Customer events | Event ID, customer ID, event date, first availability date, event type |

Both pipelines use the same customers, labels, and model configuration. The flawed feature query filters by event date. The corrected query also requires availability by prediction time. Each pipeline fits its own logistic regression. Only training labels that mature before the first holdout prediction enter training. The diagnostic examines contributing support records and flags availability violations from timestamps. A separate missing-evidence control returns an inconclusive finding.

## Run locally

Use Python with scikit-learn installed. The recorded run used Python 3.11 and scikit-learn 1.5.1. The local entry point executes the shared SQL using SQLite.

```sh
python leakage_experiment.py
```

The checked-in `local-results.json` contains the measured ROC AUC on 750 matched holdout customers, diagnostic counts, and example timestamps.

## Run in Databricks

1. Put `leakage_experiment.py` and the imported `databricks_leakage.py` notebook in the same workspace folder. Use compute with scikit-learn and MLflow available.
2. Set the notebook’s `target_schema` widget to an existing writable Unity Catalog `catalog.schema`. On first opening, run the widget-creation line to set the destination before running the experiment.
3. Run the notebook. It saves two run-specific Delta tables, runs the shared SQL with Spark, fits both models, and logs AUCs, table names, and the evidence report to MLflow. Use the run’s parameters to locate the source tables.

The checked-in scores come from the local execution. A Databricks workspace run is pending.

## Scope of the benchmark

This pilot predicts cancellation for existing subscribers at a historical prediction cutoff. It uses one snapshot per subscriber in its first fixture. Future repeated-snapshot cases should specify the deployment population before grading the split. Returning subscribers can appear in both historical training and later evaluation when that reflects deployment and each snapshot respects the feature cutoff and label maturity. An evaluation claiming performance on unseen subscribers requires a customer-disjoint split.

Use this synthetic benchmark for controlled audits with known ground truth. Repurchase or public subscription data can be used for a later generalization check. The fixture is generated from code and does not use employer data.
