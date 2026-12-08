# Reproduce the case study

[Worth the Agent?](../index.html) uses a frozen Backblaze Q1 replay, a later Backblaze Q2 benchmark, and the paced KKBox five-point benchmark. You can open the site and inspect the recorded evidence without Databricks.

For a rerun, use Databricks Python compute with Spark, scikit-learn, MLflow, and a writable Unity Catalog schema. For an agent run, install LangChain, LangGraph, langchain-openai, Pydantic, and the Databricks SDK. The recorded package versions are documented in the benchmark evidence. Use the same workspace schema across related notebooks. Set the model endpoint to the tool-enabled service available to your workspace.

## Backblaze Q1 replay

The interactive investigation opens FT-21 from the frozen Q1 evaluation. The packet combines observed drive data with constructed audit conditions.

1. Download `data_Q1_2024.zip` from [Backblaze Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data). Upload the intact archive to your Unity Catalog volume and import [the ingestion notebook](databricks_backblaze.py). Set its path and schema widgets and run the notebook to create the raw and cohort tables.
2. Import [the Q1 model notebook](databricks_backblaze_models.py) and [the audit notebook](databricks_backblaze_multi_tool_audit.py). Follow the [subgroup preparation instructions](backblaze-subgroup-notebook-edits.md) to save clean holdout scores and add the subgroup diagnostic. Run the audit notebook setup so that timestamp, split, and subgroup evidence and helpers are available.
3. Paste the [frozen evaluation cell](backblaze-frozen-evaluation-cell.py) below that setup. The earlier development strategy runs can be skipped. Compare the recorded results with the [Q1 benchmark report](backblaze-frozen-benchmark-report.md) and the [frozen evidence](frozen-evaluation-json/).

## Backblaze Q2 benchmark

1. Upload the original `data_Q2_2024.zip` to your Unity Catalog volume. Run [the Q2 preparation notebook](databricks_backblaze_q2_prepare.py) to verify the archive and create the Q2 raw, cohort, and clean-score tables.
2. Run [the Q2 validation notebook](databricks_backblaze_q2_validation.py) using the same target schema. It contains the diagnostic tools, reference strategies, and frozen hybrid LangGraph implementation. Set `model_endpoint` to a tool-enabled service such as `system.ai.gpt-oss-120b` for the agent comparison.
3. Compare your run to the [Q2 results and provenance](backblaze-q2-validation-results.md). Use [the export cell](backblaze-export-json-cell.py) to save the case records and run metadata.

## KKBox benchmark

Use the [KKBox workflow](kkbox/README.md) to prepare the subscriber-disjoint cohort, train the paired churn models, and run the audit strategies. The [paced retry cell](kkbox/kkbox_rate_limit_retry_cell.py) produces the recorded five-point comparison represented in the site. See the [results and exports](kkbox/kkbox-routing-results.md#paced-five-point-comparison).
