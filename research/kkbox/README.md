# KKBox · real-data churn evaluation

Use the three extracted CSVs from the [KKBox Churn Prediction Challenge](https://www.kaggle.com/competitions/kkbox-churn-prediction-challenge/data). Use the original competition download and follow its rules for data access and use. Keep subscriber-level data in Databricks.

```text
/Volumes/workspace/evaluation_integrity_lab/raw/kkbox/
├── train_v2.csv
├── transactions.csv
└── transactions_v2.csv
```

1. Create the `kkbox` folder inside the existing `raw` volume and upload the three CSVs. The notebook does not use the listening logs, member profiles, or the earlier label file.
2. Import [kkbox_churn_evaluation.py](kkbox_churn_evaluation.py) as a Python notebook in the Evaluation Integrity Lab Workspace folder. Use compute with scikit-learn and, if logging is enabled, MLflow.
3. Run the first cell and confirm the `data_dir` widget points to the CSV folder. Optionally set `output_path` to a new file path such as `/Volumes/workspace/evaluation_integrity_lab/raw/exports/kkbox-paired-v1.json`. Set `log_mlflow` to `no` if the experiment is unavailable.
4. Run the remaining cells. The notebook reports two separately fitted models, their matched evaluation counts, average precision and ROC AUC, recall and false alerts at one fixed threshold, subgroup support, and dates proving which features used future transactions.

## What the first run measures

The March expiration cohort uses official nonrenewal labels and a common prediction cutoff of March 1, 2017. The clean model builds features from December through February. The deliberately leaky model uses the same feature definitions but also sees March transactions. Both models train on the same sampled subscriber set and score the same subscriber-disjoint holdout. This is a retrospective cohort experiment. It does not establish prospective temporal generalization or verify ingestion availability.

The goal is to measure the effect of future transactions and preserve evidence for later audits. Subgroup results are descriptive and use pre-cutoff observed auto-renew history. The real KKBox benchmark is separate from the synthetic churn routing kit. The first [Databricks paired result](kkbox-paired-results.md) includes the MLflow run ID, observed leakage effect, and subgroup metrics.

## Add the investigator comparison to the same notebook

Add one Python cell below the paired KKBox report and paste [kkbox_architecture_cell.py](kkbox_architecture_cell.py). It expects the `report` dict from the paired experiment. After a Python restart, the saved paired JSON can be loaded into `report` in a separate cell, with `spark` supplied by Databricks. The comparison does not reread subscriber transactions or refit the churn models.

Leave `KKBOX_AGENT_ENDPOINT` blank for the offline baselines. Set it to `system.ai.gpt-oss-120b` and use `KKBOX_BUDGETS = (3,)` to try LangGraph on one budget first. Use the same LangGraph, langchain-openai, and Pydantic packages as Backblaze. To export the full case traces, set `KKBOX_AUDIT_OUTPUT` to an unused filename in the exports volume before running.

The 12 constructed packets reuse observed KKBox timing and subgroup aggregates, with explicit overlap injections and withheld evidence controls. The subgroup check applies a descriptive 20-point recall shortfall criterion and a minimum positive count of 30 per side. The subgroup results were examined before packet construction. A clear subgroup check applies to recall only, and the false alert rate is retained in evidence. The supervised router trains on the earlier synthetic development cases. The hybrid graph uses the same deterministic final evidence grader as the other strategies, so this comparison primarily tests routing.

Local checks against the reported aggregate evidence completed 108 deterministic and supervised runs. Run-all passed 12/12 at seven budget points. [Databricks baseline results](kkbox-routing-results.md) reproduce those counts. The paced five-point [live routing comparison](kkbox-routing-results.md#paced-five-point-comparison) is complete.
