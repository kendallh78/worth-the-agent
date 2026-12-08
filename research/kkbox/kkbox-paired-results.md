# KKBox · matched clean and leaky model results

The Databricks run separately fit two models on the same **194,562 labeled training subscribers** and scored them on the same **194,762 subscriber-disjoint holdout**. The holdout contained **17,526 positives** (9.00%). The March 2017 expiration cohort and nonrenewal labels came from the [KKBox Churn Prediction Challenge](https://www.kaggle.com/competitions/kkbox-churn-prediction-challenge/data).

| Metric | Clean | Deliberately leaky |
| --- | ---: | ---: |
| Average precision | 0.476585 | 0.716012 |
| ROC AUC | 0.778347 | 0.896487 |
| Recall at the fixed 0.20 score threshold | 58.34% | 80.33% |
| False alerts per 1,000 negative subscribers | 80.19 | 70.54 |
| Holdout subscribers with a future-dated source | 0 | 185,795 |
| Latest transaction used | February 28, 2017 | March 31, 2017 |

Average precision rose by **23.94 percentage points** (1.50×). Using March transactions introduced 192,863 source records on or after the March 1 cutoff into 95.40% of labeled holdout predictions. The source-date trace directly identifies the known feature-window violation.

## Clean-model alert tradeoffs

The subgroup labels describe observed transaction history through the cutoff.

| Subgroup | Subscribers | Positive subscribers | Recall | False alerts per 1,000 negative subscribers |
| --- | ---: | ---: | ---: | ---: |
| Observed auto-renew | 171,622 | 7,732 | 8.89% | 5.96 |
| No observed auto-renew | 18,257 | 5,812 | 95.58% | 991.24 |
| No pre-cutoff history | 4,883 | 3,982 | 100% | 1,000.00 |

At the chosen threshold, the clean model missed most positive subscribers with observed auto-renew and alerted on nearly every negative subscriber without observed auto-renew. Those are descriptive operating results for one threshold and cohort. The no-history group received alerts for every observed subscriber.

## Provenance and scope

MLflow run `36ed6f53f4d6426bb4a074b50d27ef03`. Recorded from the Databricks JSON shared by the user. This is a retrospective subscriber-disjoint comparison within a single labeled cohort. It establishes the effect of the injected future-transaction window in this experiment. Prospective performance, actual ingestion availability, and the advantage of an investigator architecture were outside this run. [Notebook](kkbox_churn_evaluation.py), [Setup](README.md)
