# Backblaze Q2 2024 temporal validation

Run-all remained the strongest full-budget investigator. Protocol-aware rules tied for the lead with two calls and led with one. The frozen hybrid contract recovered three grounded full-budget answers, but the agent still missed defects because it stopped before running the relevant diagnostic.

| Budget | Strategy | Strict passes | Issues reported | Within budget | Diagnostic attempts | Model calls | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Run-all | 12/12 | 11/11 | 12/12 | 36 | 0 | 0.73 ms |
| 3 | Protocol-aware rules | 9/12 | 8/11 | 12/12 | 22 | 0 | 0.39 ms |
| 3 | LangGraph hybrid | 9/12 | 8/11 | 12/12 | 27 | 39 | 18,699.22 ms |
| 2 | Run-all | 7/12 | 8/11 | 12/12 | 24 | 0 | 0.59 ms |
| 2 | Protocol-aware rules | 7/12 | 8/11 | 12/12 | 18 | 0 | 0.38 ms |
| 2 | LangGraph hybrid | 7/12 | 8/11 | 11/12 | 23 | 35 | 18,838.98 ms |
| 1 | Run-all | 3/12 | 3/11 | 12/12 | 12 | 0 | 0.58 ms |
| 1 | Protocol-aware rules | 5/12 | 6/11 | 12/12 | 12 | 0 | 0.32 ms |
| 1 | LangGraph hybrid | 3/12 | 4/11 | 11/12 | 14 | 26 | 7,815.41 ms |

## What changed with Q2

- **Response channel.** At three calls the same LangGraph responses passed 6/12 through the native structured tool and 9/12 once grounded bare JSON was accepted. One grounded fallback at two calls yielded a safe abstention on Q2-01. No format failures were recorded.
- **Evidence coverage.** Q2-08 confirmed overlap and stopped before checking the subgroup. Q2-11 found the future snapshot but skipped the subgroup check. Q2-12 inspected a sparse group and stopped before checking the split, where a training label-window violation was present. These are missed investigations even though the answers accurately described the tools used.
- **False clear.** With one call, Q2-05 declared the evaluation clear after only the split check. The injected subgroup deficit had not been checked. The scorer flagged an unsupported conclusion and a false clear.
- **Latency and budget.** The agent exceeded the diagnostic-attempt limit in one case at each tighter budget. Mean strategy time excludes Spark preparation. Model invocations and precomputed diagnostics have different costs, so this is a notebook measurement rather than a production cost estimate.

## Scope and provenance

The Q2 source archive has 26,022,269 drive-day records and 1,230 recorded failures. The clean model scored 6,547,446 labeled holdout rows, including 2,210 positive rows, with approximate average precision 0.02947. No matched Q2 leakage-model performance comparison was part of this run. The 12 audit packets use a later quarter of the same fleet and combine observed evidence with explicitly injected split and subgroup controls. Drive identities can recur across quarters.

The run used benchmark `backblaze-q2-temporal-packets-v1`, contract `hybrid-bare-json-v1`, and endpoint alias `system.ai.gpt-oss-120b`. The response schema and budget-specific prompt fingerprints match Q1. The case-spec fingerprint was `e5fbd8cee793c5adffd6803efe3063d2c80475aed7d7e14243556126fda3e4d4`. The expected-answer fingerprint was `7175a21d7b6e2d8724e8ac3a7154d831f7f693d51441a2fa2ac6aee3e254355f`. [Archive profile](backblaze-q2-2024-profile.json), [Validation notebook](databricks_backblaze_q2_validation.py), [Failed LangGraph traces](backblaze-q2-langgraph-failures.tsv), [Q1 benchmark](backblaze-frozen-benchmark-report.md)

## Decision

Use run-all when all three diagnostics fit the budget. Use protocol-aware rules for tighter budgets in this workload. Retain the validated hybrid contract for any future agent experiment and report its native and fallback outcomes separately. The later-quarter results support moving on to the casebook.
