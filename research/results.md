# Recorded results

## Backblaze Q1 model results

The first Databricks model comparison used 149,529 training sample rows per model and the same 6,714,427 labeled holdout rows, including 1,409 positive prediction rows from 256 distinct drives. The holdout positive rate was 0.0210%. The model inputs come from the public [Backblaze Drive Stats archive](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data).

| Metric | Clean | Deliberately leaky |
| --- | ---: | ---: |
| Approximate average precision | 0.012919 | 0.030113 |
| Recall at the fixed 1% score threshold | 20.87% | 28.67% |
| False alert rows per 1,000 negative rows | 2.038 | 2.181 |
| Holdout rows with a future-dated input snapshot | 0 | 6,714,427 |

Approximate average precision was 2.33 times as high with future snapshots, an absolute increase of 0.01719. The date audit traced the violation to the input snapshot used for prediction. For example, rows predicted on March 1 used March 2 source readings in the leaky condition. The advantage reflects deliberately introduced future information. Recall and false alerts are measured per prediction row. Repeated rows near the same drive failure can contribute multiple alerts.

**Provenance.** Results were transcribed from the Databricks output shared in chat. That output did not include an MLflow run ID. The example audit rows omit drive identifiers, so rows with matching model and dates can represent different drives.

### Blind timestamp audit

Both deterministic baselines passed **3 of 3** cases in Databricks. Each finding cited the timestamp diagnostic, and each strategy used three tool calls across the three cases.

| Case | Expected and observed finding | Rows with both dates | Rows with missing dates | Rows with future snapshots |
| --- | --- | ---: | ---: | ---: |
| BB-41 | Violation | 6,714,427 | 0 | 6,714,427 |
| BB-17 | Inconclusive | 0 | 6,714,427 | 0 |
| BB-63 | Clear | 6,714,427 | 0 | 0 |

The missing-source case abstained because there was no usable timestamp evidence. The observed zero violations in that case reflects zero checked rows. The audit covered one shared diagnostic. A subsequent Databricks run through Unity Gateway with `system.ai.gpt-oss-120b` passed all three strategies.

| Strategy | Passes | Total tool calls | Median strategy elapsed time |
| --- | ---: | ---: | ---: |
| Fixed rules | 3/3 | 3 | 0.04 ms |
| Run all | 3/3 | 3 | 0.02 ms |
| LangGraph | 3/3 | 3 | 1,419.35 ms |

Each LangGraph finding cited the returned timestamp evidence. Its elapsed times ranged from 1.30 to 1.77 seconds. These timings start after case preparation and describe one three-case smoke test. All three strategies reached the same findings with the same tool count, so the deterministic check is the simpler and faster option for this one-tool audit. Testing whether adaptive routing helps requires cases where investigators can choose among multiple diagnostics.

### Clean-model subgroup audit

The Databricks run evaluated the clean holdout at the fixed 1% score threshold. Recall is measured per distinct failed drive with at least one timely alert. The cohort contained 256 distinct failed drives. Two drive models met the prespecified minimum of 30 failed drives in both the model group and its comparator. Both comparisons were inconclusive at the prespecified 10-point recall-gap margin.

| Drive model | Detected / failed drives | Drive recall | Other models' recall | Adjusted interval for the shortfall |
| --- | ---: | ---: | ---: | ---: |
| ST12000NM0008 | 8 / 37 | 21.6% | 27.4% | −21.3 to +25.9 percentage points |
| TOSHIBA MG07ACA14TA | 0 / 37 | 0.0% | 31.1% | +9.4 to +39.3 percentage points |

The Toshiba group had no detected failures and 0.0077 false alerts per 1,000 negative rows at this threshold. It is a priority for investigation. The adjusted lower bound falls below the prespecified 10-point margin, so this run does not establish a shortfall of that size. Use it as the real borderline case. Smaller groups can exercise insufficient support. A confirmed-deficit case should use additional data or an explicitly injected control with independently checked expectations.

## Backblaze Q1 frozen evaluation

The frozen benchmark supports running all three diagnostics when they are available. Protocol-aware rules matched run-all at two calls with three fewer attempts. With one call, LangGraph selected a relevant first diagnostic in more issue cases and reported one more supported issue than protocol-aware rules. That benefit came with higher latency and no improvement in strict full passes.

### Experimental basis

Backblaze Q1 2024 contributed 25.19 million drive-day records and 978 recorded failures. On 6.71 million matched holdout predictions, deliberately using future SMART readings raised approximate average precision from 0.01292 to 0.03011. The clean-model subgroup audit observed zero detected failures among 37 Toshiba MG07ACA14TA drives. The adjusted lower bound on the recall shortfall was 9.4 percentage points, below the prespecified 10-point margin. [Archive source](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data), [Model and subgroup results](#backblaze-q1-model-results)

The frozen test used ten new constructed audit packets, separate from the development cases, with routing rules held fixed. It reused the Q1 archive and combined observed evidence with explicitly injected split and subgroup conditions. Each strategy received the same eligible tools and case context within each budget. The five issue cases contained seven expected defects. Results describe this packet set and one model run per case and budget.

### Frozen results

| Budget | Strategy | Strict passes | Evidence-based passes | First check found a relevant issue | Supported issues reported | Tool attempts | Mean strategy time |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Run-all | 10/10 | 10/10 | 2/5 | 7/7 | 30 | 0.66 ms |
| 3 | Protocol-aware rules | 8/10 | 8/10 | 3/5 | 5/7 | 22 | 0.49 ms |
| 3 | LangGraph | 6/10 | 7/10 | 4/5 | 4/7 | 23 | 18,302.90 ms |
| 2 | Run-all | 6/10 | 6/10 | 2/5 | 5/7 | 20 | 0.66 ms |
| 2 | Protocol-aware rules | 6/10 | 6/10 | 3/5 | 5/7 | 17 | 0.49 ms |
| 2 | LangGraph | 4/10 | 4/10 | 2/5 | 2/7 | 19 | 4,374.54 ms |
| 1 | Run-all | 4/10 | 4/10 | 2/5 | 2/7 | 10 | 0.67 ms |
| 1 | Protocol-aware rules | 4/10 | 4/10 | 3/5 | 3/7 | 10 | 0.36 ms |
| 1 | LangGraph | 4/10 | 5/10 | 4/5 | 4/7 | 10 | 3,594.57 ms |

A strict pass requires the expected finding, matching citations, valid response format, and adherence to the tool budget. Evidence-based scoring also accepts equivalent status and citation formats. Strategy timing starts after Spark evidence has been prepared. Model calls and precomputed diagnostic calls have different costs, so these timings describe this notebook, not a production cost estimate.

### What the case traces showed

- **Full budget.** Run-all passed 10/10 and reported all seven defects. LangGraph also gathered evidence for all seven, but reported four with valid support. A status alias accounts for one strict failure. In FT-47 and FT-58, the answer cited tools whose results did not support the violation claim.
- **Two calls.** Both deterministic strategies passed 6/10. Protocol-aware rules used 17 attempts versus 20 for run-all. LangGraph passed 4/10 and made four unsupported conclusions.
- **One call.** LangGraph opened with a relevant check on 4/5 issue cases, compared with 3/5 for protocol-aware rules and 2/5 for run-all. It reported 4/7 defects versus 3/7 and 2/7 respectively. All three passed 4/10 on the strict rubric. An equivalent status label raised LangGraph to 5/10 on evidence-based scoring. A one-call budget cannot fully clear a healthy three-tool case.
- **Completeness.** The exported false-clear metric counts only clear answers on cases whose expected outcome was not clear. It was zero across all strategies. LangGraph still issued two unsupported premature clears on genuinely healthy cases before completing all three checks. All strategies respected the call budget across all 90 case-strategy-budget executions.

### Engineering decision

Use run-all for the full audit. Under a two-call budget, use protocol-aware rules for this workload. A one-call LangGraph router is worth further investigation if finding one more issue is valuable enough to justify model latency and downstream review. Its first-tool advantage here does not establish better end-to-end reliability or generalization to new fleets or archives.

### Reproduce and inspect

1. Build the Backblaze raw and seven-day cohort tables, then run the paired temporal leakage comparison and subgroup audit. [Lab setup](../README.md)
2. Use the frozen evaluation cell with the existing audit helpers and the Databricks Unity Gateway model `system.ai.gpt-oss-120b`. Keep the packet definitions, routing rules, and rubric fixed when comparing future runs. [Frozen evaluation cell](backblaze_q1.py)
3. Compare against the recorded 90 case rows, which include raw LangGraph responses and grader results. [Case-level export](backblaze-evidence.json)

The Databricks JSON export was checked against the recorded scoring rows. It preserves the tool evidence and raw model answers alongside each case. [Case JSON](backblaze-evidence.json), [Summary JSON](backblaze-evidence.json), [Subgroup JSON](backblaze-evidence.json), [Export manifest](backblaze-evidence.json)

The casebook is the remaining portfolio deliverable. This report completes the core benchmark.

## Backblaze Q2 benchmark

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

### What changed with Q2

- **Response channel.** At three calls the same LangGraph responses passed 6/12 through the native structured tool and 9/12 once grounded bare JSON was accepted. One grounded fallback at two calls yielded a safe abstention on Q2-01. No format failures were recorded.
- **Evidence coverage.** Q2-08 confirmed overlap and stopped before checking the subgroup. Q2-11 found the future snapshot but skipped the subgroup check. Q2-12 inspected a sparse group and stopped before checking the split, where a training label-window violation was present. These are missed investigations even though the answers accurately described the tools used.
- **False clear.** With one call, Q2-05 declared the evaluation clear after only the split check. The injected subgroup deficit had not been checked. The scorer flagged an unsupported conclusion and a false clear.
- **Latency and budget.** The agent exceeded the diagnostic-attempt limit in one case at each tighter budget. Mean strategy time excludes Spark preparation. Model invocations and precomputed diagnostics have different costs, so this is a notebook measurement rather than a production cost estimate.

### Scope and provenance

The Q2 source archive has 26,022,269 drive-day records and 1,230 recorded failures. The clean model scored 6,547,446 labeled holdout rows, including 2,210 positive rows, with approximate average precision 0.02947. No matched Q2 leakage-model performance comparison was part of this run. The 12 audit packets use a later quarter of the same fleet and combine observed evidence with explicitly injected split and subgroup controls. Drive identities can recur across quarters.

The run used benchmark `backblaze-q2-temporal-packets-v1`, contract `hybrid-bare-json-v1`, and endpoint alias `system.ai.gpt-oss-120b`. The response schema and budget-specific prompt fingerprints match Q1. The case-spec fingerprint was `e5fbd8cee793c5adffd6803efe3063d2c80475aed7d7e14243556126fda3e4d4`. The expected-answer fingerprint was `7175a21d7b6e2d8724e8ac3a7154d831f7f693d51441a2fa2ac6aee3e254355f`. [Archive profile](backblaze-evidence.json), [Validation notebook](backblaze_q2.py), [Failed LangGraph traces](backblaze-evidence.json), [Q1 benchmark](#backblaze-q1-frozen-evaluation)

### Decision

Use run-all when all three diagnostics fit the budget. Use protocol-aware rules for tighter budgets in this workload. Retain the validated hybrid contract for any future agent experiment and report its native and fallback outcomes separately. The later-quarter results support moving on to the casebook.

## KKBox paired model results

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

### Clean-model alert tradeoffs

The subgroup labels describe observed transaction history through the cutoff.

| Subgroup | Subscribers | Positive subscribers | Recall | False alerts per 1,000 negative subscribers |
| --- | ---: | ---: | ---: | ---: |
| Observed auto-renew | 171,622 | 7,732 | 8.89% | 5.96 |
| No observed auto-renew | 18,257 | 5,812 | 95.58% | 991.24 |
| No pre-cutoff history | 4,883 | 3,982 | 100% | 1,000.00 |

At the chosen threshold, the clean model missed most positive subscribers with observed auto-renew and alerted on nearly every negative subscriber without observed auto-renew. Those are descriptive operating results for one threshold and cohort. The no-history group received alerts for every observed subscriber.

### Provenance and scope

MLflow run `36ed6f53f4d6426bb4a074b50d27ef03`. Recorded from the Databricks JSON shared by the user. This is a retrospective subscriber-disjoint comparison within a single labeled cohort. It establishes the effect of the injected future-transaction window in this experiment. Prospective performance, actual ingestion availability, and the advantage of an investigator architecture were outside this run. [Notebook](kkbox.py), [Setup](../README.md)

## KKBox routing benchmark

The first run evaluated three routing policies on 12 constructed audit packets. The packets use observed KKBox timing and subgroup aggregates, alongside controlled overlap and missing-evidence cases. Seven packets contain ten expected issues. All three policies used the same deterministic evidence grader.

| Point budget | Strategy | Full passes | Confirmed issues | First check hit on issue cases | Points spent |
| --- | --- | ---: | ---: | ---: | ---: |
| 3 | Run-all | 4/12 | 3/10 | 3/7 | 24 |
| 3 | Branching rules | 6/12 | 6/10 | 6/7 | 36 |
| 3 | Supervised router | 5/12 | 5/10 | 5/7 | 36 |
| 5 | Run-all | 6/12 | 6/10 | 3/7 | 48 |
| 5 | Branching rules | 10/12 | 10/10 | 6/7 | 60 |
| 5 | Supervised router | 8/12 | 8/10 | 5/7 | 60 |
| 7 | Run-all | 12/12 | 10/10 | 3/7 | 72 |
| 7 | Branching rules | 12/12 | 10/10 | 6/7 | 84 |
| 7 | Supervised router | 12/12 | 10/10 | 5/7 | 84 |

Branching rules found all ten issues at five points. Their two incomplete cases are consistent with the two healthy controls, where a full clear requires all three confirmation checks. With enough budget, run-all matched both adaptive policies and saved the orientation point on each case. The supervised router, fit on synthetic development cases, improved on fixed-order run-all under tighter constraints and scored below branching rules.

All runs stayed within budget and produced zero false clears, invalid actions, or execution errors. Costs are simulated diagnostic points, not charges or equal-spend comparisons. The initial baseline run used no model calls. The first live comparison below uses the same packets, point budgets, and shared scorer. [Paired KKBox evidence](#kkbox-paired-model-results), [Routing cell](kkbox.py)

### First live LangGraph run

| Point budget | Strategy | Full passes | Confirmed issues | First diagnostic hit | Execution errors | Points spent | Chat invocations | Mean strategy elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Branching rules | 6/12 | 6/10 | 6/7 | 0 | 36 | 0 | 0.018 ms |
| 3 | LangGraph | 2/12 | 4/10 | 4/7 | 2 | 32 | 23 | 2,406.119 ms |
| 5 | Branching rules | 10/12 | 10/10 | 6/7 | 0 | 60 | 0 | 0.021 ms |
| 5 | LangGraph | 1/12 | 2/10 | 2/7 | 9 | 23 | 24 | 1,385.812 ms |

These are end-to-end pass counts, with execution errors scored as failures. The five-point LangGraph run stopped on execution errors in nine cases, so its apparent latency improvement and lower spend do not establish higher efficiency. The aggregate does not identify whether those errors came from the endpoint, response parsing, or another part of the execution path. Inspect saved case-level error types and reproduce a single failure before changing the routing policy or interpreting the run as a clean measure of routing quality.

#### Rate-limit diagnosis

All 11 execution failures were `OpenAIRateLimitError`, including nine of twelve five-point runs. These failures cannot be attributed to the routing decision. A [separate paced retry cell](kkbox.py) preserves the unpaced results, reuses the same evidence and scorer, counts provider attempts and retries, and stops issuing calls when the endpoint remains limited. The live result is recorded below.

### Paced five-point comparison

| Strategy | Full passes | Confirmed issues | First diagnostic hit | Points spent | Model calls | Mean elapsed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Branching rules | 10/12 | 10/10 | 6/7 | 60 | 0 | 0.020 ms |
| Supervised router | 8/12 | 8/10 | 5/7 | 60 | 0 | 0.614 ms |
| LangGraph | 8/12 | 8/10 | 4/7 | 60 | 36 | 11,723.46 ms |
| Run-all | 6/12 | 6/10 | 3/7 | 48 | 0 | 0.016 ms |

Every strategy completed all 12 investigations with zero execution errors, false clears, or invalid actions. At equal point spend, branching rules found all expected issues. LangGraph tied the logistic-regression router on supported issues and full passes, with a lower first-diagnostic hit total. Run-all used fewer points because it skipped the orientation check, and its fixed order missed four issues at this budget.

The LangGraph latency includes intentionally added pacing and any retry waits. The verified export recorded 36 logical model calls and 36 provider attempts, with zero retries, rate limits, or deferred invocations. [Case-level export](kkbox-evidence.json) This run used one outcome per case on the same constructed packets. Its results support branching rules at five points for this workload and do not establish how the policies would rank on independent churn failure mechanisms.
