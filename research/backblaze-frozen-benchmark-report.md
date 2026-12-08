# Evaluation Integrity Lab · final core benchmark report

The frozen benchmark supports running all three diagnostics when they are available. Protocol-aware rules matched run-all at two calls with three fewer attempts. With one call, LangGraph selected a relevant first diagnostic in more issue cases and reported one more supported issue than protocol-aware rules. That benefit came with higher latency and no improvement in strict full passes.

## Experimental basis

Backblaze Q1 2024 contributed 25.19 million drive-day records and 978 recorded failures. On 6.71 million matched holdout predictions, deliberately using future SMART readings raised approximate average precision from 0.01292 to 0.03011. The clean-model subgroup audit observed zero detected failures among 37 Toshiba MG07ACA14TA drives. The adjusted lower bound on the recall shortfall was 9.4 percentage points, below the prespecified 10-point margin. [Archive source](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data), [Model and subgroup results](backblaze-q1-2024-results.md)

The frozen test used ten new constructed audit packets, separate from the development cases, with routing rules held fixed. It reused the Q1 archive and combined observed evidence with explicitly injected split and subgroup conditions. Each strategy received the same eligible tools and case context within each budget. The five issue cases contained seven expected defects. Results describe this packet set and one model run per case and budget.

## Frozen results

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

## What the case traces showed

- **Full budget.** Run-all passed 10/10 and reported all seven defects. LangGraph also gathered evidence for all seven, but reported four with valid support. A status alias accounts for one strict failure. In FT-47 and FT-58, the answer cited tools whose results did not support the violation claim.
- **Two calls.** Both deterministic strategies passed 6/10. Protocol-aware rules used 17 attempts versus 20 for run-all. LangGraph passed 4/10 and made four unsupported conclusions.
- **One call.** LangGraph opened with a relevant check on 4/5 issue cases, compared with 3/5 for protocol-aware rules and 2/5 for run-all. It reported 4/7 defects versus 3/7 and 2/7 respectively. All three passed 4/10 on the strict rubric. An equivalent status label raised LangGraph to 5/10 on evidence-based scoring. A one-call budget cannot fully clear a healthy three-tool case.
- **Completeness.** The exported false-clear metric counts only clear answers on cases whose expected outcome was not clear. It was zero across all strategies. LangGraph still issued two unsupported premature clears on genuinely healthy cases before completing all three checks. All strategies respected the call budget across all 90 case-strategy-budget executions.

## Engineering decision

Use run-all for the full audit. Under a two-call budget, use protocol-aware rules for this workload. A one-call LangGraph router is worth further investigation if finding one more issue is valuable enough to justify model latency and downstream review. Its first-tool advantage here does not establish better end-to-end reliability or generalization to new fleets or archives.

## Reproduce and inspect

1. Build the Backblaze raw and seven-day cohort tables, then run the paired temporal leakage comparison and subgroup audit. [Lab setup](README.md)
2. Use the frozen evaluation cell with the existing audit helpers and the Databricks Unity Gateway model `system.ai.gpt-oss-120b`. Keep the packet definitions, routing rules, and rubric fixed when comparing future runs. [Frozen evaluation cell](backblaze-frozen-evaluation-cell.py)
3. Compare against the recorded 90 case rows and examine the failed LangGraph responses. [Case-level export](backblaze-frozen-case-results.tsv), [LangGraph failure evidence](backblaze-frozen-langgraph-failures.tsv)

The Databricks JSON export was checked against the recorded scoring rows. It preserves the tool evidence and raw model answers alongside each case. [Case JSON](frozen-evaluation-json/frozen_evaluation_cases.json), [Summary JSON](frozen-evaluation-json/frozen_evaluation_summary.json), [Subgroup JSON](frozen-evaluation-json/clean_model_subgroups.json), [Export manifest](frozen-evaluation-json/manifest.json)

The casebook is the remaining portfolio deliverable. This report completes the core benchmark.
