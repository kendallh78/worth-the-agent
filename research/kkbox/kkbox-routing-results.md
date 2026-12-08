# KKBox architecture routing · Databricks baselines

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

All runs stayed within budget and produced zero false clears, invalid actions, or execution errors. Costs are simulated diagnostic points, not charges or equal-spend comparisons. The initial baseline run used no model calls. The first live comparison below uses the same packets, point budgets, and shared scorer. [Paired KKBox evidence](kkbox-paired-results.md), [Routing cell](kkbox_architecture_cell.py)

## First live LangGraph run

| Point budget | Strategy | Full passes | Confirmed issues | First diagnostic hit | Execution errors | Points spent | Chat invocations | Mean strategy elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Branching rules | 6/12 | 6/10 | 6/7 | 0 | 36 | 0 | 0.018 ms |
| 3 | LangGraph | 2/12 | 4/10 | 4/7 | 2 | 32 | 23 | 2,406.119 ms |
| 5 | Branching rules | 10/12 | 10/10 | 6/7 | 0 | 60 | 0 | 0.021 ms |
| 5 | LangGraph | 1/12 | 2/10 | 2/7 | 9 | 23 | 24 | 1,385.812 ms |

These are end-to-end pass counts, with execution errors scored as failures. The five-point LangGraph run stopped on execution errors in nine cases, so its apparent latency improvement and lower spend do not establish higher efficiency. The aggregate does not identify whether those errors came from the endpoint, response parsing, or another part of the execution path. Inspect saved case-level error types and reproduce a single failure before changing the routing policy or interpreting the run as a clean measure of routing quality.

### Rate-limit diagnosis

All 11 execution failures were `OpenAIRateLimitError`, including nine of twelve five-point runs. These failures cannot be attributed to the routing decision. A [separate paced retry cell](kkbox_rate_limit_retry_cell.py) preserves the unpaced results, reuses the same evidence and scorer, counts provider attempts and retries, and stops issuing calls when the endpoint remains limited. The live result is recorded below.

## Paced five-point comparison

| Strategy | Full passes | Confirmed issues | First diagnostic hit | Points spent | Model calls | Mean elapsed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Branching rules | 10/12 | 10/10 | 6/7 | 60 | 0 | 0.020 ms |
| Supervised router | 8/12 | 8/10 | 5/7 | 60 | 0 | 0.614 ms |
| LangGraph | 8/12 | 8/10 | 4/7 | 60 | 36 | 11,723.46 ms |
| Run-all | 6/12 | 6/10 | 3/7 | 48 | 0 | 0.016 ms |

Every strategy completed all 12 investigations with zero execution errors, false clears, or invalid actions. At equal point spend, branching rules found all expected issues. LangGraph tied the logistic-regression router on supported issues and full passes, with a lower first-diagnostic hit total. Run-all used fewer points because it skipped the orientation check, and its fixed order missed four issues at this budget.

The LangGraph latency includes intentionally added pacing and any retry waits. The verified export recorded 36 logical model calls and 36 provider attempts, with zero retries, rate limits, or deferred invocations. [Case-level export](kkbox-routing-paced-v1.json) This run used one outcome per case on the same constructed packets. Its results support branching rules at five points for this workload and do not establish how the policies would rank on independent churn failure mechanisms.
