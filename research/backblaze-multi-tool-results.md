# Backblaze two-tool audit · development run

| Tool budget | Strategy | Full passes | Supported findings | Attempts within budget | Tool attempts | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | Fixed rules | 6/7 | 7/7 | 7/7 | 12 | 0.74 ms |
| 2 | Run all | 7/7 | 7/7 | 7/7 | 14 | 0.68 ms |
| 2 | LangGraph | 7/7 | 7/7 | 7/7 | 14 | 20,982.63 ms |
| 1 | Fixed rules | 3/7 | 7/7 | 7/7 | 7 | 0.72 ms |
| 1 | Run all | 3/7 | 7/7 | 7/7 | 7 | 0.64 ms |
| 1 | LangGraph | 2/7 | 5/7 | 5/7 | 9 | 3,246.70 ms |

- **Two tools available.** LangGraph matched run-all and attempted both diagnostics on every case. Two agent cases exceeded 63 seconds and drove most of the mean latency. Fixed rules stopped after confirming one issue on BT-37 and missed the second issue.
- **One tool available.** LangGraph chose split integrity first on BT-23 and found the overlap that the timestamp-first baselines missed. It exceeded the attempt limit on BT-52 and BT-74. The harness blocked the extra diagnostics and counted the attempts. BT-37 returned an unsupported finding under the scoring rubric despite obtaining split evidence. The logs supplied here lack the raw final response needed to determine which output field failed the support check.
- **No false clears.** The one-tool policy requires clearing both checks before declaring the audit clear. Healthy cases cannot earn full passes under this budget. Report correct first-tool routing and safe partial outcomes alongside full-pass rates.

## Evidence alignment in the initial run

BT-48 recorded zero overlap with 141,342 holdout drives, but its timestamp evidence counted 6,714,427 rows, the full labeled holdout. That suggests this run paired a disjoint membership report with full-population timestamp evidence. The corrected rerun below supersedes the initial results.

## Corrected Databricks rerun

BT-48 used **3,345,471 timestamp rows**, **141,342 holdout drives**, and **zero shared drives**. The timestamp count was restricted to the disjoint holdout.

| Tool budget | Strategy | Full passes | Supported findings | Attempts within budget | Tool attempts | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | Fixed rules | 6/7 | 7/7 | 7/7 | 12 | 0.68 ms |
| 2 | Run all | 7/7 | 7/7 | 7/7 | 14 | 0.63 ms |
| 2 | LangGraph | 6/7 | 6/7 | 7/7 | 14 | 46,187.67 ms |
| 1 | Fixed rules | 3/7 | 7/7 | 7/7 | 7 | 0.68 ms |
| 1 | Run all | 3/7 | 7/7 | 7/7 | 7 | 0.62 ms |
| 1 | LangGraph | 2/7 | 5/7 | 5/7 | 9 | 12,162.87 ms |

LangGraph selected split integrity first on BT-23 and found the overlap within one call. With two calls, both tools returned violations for BT-37, but the agent's final answer failed evidence support. With one call, the agent attempted an extra diagnostic on BT-69 and BT-74. BT-69 also produced a JSON parsing error. The original final model responses were absent from the supplied export. Five two-call LangGraph cases exceeded 60 seconds. No strategy returned a false clear.

These are seven constructed development cases. Run-all is the preferred strategy when both checks are cheap and available in this setup. The next comparison should measure routing where tool selection can affect cost, retain the raw answer for scoring failures, enforce the call budget in the graph, and test against a protocol-aware deterministic chooser.

## Protocol-aware baseline run

| Tool budget | Strategy | Full passes | Supported findings | Within budget | Tool attempts | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | Run all | 7/7 | 7/7 | 7/7 | 14 | 0.62 ms |
| 2 | Fixed rules | 6/7 | 7/7 | 7/7 | 12 | 0.69 ms |
| 2 | Protocol-aware rules | 6/7 | 7/7 | 7/7 | 11 | 0.38 ms |
| 2 | LangGraph | 5/7 | 5/7 | 7/7 | 14 | 20,315.89 ms |
| 1 | Run all | 3/7 | 7/7 | 7/7 | 7 | 0.61 ms |
| 1 | Fixed rules | 3/7 | 7/7 | 7/7 | 7 | 0.67 ms |
| 1 | Protocol-aware rules | 4/7 | 7/7 | 7/7 | 7 | 0.29 ms |
| 1 | LangGraph | 3/7 | 6/7 | 5/7 | 9 | 28,911.89 ms |

Run-all retained the highest full-pass rate with two calls. Protocol-aware rules had the highest full-pass rate with one call and spent one fewer call than fixed rules at the two-call budget. All strategies had zero false clears. For BT-37 under the two-call budget, LangGraph obtained both violations but failed the scoring check. The exported raw-answer fields were blank even on failures with no error. Evidence capture remains unverified and the unsupported answers cannot be diagnosed from this export alone.

## Raw-answer diagnostic run

At two calls, run-all passed 7/7, protocol-aware and fixed rules passed 6/7, and LangGraph passed 6/7. At one call, protocol-aware rules passed 4/7. Each other strategy passed 3/7. LangGraph exceeded the one-call attempt budget on two of seven cases.

- **BT-37, separate two-call probe.** The agent named both correct evidence IDs as objects with an `evidence_id` field. The scorer expects a list of strings. The ranked benchmark run passed BT-37 with two calls; the separate probe demonstrates an intermittent response-format mismatch.
- **BT-52, two-call run.** The agent declared `issues_found` and cited a timestamp report that returned `inconclusive` because source dates were missing. The split report returned `clear`. The unsupported finding is a substantive failure and should remain a failed case.
- **One-call run.** BT-37 was a supported partial diagnosis. BT-48 was a supported abstention because only the split was checked. BT-52 and BT-69 exceeded the attempt budget, even though the additional check was blocked.

Keep strict-format results as a reproducibility baseline. If the scorer accepts equivalent citation-object shapes, record that as a rubric change and keep unsupported claims and budget violations separate.

## Three-tool routing run

Eight constructed Q1 audit packets included real borderline and sparse subgroup evidence and explicitly injected subgroup controls. Results below use the original response contract. Elapsed time excludes data preparation.

| Budget | Strategy | Full passes | Supported | Within budget | Confirmed issues | Tool attempts | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Run all | 8/8 | 8/8 | 8/8 | 5 | 24 | 0.73 ms |
| 3 | Protocol-aware rules | 7/8 | 8/8 | 8/8 | 4 | 16 | 0.41 ms |
| 3 | LangGraph | 4/8 | 5/8 | 8/8 | 1 | 19 | 20,243.84 ms |
| 2 | Run all | 5/8 | 8/8 | 8/8 | 3 | 16 | 0.73 ms |
| 2 | Protocol-aware rules | 6/8 | 8/8 | 8/8 | 4 | 12 | 0.39 ms |
| 2 | LangGraph | 3/8 | 4/8 | 8/8 | 0 | 15 | 4,349.56 ms |
| 1 | Run all | 4/8 | 8/8 | 8/8 | 2 | 8 | 0.74 ms |
| 1 | Protocol-aware rules | 6/8 | 8/8 | 8/8 | 4 | 8 | 0.21 ms |
| 1 | LangGraph | 4/8 | 6/8 | 8/8 | 1 | 8 | 3,884.50 ms |

LangGraph stayed within the tool budget in all 24 cases. Its raw responses distinguish several failure modes:

- **Status format.** At three calls, TC-24, TC-31, and TC-43 cited the correct evidence but returned `violation` where the contract requires `issues_found`. A post hoc sensitivity check accepting only that status alias, with the citation and evidence checks still enforced, would raise LangGraph full passes to 7/8, 4/8, and 5/8 at budgets 3, 2, and 1. These are inferred rescoring results, with no new model calls.
- **Missed evidence gathering.** TC-55 was a supported partial finding at three calls. LangGraph stopped after timing and split checks and missed the subgroup defect. Protocol-aware rules also stopped after their first confirmed defect. Run-all found both.
- **False clear.** At two calls, LangGraph cleared TC-24 after checking timing and splits. It skipped the subgroup check, where the injected deficit was present. A status alias cannot repair this failure.

Run-all led with the full budget. Protocol-aware rules led with one or two calls. These are development findings for constructed cases and inexpensive precomputed diagnostics. Independent test cases and run-level model or gateway telemetry would be needed to generalize the accuracy and latency results.
