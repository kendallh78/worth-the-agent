# Typed response candidate · Backblaze frozen packets

| Budget | Contract | Strict passes | Evidence-based passes | Format failures | Unsupported conclusions | Missed issues | Mean elapsed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Free text | 6/10 | 7/10 | 3 | 2 | 0 | 18,302.90 ms |
| 3 | Typed tool | 6/10 | 6/10 | 4 | 0 | 0 | 40,902.37 ms |
| 2 | Free text | 4/10 | 4/10 | 2 | 4 | 2 | 4,374.54 ms |
| 2 | Typed tool | 6/10 | 6/10 | 1 | 0 | 1 | 4,335.39 ms |
| 1 | Free text | 4/10 | 5/10 | 3 | 1 | 3 | 3,594.57 ms |
| 1 | Typed tool | 5/10 | 5/10 | 0 | 0 | 3 | 3,545.13 ms |

Both versions stayed within budget and recorded zero false clears under the frozen scorer. Format-rejected answers are counted separately from unsupported conclusions. The typed-only candidate improved the two-call results but did not improve strict passes at full budget, where it more than doubled mean latency.

## Response channel diagnosis

All five format failures put schema-valid content in the text channel. Four were bare JSON, and FT-58 prefixed the JSON with an AuditAnswer heading. A local offline check validated the schema and confirmed that all five answers agreed with the recorded evidence.

Accepting only bare JSON after the same schema and grounding checks would recover FT-03, FT-34, and FT-70 at three calls and FT-88 at two calls, yielding **9/10**, **7/10**, and **5/10** on saved candidate outputs at budgets 3, 2, and 1. These are offline sensitivity scores. No model calls or runtime changes were measured. FT-58 would remain rejected by the narrow fallback.

## Decision and provenance

Keep the deterministic operating recommendation. A bounded bare-JSON fallback is a candidate for an independent-quarter validation after the contract is frozen.

The paired historical comparison reused ten Q1 packets and the same grader with Unity Gateway model alias `system.ai.gpt-oss-120b`. The typed candidate used LangChain 1.5.2, LangGraph 1.2.25, langchain-openai 1.8.6, and Pydantic 2.13.3. Case specification SHA-256 was `98a5bc86ff8ca2f48d393b81de3e5daf6163ce1334161dfccbe8c813923c3f7a`. Elapsed time excludes Spark evidence preparation. The model alias does not identify a fixed backend release. [Original benchmark](backblaze-frozen-benchmark-report.md)

## Live hybrid integration run

The frozen `hybrid-bare-json-v1` contract was run against the same 10 Q1 packets per budget. The exported case rows match the summary. [Case export](backblaze-hybrid-q1-case-export.tsv)

| Budget | Native strict | Hybrid strict | Accepted fallbacks | Model calls | Diagnostic attempts | Mean strategy time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 6/10 | 9/10 | 3 | 37 | 27 | 11,028.16 ms |
| 2 | 8/10 | 8/10 | 1 | 30 | 20 | 10,835.90 ms |
| 1 | 5/10 | 5/10 | 1 | 20 | 10 | 3,563.04 ms |

At three calls, the fallback recovered FT-03, FT-34, and FT-88. FT-70 remained a format failure with an empty exported response. The two other accepted fallbacks were evidence-supported abstentions on healthy cases with insufficient checks for a clear verdict. They did not earn full passes. Across 30 investigations the scorer recorded no unsupported conclusions or false clears, and all runs stayed within the diagnostic budget.

The native and hybrid columns compare the same responses within this run. Differences in timing against the prior typed-only run are observations across separate calls, so they cannot establish that fallback parsing changed latency. Run-all remains the full-budget default at 10/10. This Q1 rerun verifies the integration; independent-quarter validation remains pending.
