# Backblaze Q1 2024 · temporal leakage results

The first Databricks model comparison used 149,529 training sample rows per model and the same 6,714,427 labeled holdout rows, including 1,409 positive prediction rows from 256 distinct drives. The holdout positive rate was 0.0210%. The model inputs come from the public [Backblaze Drive Stats archive](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data).

| Metric | Clean | Deliberately leaky |
| --- | ---: | ---: |
| Approximate average precision | 0.012919 | 0.030113 |
| Recall at the fixed 1% score threshold | 20.87% | 28.67% |
| False alert rows per 1,000 negative rows | 2.038 | 2.181 |
| Holdout rows with a future-dated input snapshot | 0 | 6,714,427 |

Approximate average precision was 2.33 times as high with future snapshots, an absolute increase of 0.01719. The date audit traced the violation to the input snapshot used for prediction. For example, rows predicted on March 1 used March 2 source readings in the leaky condition. The advantage reflects deliberately introduced future information. Recall and false alerts are measured per prediction row. Repeated rows near the same drive failure can contribute multiple alerts.

**Provenance.** Results were transcribed from the Databricks output shared in chat. That output did not include an MLflow run ID. The example audit rows omit drive identifiers, so rows with matching model and dates can represent different drives.

## Blind timestamp audit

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

## Clean-model subgroup audit

The Databricks run evaluated the clean holdout at the fixed 1% score threshold. Recall is measured per distinct failed drive with at least one timely alert. The cohort contained 256 distinct failed drives. Two drive models met the prespecified minimum of 30 failed drives in both the model group and its comparator. Both comparisons were inconclusive at the prespecified 10-point recall-gap margin.

| Drive model | Detected / failed drives | Drive recall | Other models' recall | Adjusted interval for the shortfall |
| --- | ---: | ---: | ---: | ---: |
| ST12000NM0008 | 8 / 37 | 21.6% | 27.4% | −21.3 to +25.9 percentage points |
| TOSHIBA MG07ACA14TA | 0 / 37 | 0.0% | 31.1% | +9.4 to +39.3 percentage points |

The Toshiba group had no detected failures and 0.0077 false alerts per 1,000 negative rows at this threshold. It is a priority for investigation. The adjusted lower bound falls below the prespecified 10-point margin, so this run does not establish a shortfall of that size. Use it as the real borderline case. Smaller groups can exercise insufficient support. A confirmed-deficit case should use additional data or an explicitly injected control with independently checked expectations.
