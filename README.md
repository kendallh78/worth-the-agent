# Worth the Agent?

An interactive case study from Evaluation Integrity Lab. Explore a recorded Backblaze hard-drive evaluation, investigate a KKBox churn evaluation on a five-point budget, then compare your decisions with recorded investigators.

## Run locally

Open `index.html` in a browser or run `python3 -m http.server 8000` from this directory and open `http://localhost:8000`.

The site uses recorded aggregate evidence and runs as a static page. The Findings chapter presents the two benchmarks separately and includes methodology and limitations.

## Research and reproduction

| Path | Contents |
| --- | --- |
| [Research guide](research/README.md) | Backblaze data sources, Databricks notebook order, evaluation design, and run instructions |
| [KKBox workflow](research/kkbox/README.md) | Churn model training, leakage comparison, investigator benchmark, and paced retry cell |
| [Frozen benchmark outputs](research/frozen-evaluation-json/) | Aggregate evidence, case results, subgroup metrics, and provenance |
| [Synthetic churn test kit](research/churn-architecture-test-kit/README.md) | Local fixtures, baseline comparisons, and verification |
| [Review room source](research/casebook/source/) and [Agent Experiment source](research/agent-experiment/source/) | Earlier interactive prototypes with build instructions and dependency lockfiles |

Download the original datasets from the providers linked in the research guides and keep raw records and workspace credentials outside this repository. The Databricks notebooks require access to a writable Unity Catalog schema. The recorded evidence can be explored locally without a Databricks connection.
