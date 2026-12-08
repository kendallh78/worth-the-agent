# Worth the Agent?

An interactive case study from Evaluation Integrity Lab. Explore a recorded Backblaze hard-drive evaluation, investigate a KKBox churn evaluation on a five-point budget, then compare your decisions with recorded investigators.

## Run locally

Etiher access [here](https://kendallh78.github.io/worth-the-agent/), or ppen `index.html` in a browser or run `python3 -m http.server 8000` from this directory and open `http://localhost:8000`. 

The site uses recorded aggregate evidence and runs as a static page. The Findings chapter presents the two benchmarks separately and includes methodology and limitations.

## Research and reproduction

| Path | Contents |
| --- | --- |
| [Research guide](research/README.md) | Backblaze Q1 replay and Q2 benchmark notebooks, setup, and results |
| [KKBox workflow](research/kkbox/README.md) | Churn model training, leakage comparison, investigator benchmark, and paced retry cell |
| [Backblaze Q1 evidence](research/frozen-evaluation-json/) and [KKBox replay export](research/kkbox/kkbox-routing-paced-v1.json) | Recorded aggregate evidence and benchmark provenance |

Download the original datasets from the providers linked in the research guides and keep raw records and workspace credentials outside this repository. The Databricks notebooks require access to a writable Unity Catalog schema. The recorded evidence can be explored locally without a Databricks connection.
