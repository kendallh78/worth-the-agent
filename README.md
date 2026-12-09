# Worth the Agent?

In this interactive case study, explore a recorded Backblaze hard-drive evaluation, investigate a KKBox churn evaluation on a five-point budget, then compare your decisions with recorded investigators.

## Interactive demo

[Open the live demo](https://kendallh78.github.io/worth-the-agent/). The [standalone website](docs/index.html) lives in this repository alongside the research.

To preview the site locally, run `python3 -m http.server 8000 --directory docs` from the repository root and open [the local preview](http://127.0.0.1:8000/).

The site uses recorded aggregate evidence and runs as a static page. The Findings chapter presents the two benchmarks separately and includes methodology and limitations.

## Research and reproduction

| Path | Contents |
| --- | --- |
| [Backblaze Q1 replay](research/backblaze/q1.py) | Ingest Q1 hard-drive data, fit the paired models, prepare diagnostics, and run the evaluation that produced case FT-21 |
| [Backblaze Q2 benchmark](research/backblaze/q2.py) | Prepare the later-quarter data and run the frozen three-strategy validation |
| [KKBox benchmark](research/kkbox/churn-audit.py) | Fit paired subscription-churn models and run the paced five-point investigator comparison |
| [Recorded results](research/results/README.md) | Tables, methodology, and limitations for both studies |
| [Backblaze evidence](research/results/backblaze-evidence.json) and [KKBox evidence](research/results/kkbox-evidence.json) | Recorded case results, aggregate evidence, and provenance |

Download the Q1 and Q2 2024 ZIPs from [Backblaze Hard Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data). For [KKBox Subscriber Churn](https://www.kaggle.com/competitions/kkbox-churn-prediction-challenge/data), extract `train_v2.csv`, `transactions.csv`, and `transactions_v2.csv` into a Unity Catalog volume. Keep raw records and credentials outside this repository.

Import the notebook for the run you want to reproduce and set its path, schema, and endpoint options. The notebooks use Spark, scikit-learn, and MLflow. Agent runs also use LangChain, LangGraph, langchain-openai, Pydantic, and the Databricks SDK. Leave the endpoint blank for the deterministic Backblaze runs. The KKBox notebook separates the offline baselines from the paced five-point cell. For Backblaze, the optional [export cell](research/backblaze/export-results.py) saves results from a completed notebook run.
