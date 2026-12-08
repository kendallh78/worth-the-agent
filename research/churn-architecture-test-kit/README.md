# Subscription churn architecture test kit

This kit compares four ways to **choose which diagnostic to run next** in a synthetic subscription-churn evaluation audit. All strategies share inputs, allowed tools, and a deterministic evidence grader. The optional LangGraph policy selects the tools. The evidence grader derives the final finding for every strategy. This experiment isolates routing from response formatting.

## What's included

- `churn_lab.py` generates the development and twelve fresh test packets, runs the architecture comparison, and exports JSON. It is also a Databricks Python source notebook.
- `churn_model_pilot.py` is the earlier synthetic churn modeling experiment. It separately trains clean and deliberately leaky logistic regressions on matched cohorts. This is the predictive ML example. Its scores are separate from the router benchmark.
- `verify.py` checks the frozen case recipes, evidence verdicts, support for abstention, budget limits, and the full-budget reference.
- `local-baseline.json` and `local-model-pilot.json` preserve observed offline results with scikit-learn 1.5.1.

## Run locally

Use Python 3.11 or 3.12.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python verify.py
python churn_model_pilot.py
python churn_lab.py --out churn-results.json
```

The default comparison runs without an endpoint. For a live LangGraph smoke test using an OpenAI-compatible chat model, install `requirements-agent.txt`, configure `OPENAI_API_KEY` in your environment and `OPENAI_BASE_URL` if your provider needs it, then run:

```sh
python -m pip install -r requirements-agent.txt
python churn_lab.py --endpoint YOUR_MODEL --budget 3 --out churn-agent-results.json
```

Omit `--budget 3` for the full comparison. Only the available synthetic case context and retrieved evidence are sent to the endpoint. The expected findings stay inside the scorer. No credentials belong in the script or output file.

## Run in your Databricks workspace

1. Import `churn_lab.py` as a **Python notebook**. A folder named **Churn Architecture Test** keeps it separate from the Backblaze notebooks. The notebook generates its fixtures in memory. There is no ZIP or dataset to upload into Unity Catalog.
2. For offline baselines, use compute with scikit-learn available. To add LangGraph, ensure the model libraries from `requirements-agent.txt` and the Databricks SDK are present. In your existing environment these are the same LangGraph and LangChain OpenAI versions used for the Backblaze hybrid run. If needed, install them in a notebook cell with `%pip install scikit-learn==1.5.1 langgraph==1.2.25 langchain-openai==1.8.6 pydantic==2.13.3 databricks-sdk`.
3. Run the first cell to create widgets. Leave `model_endpoint` blank for the three offline baselines. For LangGraph, set it to `system.ai.gpt-oss-120b`. Start with `audit_budget = 3` to test a single budget, then set it to `all` for the complete comparison.
4. Set `output_path` to a writable location such as `/Volumes/workspace/evaluation_integrity_lab/raw/exports/churn-agent-results.json`. Pick a new name for each run. Run the main cell. It prints the summary and saves the case evidence in the JSON.

## What is being compared

| Strategy | Routing policy |
| --- | --- |
| Run-all | Runs all affordable confirmation checks in a fixed order. It skips the optional orientation tool. |
| Branching rules | Reads the noisy profile and routes using the symptoms and stated deployment protocol. |
| Supervised router | Trains a logistic regression on separate development recipe/tool pairs to predict whether a check will reveal a violation. |
| LangGraph | Chooses the next check from public context and retrieved evidence. A common controller enforces budget and rejects unavailable tools. |

Profile costs one point. Each confirmation check costs two. At seven points every strategy can afford full coverage. A healthy case can only be cleared after all three confirmation checks return clear. Missing evidence produces a request, and a partial investigation can still receive credit for confirmed issues. The subgroup fixture uses a declared 20-point recall-gap rule and minimum support, so its status is an operational fixture label rather than a statistical inference.

The frozen test recipes are disjoint from the development recipes, while using the same synthetic mechanisms. Timings measure the in-memory comparison and endpoint calls where applicable. Point costs are simulated. Treat the suite as a routing pilot rather than evidence about real subscribers, unseen root-cause mechanisms, or billed cost.

The baseline run completed 108 case-budget comparisons. Full-budget run-all passed 12/12. The live LangGraph path has not been executed.
