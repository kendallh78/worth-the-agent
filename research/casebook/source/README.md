# Evaluation Review Room

The workbench asks when agentic investigation is worth the cost. The workbench replays Backblaze cases and the recorded KKBox five-point audit across four routing strategies. Ambiguous workflows beyond the pilot are labeled as planned.

Build from this directory with Node.js 22.

```sh
npm ci
npm run check
npm run build
npm test
```

Open `dist/index.html` directly. The build embeds the UI, styles, and recorded evidence in one HTML file. The React and TypeScript source uses Recharts for the benchmark and uncertainty plots. The interaction tests execute the production bundle in a DOM fixture.

A case URL supports `?quarter=q1&budget=3&case=FT-34` or `?quarter=q2&budget=1&case=Q2-05`. Q1 contains the full frozen strategy export and three observed fallback recoveries from a separate hybrid run. Q2 contains the aggregate benchmark and exported LangGraph failure traces. The evidence replay distinguishes the first recorded diagnostic from later evidence with unknown ordering. The challenge reads saved Q1 reference evidence and uses deterministic local scoring.

Add `?kkbox=KB-05#kkbox` to open a KKBox case directly. KKBox replay uses the recorded call order from the paced Databricks run.
