# The Agent Experiment

This vertical slice uses React, TypeScript, React Flow, and Motion. All tool choices and evidence for the four recorded paths come from KKBox case KB-03.

Use Node.js 22 and run:

```sh
npm ci
npm run check
npm run build
npm test
```

Open `dist-agent/index.html` directly or serve it on a static host. The bundle includes its recorded evidence and needs no backend. Keep the broader Backblaze/KKBox workbench at `../casebook/index.html` relative to the deployed experiment page if you want the provenance section’s full-workbench link to resolve.

The visitor's path uses deterministic scoring on the recorded evidence, with two points per confirmation and one point for orientation. The playback cadence represents the recorded order of decisions. It does not represent elapsed time.
