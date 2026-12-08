import {build} from "esbuild";
import {mkdir, writeFile} from "node:fs/promises";
import {dirname, resolve} from "node:path";

const target = resolve(process.argv[2] || "dist-agent/index.html");
const {outputFiles} = await build({
  entryPoints:["agent.tsx"], bundle:true, minify:true, outdir:"dist-agent", write:false,
  format:"iife", platform:"browser", legalComments:"inline",
});
const js = outputFiles.find(file=>file.path.endsWith(".js")).text.replace(/<\/script/gi,"<\\/script");
const css = outputFiles.find(file=>file.path.endsWith(".css")).text;
await mkdir(dirname(target), {recursive:true});
await writeFile(target,`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>The Agent Experiment · Evaluation Integrity Lab</title><meta name="description" content="Replay four architectures on one recorded KKBox investigation and try your own path."><style>${css}</style></head><body><div id="root"></div><script>${js}</script></body></html>`);
