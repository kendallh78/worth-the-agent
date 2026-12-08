import {build} from "esbuild";
import {mkdir, writeFile} from "node:fs/promises";
import {dirname, resolve} from "node:path";
const target = resolve(process.argv[2] || "dist/index.html");
const {outputFiles} = await build({
  entryPoints:["app.tsx"], bundle:true, minify:true, outdir:"dist", write:false,
  format:"iife", platform:"browser", legalComments:"inline",
});
const js = outputFiles.find(file=>file.path.endsWith(".js")).text.replace(/<\/script/gi,"<\\/script");
const css = outputFiles.find(file=>file.path.endsWith(".css")).text;
await mkdir(dirname(target), {recursive:true});
await writeFile(target,`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Evaluation Review Room · Evaluation Integrity Lab</title><meta name="description" content="Try a Backblaze evaluation audit and replay the recorded investigator decisions."><style>${css}</style></head><body><div id="root"></div><script>${js}</script></body></html>`);
