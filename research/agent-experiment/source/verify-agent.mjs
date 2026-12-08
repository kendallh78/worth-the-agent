import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {JSDOM,VirtualConsole} from "jsdom";

const html=await readFile(process.argv[2]??"dist-agent/index.html","utf8");
const evidence=JSON.parse(await readFile(new URL("./agent-evidence.json",import.meta.url),"utf8"));
const ids=evidence.rows.map(row=>row.strategy);
assert.equal(new Set(ids).size,4);
for (const row of evidence.rows) {
  assert.equal(row.tool_calls.reduce((sum,tool)=>sum+evidence.costs[tool],0),row.budget_used);
}
assert.deepEqual(evidence.rows.find(row=>row.strategy==="langgraph").tool_calls,["availability","profile","validation"]);

function setup(reduced) {
  const console=new VirtualConsole();
  const errors=[];
  console.on("jsdomError",error=>errors.push(error.message));
  const dom=new JSDOM(html,{url:"https://experiment.test/",runScripts:"dangerously",pretendToBeVisual:true,
    virtualConsole:console,beforeParse(window) {
      window.matchMedia=()=>({matches:reduced,addListener(){},removeListener(){},addEventListener(){},removeEventListener(){}});
      window.ResizeObserver=class{
        constructor(callback){this.callback=callback;this.targets=new Set();}
        observe(node){
          this.targets.add(node);
          queueMicrotask(()=>{
            if(this.targets.has(node))this.callback([{target:node,contentRect:node.getBoundingClientRect()}]);
          });
        }
        unobserve(node){this.targets.delete(node);}
        disconnect(){this.targets.clear();}
      };
      window.DOMMatrixReadOnly=class{m22=1;};
      Object.defineProperty(window.HTMLElement.prototype,"offsetWidth",{get(){return this.className?.includes?.("node")?174:760;}});
      Object.defineProperty(window.HTMLElement.prototype,"offsetHeight",{get(){return this.className?.includes?.("node")?96:390;}});
    }});
  return {dom,document:dom.window.document,errors};
}
const wait=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const button=(doc,text,scope="body")=>[...doc.querySelectorAll(scope+" button")].find(item=>item.textContent.includes(text));
const click=async item=>{assert(item);item.click();await wait(65);};
let {dom,document,errors}=setup(true);
await wait(110);
assert.equal(document.querySelectorAll(".react-flow__node-diagnostic").length,5);
await click(button(document,"Run Experiment"));
assert.match(document.querySelector(".status-display").textContent,/Replay complete/);
assert.match(button(document,"LangGraph",".lanes").textContent,/Subgroup unchecked/);
assert.match(button(document,"Branching rules",".lanes").textContent,/Found the shortfall/);
await click(button(document,"Reveal missed subgroup evidence"));
assert.match(document.querySelector(".evidence-panel").textContent,/8\.9%/);
assert.match(document.querySelector(".evidence-panel").textContent,/97\.4%/);
await click(button(document,"Try it yourself"));
await click(button(document,"Profile signals",".diagnostic-links"));
await click(button(document,"Feature availability",".diagnostic-links"));
await click(button(document,"Subscriber split",".diagnostic-links"));
assert.match(document.querySelector(".status-display").textContent,/0 \/ 5 points/);
assert(button(document,"Subgroup recall",".diagnostic-links").disabled);
await click(button(document,"Submit my investigation"));
assert.match(document.querySelector(".player-result").textContent,/shortfall went unchecked/);
await click(button(document,"Try another path"));
await click(button(document,"Subgroup recall",".diagnostic-links"));
await click(button(document,"Submit my investigation"));
assert.match(document.querySelector(".player-result").textContent,/You found the shortfall/);
assert.deepEqual(errors,[]);
dom.window.close();

({dom,document,errors}=setup(false));
await wait(110);
await click(button(document,"Run Experiment"));
assert.match(document.querySelector(".status-display").textContent,/Replay step 0/);
await wait(850);
assert.match(document.querySelector(".status-display").textContent,/Replay step 1/);
await wait(1700);
assert.match(document.querySelector(".status-display").textContent,/Replay complete/);
assert.deepEqual(errors,[]);
dom.window.close();

console.log("Verified recorded traces, animated replay stages, keyboard-equivalent controls, evidence reveal, and both playable outcomes.");
