import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {JSDOM, VirtualConsole} from "jsdom";

const html=await readFile(process.argv[2] ?? "dist/index.html","utf8");
const sleep=()=>new Promise(resolve=>setTimeout(resolve,35));
async function open(query=""){
  const errors=[];
  const virtualConsole=new VirtualConsole();
  virtualConsole.on("jsdomError",err=>errors.push(err.message));
  const dom=new JSDOM(html,{
    url:"https://workbench.test/"+query, runScripts:"dangerously",pretendToBeVisual:true,virtualConsole,
    beforeParse(window){
      window.matchMedia=()=>({matches:true,addListener(){},removeListener(){}});
      window.ResizeObserver=class{observe(){} unobserve(){} disconnect(){}};
      window.HTMLElement.prototype.scrollIntoView=function(){};
    },
  });
  await sleep();
  return {dom,document:dom.window.document,errors};
}
const buttons=(section,text)=>[...section.querySelectorAll("button")].find(node=>node.textContent.includes(text));
const call=(section,name)=>section.querySelector(`button[aria-label="${name}"]`);
const click=async (node)=>{assert(node);node.click();await sleep();};
let {dom,document,errors}=await open();
let challenge=document.querySelector("#challenge");
await click(call(challenge,"1 diagnostic call"));
challenge=document.querySelector("#challenge");
assert.match(dom.window.location.search,/budget=1/);
await click(buttons(challenge,"Split integrity"));
assert.equal(buttons(challenge,"Subgroup recall").disabled,true);
await click(buttons(challenge,"Run investigation"));
assert.match(challenge.textContent,/Missed in this investigation: Subgroup recall/);
await click(buttons(challenge,"Split integrity"));
await click(buttons(challenge,"Subgroup recall"));
await click(buttons(challenge,"Run investigation"));
assert.match(challenge.textContent,/You found all recorded issues/);
await click(buttons(challenge,"Compare recorded strategies"));
assert.equal(document.querySelectorAll("#explore .run-card").length,3);
assert.match(dom.window.location.search,/case=FT-34/);
assert.deepEqual(errors,[]);
dom.window.close();

({dom,document,errors}=await open("?quarter=q1&budget=3&case=FT-34"));
const explorer=document.querySelector("#explore");
assert.match(explorer.textContent,/JSON fallback recovered this case/);
await click(buttons(explorer,"Replay evidence"));
assert.match(explorer.textContent,/Additional evidence · order unavailable/);
assert.deepEqual(errors,[]);
dom.window.close();

({dom,document,errors}=await open("?quarter=q2&budget=1&case=Q2-05"));
assert.match(document.querySelector("#explore").textContent,/False clear/);
assert.match(document.querySelector("#explore").textContent,/Missed evidence: Subgroup recall/);
assert.equal(document.querySelectorAll("#explore .run-card").length,1);
assert.match(document.querySelector("#subgroups").textContent,/9.4 to 39.3 percentage points/);
const model=document.querySelector("#subgroups select");
model.value="HGST HUH721212ALN604";
model.dispatchEvent(new dom.window.Event("change",{bubbles:true}));
await sleep();
assert.match(document.querySelector("#subgroups").textContent,/An adjusted interval was not reported/);
assert.deepEqual(errors,[]);
dom.window.close();

({dom,document,errors}=await open("?kkbox=KB-05"));
const kkbox=document.querySelector("#kkbox");
assert.equal(kkbox.querySelectorAll(".run-card").length,4);
assert.equal(kkbox.querySelector("select").value,"KB-05");
const stored=JSON.parse(await readFile(new URL("./evidence.json", import.meta.url),"utf8")).kkbox;
const kkboxRows=stored.cases.filter(row=>row.case_id==="KB-05");
for (const card of kkbox.querySelectorAll(".run-card")) {
  const names={"Run-all":"run_all","Branching rules":"branching_rules",
    "Logistic-regression router":"supervised_router","LangGraph":"langgraph"};
  const row=kkboxRows.find(r=>r.strategy===names[card.querySelector("h3").textContent]);
  const labels={profile:"Profile signals",availability:"Feature availability",validation:"Subscriber split",subgroup:"Subgroup recall"};
  assert.deepEqual([...card.querySelectorAll(".trace-step strong")].map(node=>node.textContent),
    row.tool_calls.map(tool=>labels[tool]));
}
const kkboxSelect=kkbox.querySelector("select");
kkboxSelect.value="KB-10";
kkboxSelect.dispatchEvent(new dom.window.Event("change",{bubbles:true}));
await sleep();
assert.match(dom.window.location.search,/kkbox=KB-10/);
assert.match(kkbox.textContent,/Retrieve feature source dates and the prediction cutoff/);
assert.equal(kkbox.querySelectorAll("tbody tr").length,4);
assert.deepEqual(errors,[]);
dom.window.close();

console.log("Verified Backblaze and KKBox deep links, recorded check order, evidence requests, budgets, and subgroup uncertainty.");
