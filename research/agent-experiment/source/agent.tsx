import {useEffect, useState} from "react";
import {createRoot} from "react-dom/client";
import {
  Background, BaseEdge, Handle, Position, ReactFlow, getBezierPath,
} from "@xyflow/react";
import type {Edge, EdgeProps, Node, NodeProps} from "@xyflow/react";
import {AnimatePresence, motion, useReducedMotion} from "motion/react";
import fixture from "./agent-evidence.json";
import "@xyflow/react/dist/style.css";
import "./agent.css";

type Tool = "profile" | "availability" | "validation" | "subgroup";
type Strategy = "run_all" | "branching_rules" | "supervised_router" | "langgraph";
type Phase = "ready" | "running" | "results" | "player";
type Evidence = {status: string; [key: string]: unknown};
type Trace = {strategy: Strategy; tool_calls: Tool[]; budget_used: number; issues: Tool[]; finding: string; full_pass: boolean};
const rows = fixture.rows as Trace[];
const reference = fixture.evidence as Record<Tool,Evidence>;
const tools: Tool[] = ["profile","availability","validation","subgroup"];
const descriptors: Record<Tool,{name:string; signal:string; index:string}> = {
  profile:{name:"Profile signals",signal:"Orient the audit",index:"01"},
  availability:{name:"Feature availability",signal:"Check source dates",index:"02"},
  validation:{name:"Subscriber split",signal:"Check cohort overlap",index:"03"},
  subgroup:{name:"Subgroup recall",signal:"Check alert coverage",index:"04"},
};
const order: Strategy[] = ["run_all","branching_rules","supervised_router","langgraph"];
const strategyInfo: Record<Strategy | "visitor",{name:string; color:string}> = {
  run_all:{name:"Fixed order",color:"#6edfff"},
  branching_rules:{name:"Branching rules",color:"#a9f77a"},
  supervised_router:{name:"Logistic router",color:"#ffd491"},
  langgraph:{name:"LangGraph",color:"#c9a8ff"},
  visitor:{name:"Your path",color:"#ff8cbd"},
};
const rowByStrategy = Object.fromEntries(rows.map(row => [row.strategy,row])) as Record<Strategy,Trace>;
const total = fixture.budget;
function pointsUsed(path: Tool[]) {return path.reduce((points,tool)=>points+fixture.costs[tool],0);}
function describes(tool: Tool) {
  switch(tool) {
    case "profile": return "Uneven alerts were flagged. That signal suggests checking subgroup recall, and it does not establish a defect by itself.";
    case "availability": return "Zero future transaction sources were found in the clean feature window. The latest contributing transaction was February 28, one day before the cutoff.";
    case "validation": return "No subscriber appeared in both training and holdout. The declared subscriber-disjoint split passed this check.";
    case "subgroup": return "At the fixed alert threshold, only 8.9% of churners with observed auto-renew were detected, compared with 97.4% in the pooled comparison group. This is a descriptive result from the recorded cohort.";
  }
}
function fitPositions(narrow: boolean) {
  return narrow ? {
    start:{x:160,y:16},profile:{x:160,y:129},availability:{x:10,y:248},
    validation:{x:304,y:248},subgroup:{x:160,y:385},
  } : {
    start:{x:17,y:166},profile:{x:235,y:34},availability:{x:478,y:34},
    validation:{x:478,y:277},subgroup:{x:235,y:277},
  };
}
type AuditNode = Node<{
  node: Tool | "start"; visited: (Strategy | "visitor")[]; chosen: boolean;
  exposed: boolean; eligible: boolean;
}, "diagnostic">;
type PathEdge = Edge<{color: string; active: boolean; offset: number; pulse: boolean}, "signal">;
const positions = [Position.Left,Position.Right,Position.Top,Position.Bottom];

function DiagnosticNode({data}: NodeProps<AuditNode>) {
  const {node,visited,chosen,exposed,eligible}=data;
  const tool=node==="start"?null:node;
  return <div className={`diagnostic-node ${tool?"":"start-node"} ${chosen?"selected":""} ${eligible?"available":""} ${exposed?"exposed":""}`}>
    {positions.map(position=><Handle key={`s-${position}`} type="source" id={`s-${position}`} position={position}/>)}
    {positions.map(position=><Handle key={`t-${position}`} type="target" id={`t-${position}`} position={position}/>)}
    <div className="node-kicker"><span>{tool ? descriptors[tool].index : "INPUT"}</span>
      {tool && <span className="node-cost">{fixture.costs[tool]} pt</span>}</div>
    <strong>{tool ? descriptors[tool].name : "Churn report"}</strong>
    <span className="node-description">{tool ? descriptors[tool].signal : "Shared starting evidence"}</span>
    <div className="strand-set" aria-hidden="true">{visited.map(strategy =>
      <span key={strategy} style={{background:strategyInfo[strategy].color}}/>)}</div>
  </div>;
}
function Signal({id,sourceX,sourceY,targetX,targetY,sourcePosition,targetPosition,data}: EdgeProps<PathEdge>) {
  const offset=data?.offset ?? 0;
  const xShift=sourcePosition===Position.Top || sourcePosition===Position.Bottom ? offset : 0;
  const yShift=xShift===0 ? offset : 0;
  const endX=targetPosition===Position.Top || targetPosition===Position.Bottom ? offset : 0;
  const endY=endX===0 ? offset : 0;
  const [path]=getBezierPath({sourceX:sourceX+xShift,sourceY:sourceY+yShift,
    targetX:targetX+endX,targetY:targetY+endY,sourcePosition,targetPosition,curvature:.27});
  const active=data?.active ?? false;
  const color=data?.color ?? "#2c4964";
  return <g>
    <BaseEdge id={id} path={path} style={{stroke:color,strokeWidth:active?2.8:1.2,opacity:active?.85:.43}}/>
    {active && data?.pulse && <circle r={3.6} fill={color} className="signal-dot">
      <animateMotion dur=".58s" path={path} fill="freeze" />
    </circle>}
  </g>;
}
const nodeTypes={diagnostic:DiagnosticNode};
const edgeTypes={signal:Signal};
function routeEdges(path: Tool[], strategy: Strategy | "visitor", offset: number,
                    layout: ReturnType<typeof fitPositions>, active: boolean, highlight: boolean, runId: number): PathEdge[] {
  return path.map((target,index)=>{
    const source=index===0?"start":path[index-1];
    const from=layout[source], to=layout[target];
    const dx=to.x-from.x,dy=to.y-from.y;
    const sourceSide=Math.abs(dx)>Math.abs(dy) ? (dx>0?Position.Right:Position.Left) :
      (dy>0?Position.Bottom:Position.Top);
    const targetSide={left:Position.Right,right:Position.Left,top:Position.Bottom,bottom:Position.Top}[sourceSide];
    const pulse=highlight && index===path.length-1;
    return {id:`${strategy}-${source}-${target}-${offset}-${active?runId:"idle"}-${pulse?"pulse":""}`,
      source,target,sourceHandle:`s-${sourceSide}`,targetHandle:`t-${targetSide}`,
      type:"signal",focusable:false,selectable:false,
      data:{color:active?strategyInfo[strategy].color:"#496681",active,offset,pulse}};
  });
}

function App() {
  const [phase,setPhase]=useState<Phase>("ready");
  const [tick,setTick]=useState(0);
  const [runId,setRunId]=useState(0);
  const [selected,setSelected]=useState<Tool|null>(null);
  const [focus,setFocus]=useState<Strategy|null>(null);
  const [visitor,setVisitor]=useState<Tool[]>([]);
  const [visitorDone,setVisitorDone]=useState(false);
  const [showRaw,setShowRaw]=useState(false);
  const [narrow,setNarrow]=useState(()=>window.innerWidth<690);
  const reduced=useReducedMotion();
  useEffect(()=>{
    const query=window.matchMedia("(max-width: 689px)");
    const change=()=>setNarrow(query.matches);
    query.addEventListener("change",change);
    return()=>query.removeEventListener("change",change);
  },[]);
  useEffect(()=>{
    if(phase!=="running") return;
    if(reduced){setTick(3);setPhase("results");return;}
    const timers=[1,2,3].map((step)=>window.setTimeout(()=>{
      setTick(step);
      if(step===3)setPhase("results");
    },step*790));
    return()=>timers.forEach(clearTimeout);
  },[phase,runId,reduced]);

  function start() {
    setPhase("running");setTick(0);setRunId(id=>id+1);setFocus(null);
    setSelected(null);setShowRaw(false);setVisitor([]);setVisitorDone(false);
  }
  function startVisitor() {
    setPhase("player");setTick(3);setSelected(null);setFocus(null);
    setVisitor([]);setVisitorDone(false);setShowRaw(false);
  }
  const layout=fitPositions(narrow);
  const player=phase==="player";
  const remaining=total-pointsUsed(visitor);
  const pathFor=(strategy:Strategy)=>rowByStrategy[strategy].tool_calls.slice(0,tick);
  const canInspect=(tool:Tool)=>player
    ? visitor.includes(tool)||visitorDone
    : phase==="results" || order.some(strategy=>pathFor(strategy).includes(tool));
  const eligible=(tool:Tool)=>player&&!visitorDone&&!visitor.includes(tool)&&fixture.costs[tool]<=remaining;
  function inspect(tool:Tool) {
    setShowRaw(false);
    if(eligible(tool)) setVisitor(path=>[...path,tool]);
    setSelected(tool);
  }
  const nodes=(["start",...tools] as const).map((node):AuditNode=>{
    const visited:(Strategy|"visitor")[]=node==="start"?[]:order.filter(strategy=>pathFor(strategy).includes(node));
    if(node!=="start" && visitor.includes(node)) visited.push("visitor");
    return {id:node,position:layout[node],type:"diagnostic",draggable:false,selectable:false,
      ariaLabel:node==="start"?"Churn report":descriptors[node].name,
      data:{node,visited,chosen:selected===node,exposed:node!=="start"&&canInspect(node),
            eligible:node!=="start"&&eligible(node)}};
  });
  const edges=order.flatMap((strategy,index)=>{
    const offset=(index-1.5)*5;
    if(focus && focus!==strategy) return [];
    const all=rowByStrategy[strategy].tool_calls;
    return [
      ...routeEdges(all,strategy,offset,layout,false,false,runId),
      ...routeEdges(pathFor(strategy),strategy,offset,layout,true,!reduced&&phase==="running",runId+tick),
    ];
  }).concat(routeEdges(visitor,"visitor",13,layout,true,!reduced&&player&&!visitorDone,visitor.length));
  const visitorFound=visitor.includes("subgroup");
  const queried=selected&&canInspect(selected);
  const usedBy=selected ? order.filter(strategy=>pathFor(strategy).includes(selected)) : [];
  const strategyMisses=phase==="results" || (player&&visitorDone);
  const graphKey=narrow?"compact":"wide";

  return <main className="experiment">
    <header className="masthead">
      <a className="brand" href="#top"><span aria-hidden="true" className="brand-mark">⌬</span> Evaluation Integrity Lab</a>
      <span className="mast-meta">Recorded experiment <span> / </span> KKBox KB-03</span>
    </header>
    <section id="top" className="intro">
      <div><p className="eyebrow"><span className="live-mark"/> Subscription churn · investigation replay</p>
        <h1>The Agent<br className="hero-break"/> Experiment<span className="title-period">.</span></h1>
        <p className="tagline">Just because you can use an agent, should you?</p>
      </div>
      <div className="brief">
        <span className="panel-code">CASE KB-03 <span>05 POINTS</span></span>
        <p>{fixture.summary}</p>
        <div className="main-actions">
          <button type="button" className="primary" onClick={start} disabled={phase==="running"}>
            <span aria-hidden="true">▶</span> {phase==="running"?"Experiment running":phase==="results"?"Replay experiment":"Run Experiment"}</button>
          <button type="button" className="secondary" onClick={startVisitor}>Try it yourself</button>
        </div>
      </div>
    </section>
    <section className="workbench" aria-label="Investigation network">
      <div className="board-header">
        <div><span className="panel-code">DIAGNOSTIC NETWORK</span>
          <h2>{player?"Rewrite the investigation":"Race the investigators"}</h2></div>
        <div className="status-display" role="status">
          <span className={`status-light ${phase==="running"?"running":""}`}/>
          {player ? `${remaining} / ${total} points left` : phase==="running" ? `Replay step ${tick} / 3`
            : phase==="results" ? "Replay complete" : "Ready to replay"}</div>
      </div>
      <div className="board-grid">
        <div className="graph-panel">
          <ReactFlow key={graphKey} nodes={nodes} edges={edges} nodeTypes={nodeTypes} edgeTypes={edgeTypes}
            fitView fitViewOptions={{padding:narrow?.12:.13,maxZoom:1.05}}
            minZoom={.2} maxZoom={1.1} nodesDraggable={false} nodesConnectable={false}
            panOnDrag={false} panOnScroll={false} zoomOnScroll={false} zoomOnPinch={false}
            zoomOnDoubleClick={false} elementsSelectable={false}
            proOptions={{hideAttribution:true}}
            onNodeClick={(_,node)=>{if (node.id!=="start") inspect(node.id as Tool);}}
            onNodeMouseEnter={(_,node)=>{
              if (!player && phase==="results" && node.id!=="start") {
                setSelected(node.id as Tool);setShowRaw(false);
              }
            }}>
            <Background gap={19} size={1.2} color="#33516a"/>
          </ReactFlow>
          <div className="graph-foot"><span>Animation shows recorded check order, not elapsed time.</span>
            <span>{player?"Select a diagnostic below or on the graph.":"Color identifies strategy."}</span></div>
        </div>
        <aside className="evidence-panel" aria-label="Evidence inspector">
          <span className="panel-code">{player?"YOUR INVESTIGATION":"EVIDENCE INSPECTOR"}</span>
          <AnimatePresence mode="wait" initial={false}>
            <motion.div key={`${selected??"empty"}-${queried?"yes":"no"}-${player?"player":"replay"}`}
              initial={{opacity:0,y:reduced?0:7}} animate={{opacity:1,y:0}} exit={{opacity:0}}
              transition={{duration:reduced?0:.17}}>
              {selected ? <>
                <h3>{descriptors[selected].name}</h3>
                {queried ? <>
                  <p className={`evidence-state ${selected==="subgroup"?"warn":""}`}>
                    {reference[selected].status==="violation"?"Confirmed shortfall":reference[selected].status==="clear"?"Check clear":"Orientation only"}</p>
                  {selected==="subgroup" && <div className="recall-pair"><div><strong>8.9%</strong><span>Auto-renew recall</span></div>
                    <div><strong>97.4%</strong><span>Other subscribers</span></div></div>}
                  <p>{describes(selected)}</p>
                  {strategyMisses && selected==="subgroup" && <p className="miss-callout">LangGraph left this check unrun in KB-03.</p>}
                  {!player && <p className="small muted">Visited by {usedBy.length ? usedBy.map(name=>strategyInfo[name].name).join(", ") : "none of the recorded paths"}.</p>}
                  <button type="button" className="text-button" aria-expanded={showRaw} onClick={()=>setShowRaw(value=>!value)}>
                    {showRaw?"Hide":"View"} evidence payload</button>
                  {showRaw && <pre>{JSON.stringify(reference[selected],null,2)}</pre>}
                </> : <p>{player?"Run this check to unlock its evidence.":"This evidence becomes available when a recorded path reaches the check or the replay ends."}</p>}
              </> : <>
                <h3>{phase==="results"?"What was left behind?":player?"Choose your next check":"One report. Four paths."}</h3>
                <p>{phase==="results"?"Inspect the subgroup node to see what the fixed-order and LangGraph paths missed.":player
                  ?"Spend your five points on evidence. A profile is a clue; only a diagnostic can confirm an issue."
                  :"Start the replay to watch each architecture spend the same budget on a different sequence of checks."}</p>
                {phase==="results" && <button type="button" className="text-button" onClick={()=>inspect("subgroup")}>Reveal missed subgroup evidence</button>}
              </>}
            </motion.div>
          </AnimatePresence>
          <div className="diagnostic-links" role="group" aria-label={player?"Choose a diagnostic":"Inspect a diagnostic"}>
            {tools.map(tool=><button key={tool} type="button" aria-pressed={selected===tool}
              disabled={player && !visitorDone && !eligible(tool) && !visitor.includes(tool)}
              onClick={()=>inspect(tool)}>{descriptors[tool].name}{player&&!visitorDone? ` · ${fixture.costs[tool]}`:""}</button>)}
          </div>
          {player && <div className="player-result">
            {!visitorDone ? <button className="primary" type="button" disabled={!visitor.length} onClick={()=>setVisitorDone(true)}>Submit my investigation</button>
              : <div role="status"><h3>{visitorFound?"You found the shortfall":"The shortfall went unchecked"}</h3>
                <p>{visitorFound?"You reached the subgroup evidence LangGraph missed.":"The checks you ran leave the release inconclusive. The subgroup check would have uncovered a recall deficit."}</p>
                <button type="button" className="text-button" onClick={startVisitor}>Try another path</button></div>}
            <p className="small muted">{visitor.length?visitor.map(tool=>descriptors[tool].name).join(" → "):"Your path is empty."}</p>
          </div>}
        </aside>
      </div>
      <div className="lanes" aria-label="Investigator budgets">
        {order.map(strategy=>{
          const row=rowByStrategy[strategy],path=pathFor(strategy),left=total-pointsUsed(path);
          const done=phase==="results"||player;
          return <button key={strategy} type="button" className="lane" aria-pressed={focus===strategy}
            onClick={()=>setFocus(value=>value===strategy?null:strategy)}>
            <span className="lane-top"><span className="lane-name"><i style={{background:strategyInfo[strategy].color}}/>{strategyInfo[strategy].name}</span>
              <strong>{left}<small> / 5</small></strong></span>
            <span className="budget-track">{Array.from({length:total},(_,i)=><i key={i} style={{background:i<left?strategyInfo[strategy].color:undefined}}/>)}</span>
            <span className="lane-status">{done?(row.issues.includes("subgroup")?"Found the shortfall":"Subgroup unchecked")
              :path.length?descriptors[path[path.length-1]].name:"Ready"}</span>
          </button>;
        })}
      </div>
    </section>
    <section className="closing">
      <div><p className="panel-code">WHAT THIS CASE DEMONSTRATES</p><h2>A five-point budget makes the path matter.</h2>
        <p>Branching rules and the logistic router reached the subgroup check. LangGraph observed uneven alerts and spent its final two points on the split. This case shows how tool selection changes the evidence an investigator can report.</p></div>
      <details><summary>Provenance and evidence limits</summary>
        <p>Recorded KKBox case KB-03 from the paced five-point benchmark. The audit is a constructed packet using real churn aggregates. Recall is descriptive at a fixed threshold. Graph movement is a replay of tool calls, with no model reasoning or live calls.</p>
        <p><a href="../casebook/index.html?kkbox=KB-03#kkbox">Full evaluation workbench</a></p></details>
    </section>
    <footer><span>Evaluation Integrity Lab</span><span>KKBox recorded traces · KB-03</span></footer>
  </main>;
}

const root=document.getElementById("root");
if(!root)throw new Error("Missing app root.");
createRoot(root).render(<App/>);
