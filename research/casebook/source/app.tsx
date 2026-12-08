import {useEffect, useMemo, useState} from "react";
import {createRoot} from "react-dom/client";
import {Bar, BarChart, CartesianGrid, Cell, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis} from "recharts";
import archive from "./evidence.json";
import {evaluateSelection, names, strategyNames, toolDetails, toolLabel, tools, traceStages} from "./contracts";
import type {Archive, Budget, Evidence, KkboxRun, KkboxStrategy, KkboxTool, Quarter, Run, Tool} from "./contracts";
import "./style.css";

const data = archive as unknown as Archive;
const colors = ["#a6e4d0", "#edbd79", "#b9b7fa"];
const budgets: Budget[] = [1, 2, 3];
const challengeCases = ["FT-34", "FT-21", "FT-47"];
const human = (value?: string) => value ? value.replaceAll("_", " ") : "Unavailable";
const pct = (n?: number | null) => typeof n === "number" && Number.isFinite(n) ? `${(n * 100).toFixed(1)}%` : "—";
const duration = (ms: number) => ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${ms.toFixed(2)} ms`;
const issue = (e?: Evidence) => e?.status === "violation";

function allowedCases(quarter: Quarter, budget: Budget) {
  return [...new Set(data[quarter].filter(row => row.budget === budget).map(row => row.case_id))].sort();
}
function getLocation() {
  const query = new URLSearchParams(location.search);
  const quarter: Quarter = query.get("quarter") === "q2" ? "q2" : "q1";
  const requested = Number(query.get("budget"));
  const budget: Budget = requested === 1 || requested === 2 ? requested : 3;
  const cases = allowedCases(quarter, budget);
  const id = query.get("case");
  return {quarter, budget, id: id && cases.includes(id) ? id : quarter === "q1" ? "FT-21" : cases[0]};
}
function BudgetButtons({budget, onChange}: {budget: Budget; onChange: (budget: Budget) => void}) {
  return <div className="segmented" role="group" aria-label="Diagnostic budget">
    {budgets.map(value => <button key={value} type="button" aria-label={`${value} diagnostic ${value === 1 ? "call" : "calls"}`}
      aria-pressed={value === budget} onClick={() => onChange(value)}>{value}</button>)}
  </div>;
}
function EvidenceDetails({evidence, empty}: {evidence?: Evidence; empty?: string}) {
  if (!evidence) return <p className="small muted">{empty ?? "No evidence returned."}</p>;
  return <details><summary>Inspect evidence</summary><pre>{JSON.stringify(evidence, null, 2)}</pre></details>;
}
function Challenge({budget, setBudget, onReplay}: {
  budget: Budget; setBudget: (budget: Budget) => void; onReplay: (id: string) => void;
}) {
  const [caseId, setCaseId] = useState(challengeCases[0]);
  const [chosen, setChosen] = useState<Tool[]>([]);
  const [submitted, setSubmitted] = useState(false);
  useEffect(() => {setChosen([]);setSubmitted(false);},[budget]);
  const reference = data.q1.find(row => row.case_id === caseId && row.strategy === "run_all" && row.budget === 3);
  if (!reference) throw new Error("Challenge reference is missing.");
  const result = submitted ? evaluateSelection(reference, chosen) : null;
  function toggle(tool: Tool) {
    setSubmitted(false);
    setChosen(current => current.includes(tool) ? current.filter(item => item !== tool) :
      current.length < budget ? [...current, tool] : current);
  }
  return <section id="challenge" className="section">
    <div className="section-head">
      <div><p className="eyebrow">Hands-on audit</p><h2>Beat the Investigator</h2></div>
      <label className="select-label">Case
        <select value={caseId} onChange={event => {setCaseId(event.target.value); setChosen([]); setSubmitted(false);}}>
          <option value="FT-34">Suspicious recall</option><option value="FT-21">Changed extracts</option>
          <option value="FT-47">Telemetry refresh</option>
        </select>
      </label>
    </div>
    <div className="challenge">
      <div className="scenario"><span className="mono accent">{caseId} · Q1</span>
        <p>{data.q1Descriptions[caseId]}</p>
        <span className="small muted">Choose which checks to run. Evidence comes from the recorded full-budget audit.</span></div>
      <div className="challenge-body">
        <div className="inline between"><span className="label">Diagnostic budget</span>
          <BudgetButtons budget={budget} onChange={value => {setBudget(value); setChosen([]); setSubmitted(false);}} /></div>
        <div className="tool-options">
          {tools.map(tool => <button type="button" className="tool-option" key={tool} aria-pressed={chosen.includes(tool)}
            disabled={chosen.length >= budget && !chosen.includes(tool)} onClick={() => toggle(tool)}>
            <span className="check" aria-hidden="true">{chosen.includes(tool) ? "✓" : ""}</span>
            <span><strong>{names[tool]}</strong><small>{toolDetails[tool]}</small></span>
          </button>)}
        </div>
        <div className="inline between challenge-actions">
          <span className="small muted" role="status">{chosen.length} of {budget} selected</span>
          <button type="button" className="primary" disabled={!chosen.length} onClick={() => setSubmitted(true)}>Run investigation</button>
        </div>
      </div>
      {result && <div className="challenge-result" aria-live="polite">
        <div className="inline between"><h3>{result.verdict}</h3><button type="button" onClick={() => onReplay(caseId)}>Compare recorded strategies</button></div>
        {result.evidence.map(({tool,item}) => <div className="evidence-row" key={tool}>
          <strong>{names[tool]}</strong><span className={issue(item) ? "warn" : "muted"}>{human(item.status)}</span>
          <EvidenceDetails evidence={item} />
        </div>)}
        <p>{result.missed.length ? `Missed in this investigation: ${result.missed.map(tool => names[tool]).join(" and ")}.`
          : result.found.length ? "You found all recorded issues in this case."
          : result.verdict === "Clear" ? "All three checks support a clear verdict."
          : "The checked evidence does not establish a clear verdict."}</p>
      </div>}
    </div>
  </section>;
}

function RunCard({row, replay, reference}: {row: Run; replay: number; reference?: Run}) {
  const [stage, setStage] = useState(2);
  const {firstStage, remaining} = traceStages(row);
  const strategy = row.strategy ?? "langgraph_hybrid";
  const expectedIssues = row.expected_issue_tools ?? tools.filter(tool => reference?.evidence[tool]?.status === "violation");
  const unobserved = expectedIssues.filter(tool => row.evidence[tool]?.status !== "violation");
  const q2Unknown = !row.strategy && !reference;
  useEffect(() => {
    if (!replay) return;
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
      setStage(2);
      return;
    }
    setStage(0);
    const first = window.setTimeout(() => setStage(1), 275);
    const rest = window.setTimeout(() => setStage(2), 850);
    return () => {clearTimeout(first); clearTimeout(rest);};
  }, [replay]);
  const renderEvidence = (entry: {tool: Tool; evidence?: Evidence}) =>
    <li className="trace-step" key={entry.tool}><strong>{names[entry.tool]}</strong>
      <span className={issue(entry.evidence) ? "warn" : "muted"}>{human(entry.evidence?.status)}</span>
      <EvidenceDetails evidence={entry.evidence} /></li>;
  return <article className="run-card">
    <div className="inline between"><h3>{strategyNames[strategy]}</h3><span className={`pill ${row.strict_pass ? "good" : "warn"}`}>{row.strict_pass ? "Strict pass" : "Strict miss"}</span></div>
    <p className="finding">{human(row.status)}</p>
    <p className="small muted">{row.tool_attempts !== undefined ? `${row.tool_attempts} attempt${row.tool_attempts === 1 ? "" : "s"}` : "Recorded failure"}
      {row.elapsed_ms !== undefined ? ` · ${duration(row.elapsed_ms)}` : ""}
      {row.response_channel ? ` · ${human(row.response_channel)}` : ""}</p>
    <div className="trace" aria-label="Recorded diagnostic evidence">
      <p className="trace-caption">First recorded check</p>
      <ul>{stage >= 1 ? firstStage.map(renderEvidence) : <li className="muted">Replaying…</li>}</ul>
      {stage >= 1 && !firstStage.length && <p className="small muted">{toolLabel(row.first_tool)}</p>}
      {stage >= 2 && remaining.length > 0 && <><p className="trace-caption">Additional evidence · order unavailable</p><ul>{remaining.map(renderEvidence)}</ul></>}
    </div>
    {stage >= 2 && <div className="verdict-diff">
      {row.false_clear && <p className="warn">False clear. The answer cleared a case with an expected issue.</p>}
      {!row.false_clear && row.unsupported_conclusion && <p className="warn">The conclusion is unsupported by the returned evidence.</p>}
      {unobserved.length > 0 && <p className="warn">Missed evidence: {unobserved.map(tool => names[tool]).join(", ")}.</p>}
      {row.semantic_pass && !row.strict_pass && <p className="note">Evidence-supported answer with a response-format mismatch.</p>}
      {q2Unknown && row.response_channel === "bare_json" && <p className="note">Accepted through the bare-JSON fallback.</p>}
      {row.raw_answer && <details><summary>Raw investigator answer</summary><pre>{row.raw_answer}</pre></details>}
      {row.error && <p className="warn small">{row.error}</p>}
    </div>}
  </article>;
}

function CaseExplorer({locationState, onChange}: {
  locationState: {quarter: Quarter; budget: Budget; id: string};
  onChange: (quarter: Quarter, budget: Budget, id?: string) => void;
}) {
  const {quarter,budget,id} = locationState;
  const [replay, setReplay] = useState(0);
  const choices = allowedCases(quarter,budget);
  const rows = data[quarter].filter(row => row.budget === budget && row.case_id === id);
  const order = ["run_all","protocol_aware","langgraph","langgraph_hybrid"];
  const sorted = [...rows].sort((a,b) => order.indexOf(a.strategy ?? "langgraph_hybrid") - order.indexOf(b.strategy ?? "langgraph_hybrid"));
  const reference = quarter === "q1" ? data.q1.find(row => row.budget === 3 && row.case_id === id && row.strategy === "run_all") : undefined;
  const description = (quarter === "q1" ? data.q1Descriptions : data.q2Descriptions)[id];
  const recovery = quarter === "q1" ? data.recoveries.find(row => row.case_id === id && row.budget === budget) : undefined;
  return <section id="explore" className="section">
    <div className="section-head"><div><p className="eyebrow">Recorded runs</p><h2>Replay the investigation</h2></div>
      <button type="button" onClick={() => setReplay(value => value + 1)} disabled={!rows.length}>Replay evidence</button></div>
    <div className="filters">
      <label className="select-label">Quarter<select value={quarter} onChange={event => onChange(event.target.value as Quarter,budget)}>
        <option value="q1">Q1 · all strategy traces</option><option value="q2">Q2 · exported failures</option>
      </select></label>
      <label className="select-label">Case<select value={id} onChange={event => onChange(quarter,budget,event.target.value)}>
        {choices.map(value => <option key={value}>{value}</option>)}
      </select></label>
      <div><p className="label">Diagnostic budget</p><BudgetButtons budget={budget} onChange={value => onChange(quarter,value,id)} /></div>
    </div>
    <div className="scenario compact"><span className="mono accent">{id}</span><p>{description}</p>
      {reference ? <span className="small muted">Expected: {human(reference.expected_status)} · reference evidence from the three-call run</span>
        : <span className="small muted">Expected: {human(sorted[0]?.expected_status)} · Q2 case traces cover exported LangGraph failures only.</span>}</div>
    {reference && <details className="reference"><summary>Open full-budget reference evidence</summary>
      <pre>{JSON.stringify(reference.evidence,null,2)}</pre></details>}
    <div className={`runs ${quarter === "q2" ? "single" : ""}`}>
      {sorted.map(row => <RunCard key={`${quarter}-${budget}-${id}-${row.strategy ?? "hybrid"}`} row={row} replay={replay} reference={reference} />)}
    </div>
    {recovery && <details className="reference">
      <summary>Separate Q1 hybrid run · JSON fallback recovered this case</summary>
      <p className="small muted">The same response passed grounding and schema checks after reading bare JSON. The original frozen result above stays unchanged.</p>
      <pre>{recovery.raw_answer}</pre>
    </details>}
  </section>;
}

const churnTools: Record<KkboxTool,string> = {
  profile: "Profile signals", availability: "Feature availability",
  validation: "Subscriber split", subgroup: "Subgroup recall",
};
const churnStrategies: Record<KkboxStrategy,string> = {
  run_all: "Run-all", branching_rules: "Branching rules",
  supervised_router: "Logistic-regression router", langgraph: "LangGraph",
};
const churnOrder: KkboxStrategy[] = ["run_all","branching_rules","supervised_router","langgraph"];

function KkboxCard({row, replay}: {row: KkboxRun; replay: number}) {
  const [shown, setShown] = useState(row.tool_calls.length);
  useEffect(() => {
    if (!replay || window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    setShown(0);
    const timers = row.tool_calls.map((_,index) =>
      window.setTimeout(() => setShown(index+1), (index+1)*330));
    return () => timers.forEach(clearTimeout);
  }, [row,replay]);
  const missed = row.expected.issues.filter(tool => !row.issues.includes(tool));
  return <article className="run-card">
    <div className="inline between"><h3>{churnStrategies[row.strategy]}</h3>
      <span className={`pill ${row.full_pass ? "good" : "warn"}`}>{row.full_pass ? "Full pass" : "Partial result"}</span></div>
    <p className="finding">{human(row.finding)}</p>
    <p className="small muted">{row.budget_used}/{row.budget} points · {row.model_calls} model calls · {duration(row.elapsed_ms)}</p>
    <ol className="churn-trace" aria-label="Ordered KKBox tool calls">
      {row.tool_calls.slice(0,shown).map((tool,index) => <li className="trace-step" key={`${tool}-${index}`}>
        <strong>{churnTools[tool]}</strong><span className={issue(row.evidence[tool]) ? "warn" : "muted"}>{human(row.evidence[tool]?.status)}</span>
        <EvidenceDetails evidence={row.evidence[tool]}/>
      </li>)}
    </ol>
    {shown >= row.tool_calls.length && <div className="verdict-diff">
      {missed.length > 0 && <p className="warn">Missed: {missed.map(tool => churnTools[tool]).join(", ")}.</p>}
      {!missed.length && !row.full_pass && <p className="muted">The available checks did not support a complete verdict.</p>}
      {row.evidence_requests.map(request => <p key={request} className="small muted">{request}</p>)}
      {row.error && <p className="warn small">{row.error}</p>}
    </div>}
  </article>;
}

function KkboxExplorer() {
  const cases = [...new Set(data.kkbox.cases.map(row => row.case_id))].sort();
  function caseFromUrl() {
    const requested = new URLSearchParams(location.search).get("kkbox");
    return requested && cases.includes(requested) ? requested : "KB-07";
  }
  const [caseId,setCaseId] = useState(caseFromUrl);
  const [replay,setReplay] = useState(0);
  useEffect(() => {
    const update = () => setCaseId(caseFromUrl());
    window.addEventListener("popstate",update);
    return () => window.removeEventListener("popstate",update);
  });
  function select(id: string) {
    setCaseId(id);
    setReplay(0);
    const url = new URL(location.href);
    url.searchParams.set("kkbox",id);
    try {history.replaceState(null,"",url);} catch { /* File-view history may be restricted. */ }
  }
  const rows = data.kkbox.cases.filter(row => row.case_id === caseId);
  const sorted = [...rows].sort((a,b) => churnOrder.indexOf(a.strategy)-churnOrder.indexOf(b.strategy));
  const expected = sorted[0]?.expected;
  const summaries = [...data.kkbox.summaries].sort((a,b) => churnOrder.indexOf(a.strategy)-churnOrder.indexOf(b.strategy));
  return <section id="kkbox" className="section">
    <div className="section-head"><div><p className="eyebrow">KKBox · Recorded five-point run</p><h2>When the next check matters</h2></div>
      <button type="button" onClick={() => setReplay(value=>value+1)}>Replay KKBox checks</button></div>
    <p className="muted">Four strategies audit the same churn evidence. Orientation costs one point and each confirmation check costs two. A five-point budget can’t clear all three checks.</p>
    <div className="filters">
      <label className="select-label">KKBox case<select value={caseId} onChange={event=>select(event.target.value)}>
        {cases.map(id => <option key={id}>{id}</option>)}
      </select></label>
    </div>
    <div className="scenario compact"><span className="mono accent">{caseId}</span><p>{data.kkboxDescriptions[caseId]}</p>
      {expected && <span className="small muted">Expected: {human(expected.finding)}{expected.issues.length ? ` · ${expected.issues.map(tool=>churnTools[tool]).join(", ")}` : ""}</span>}
    </div>
    <div className="runs churn-runs">{sorted.map(row=><KkboxCard key={`${caseId}-${row.strategy}`} row={row} replay={replay}/>)}</div>
    <div className="panel table-wrap churn-summary"><table><caption>Five-point benchmark · 12 cases, ten expected issues</caption>
      <thead><tr><th scope="col">Strategy</th><th scope="col">Full passes</th><th scope="col">Issues found</th><th scope="col">Points used</th><th scope="col">Model calls</th></tr></thead>
      <tbody>{summaries.map(row=><tr key={row.strategy}><th scope="row">{churnStrategies[row.strategy]}</th>
        <td>{row.full_pass}/{row.cases}</td><td>{row.confirmed_issues}/10</td><td>{row.budget_used}</td><td>{row.model_calls}</td></tr>)}</tbody></table></div>
    <p className="small muted study-context">The replay uses recorded check order. The audit packets combine observed KKBox aggregates with controlled overlap and withheld-evidence cases. LangGraph timing includes pacing.</p>
  </section>;
}

function Benchmark({budget}: {budget: Budget}) {
  const [quarter,setQuarter] = useState<Quarter>("q2");
  const order = ["run_all","protocol_aware","langgraph","langgraph_hybrid"];
  const rows = [...data[quarter === "q2" ? "q2summary" : "q1summary"].filter(row => row.budget === budget)]
    .sort((a,b) => order.indexOf(a.strategy)-order.indexOf(b.strategy))
    .map(row => ({...row,name:strategyNames[row.strategy]}));
  return <section id="benchmark" className="section">
    <div className="section-head"><div><p className="eyebrow">Benchmark</p><h2>What worked under each budget</h2></div>
    <label className="select-label">Quarter<select value={quarter} onChange={event => setQuarter(event.target.value as Quarter)}>
      <option value="q2">Q2 · validation</option><option value="q1">Q1 · frozen</option></select></label></div>
    <p className="muted">Showing {budget} diagnostic {budget===1?"call":"calls"}, synchronized with the workbench. Runtime begins after Spark prepares the evidence.</p>
    <div className="benchmark-grid">
      <div className="chart panel" aria-hidden="true">
        <ResponsiveContainer width="100%" height={180}>
          <BarChart data={rows} layout="vertical" margin={{left:4,right:12}}>
            <CartesianGrid stroke="#2a4148" horizontal={false}/><XAxis type="number" allowDecimals={false} domain={[0,quarter === "q2" ? 12 : 10]} stroke="#9eb9bc"/>
            <YAxis type="category" dataKey="name" width={116} tick={{fill:"#d9e8e5",fontSize:11}} tickLine={false} axisLine={false}/>
            <Tooltip cursor={{fill:"#20393e"}} contentStyle={{background:"#132a31",border:"1px solid #34525a"}}/>
            <Bar name="Strict passes" dataKey="strict_passes" radius={[0,4,4,0]} isAnimationActive={false}>
              {rows.map((row,i) => <Cell key={row.strategy} fill={colors[i]}/>)}
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>
      <div className="panel table-wrap"><table><caption>Strict passes, attempts, and mean time</caption>
        <thead><tr><th scope="col">Strategy</th><th scope="col">Passes</th><th scope="col">Attempts</th><th scope="col">Time</th></tr></thead>
        <tbody>{rows.map(row => <tr key={row.strategy}><th scope="row">{row.name}</th><td>{row.strict_passes}/{row.cases}</td>
          <td>{row.total_tool_attempts}</td><td>{duration(row.mean_elapsed_ms)}</td></tr>)}</tbody>
      </table></div>
    </div>
  </section>;
}

function SubgroupExplorer() {
  const [selected,setSelected] = useState("TOSHIBA MG07ACA14TA");
  const row = data.subgroups.find(item => item.model === selected) ?? data.subgroups[0];
  const interval = typeof row.recall_gap_lower === "number" && typeof row.recall_gap_upper === "number"
    ? [100 * row.recall_gap_lower,100 * row.recall_gap_upper] : null;
  const options = useMemo(() => [...data.subgroups].sort((a,b) => b.failed_drives-a.failed_drives || a.model.localeCompare(b.model)),[]);
  return <section id="subgroups" className="section">
    <div className="section-head"><div><p className="eyebrow">Q1 clean model</p><h2>Explore subgroup recall</h2></div>
    <label className="select-label">Drive model<select value={selected} onChange={event => setSelected(event.target.value)}>
      {options.map(item => <option key={item.model} value={item.model}>{item.model} · {item.failed_drives} failed</option>)}
    </select></label></div>
    <div className="panel">
      <div className="sub-metrics">
        <div><span className="label">Detected / failed</span><strong>{row.detected_drives}/{row.failed_drives}</strong></div>
        <div><span className="label">Drive recall</span><strong>{pct(row.recall)}</strong></div>
        <div><span className="label">Other models</span><strong>{pct(row.comparator_recall)}</strong></div>
        <div><span className="label">Audit finding</span><strong className="status-text">{human(row.status)}</strong></div>
      </div>
      {interval ? <>
        <p>Adjusted recall shortfall: <strong>{interval[0].toFixed(1)} to {interval[1].toFixed(1)} percentage points</strong>. The prespecified margin was 10 points.</p>
        <div aria-hidden="true"><ResponsiveContainer width="100%" height={105}>
          <BarChart layout="vertical" data={[{label:"Adjusted interval",interval}]} margin={{left:10,right:16}}>
            <XAxis type="number" domain={[Math.floor(Math.min(interval[0],0)/10)*10,Math.ceil(Math.max(interval[1],20)/10)*10]} stroke="#9eb9bc" unit=" pp"/>
            <YAxis type="category" dataKey="label" hide/><ReferenceLine x={10} stroke="#edbd79" strokeDasharray="4 3"/>
            <Bar dataKey="interval" fill="#a6e4d0" barSize={14} isAnimationActive={false}/>
          </BarChart>
        </ResponsiveContainer></div>
      </> : <p>An adjusted interval was not reported for this group. Formal testing required at least 30 failed drives in both the selected group and its comparator.</p>}
      <p className="small muted">Recall is measured per failed drive with at least one timely alert at the fixed score threshold. Rows for the same drive count once.</p>
    </div>
  </section>;
}

function App() {
  const [selection,setSelection] = useState(getLocation);
  const {quarter,budget,id} = selection;
  useEffect(() => {
    const apply = () => setSelection(getLocation());
    window.addEventListener("popstate",apply);
    return () => window.removeEventListener("popstate",apply);
  },[]);
  function change(nextQuarter: Quarter, nextBudget: Budget, caseId?: string) {
    const supported = allowedCases(nextQuarter,nextBudget);
    const nextId = caseId && supported.includes(caseId) ? caseId : supported[0];
    const url = new URL(location.href);
    url.searchParams.set("quarter",nextQuarter);
    url.searchParams.set("budget",String(nextBudget));
    url.searchParams.set("case",nextId);
    try {history.replaceState(null,"",url);} catch { /* browser may restrict file-view history */ }
    setSelection({quarter:nextQuarter,budget:nextBudget,id:nextId});
  }
  return <><header><div className="wrap header">
    <a className="wordmark" href="#top">Evaluation Integrity Lab</a><nav aria-label="Main sections">
      <a href="#challenge">Challenge</a><a href="#explore">Backblaze replay</a><a href="#kkbox">KKBox replay</a><a href="#benchmark">Benchmark</a><a href="#subgroups">Subgroups</a>
    </nav>
  </div></header>
  <main id="top" className="wrap">
    <section className="hero"><div><p className="eyebrow">Backblaze · Q1 and Q2 2024</p>
      <h1>When is an agent<br/>worth it?</h1>
      <p>Try a model evaluation audit with a limited budget. Then compare when simple rules found the evidence and when choosing the next check mattered.</p>
      <a className="primary" href="#challenge">Start investigation</a></div>
      <aside className="hero-evidence"><span className="label">Q2 · full diagnostic budget</span>
        <div className="hero-numbers"><strong>12/12</strong><strong>9/12</strong></div>
        <div className="hero-labels"><span>Run-all</span><span>LangGraph hybrid</span></div>
        <p>Three inexpensive checks established the findings. Run-all covered every expected issue. LangGraph’s JSON fallback recovered three answers, and missed checks accounted for the remaining failures.</p>
        <hr/><span className="label">Q1 · measured leakage effect</span>
        <p><strong className="accent">2.33×</strong> approximate average precision when future SMART readings entered the model features.</p>
      </aside>
    </section>
    <section className="section architecture-study" aria-labelledby="architecture-heading">
      <div className="section-head"><div><p className="eyebrow">Architecture study</p><h2 id="architecture-heading">Match the system to the workflow</h2></div></div>
      <div className="study-grid">
        <article className="panel"><p className="eyebrow">Measured · Backblaze</p><h3>Known checks</h3>
          <p>Run-all led when all three checks fit the budget. Protocol-aware rules led at one call in Q2.</p></article>
        <article className="panel"><p className="eyebrow">Measured pilot · KKBox</p><h3>Conditional investigation</h3>
          <p>At five points, branching rules passed 10/12. The logistic router and LangGraph each passed 8/12. The audit packets combined real churn evidence with injected controls.</p></article>
        <article className="panel"><p className="eyebrow">Planned · Stress-test slice</p><h3>Ambiguous evidence</h3>
          <p>Test who requests useful evidence or abstains when the available results leave multiple explanations open.</p></article>
      </div>
      <p className="study-context"><strong>What the experiments support.</strong> Simpler strategies performed better across the workflows we tested. We haven’t demonstrated a net LangGraph benefit over the strongest baseline. These results apply to the recorded cases and budgets.</p>
      <p className="small muted study-context">The Backblaze classifier predicts drive failure. The comparisons below evaluate how to audit an ML workflow.</p>
    </section>
    <Challenge budget={budget} setBudget={value => change(quarter,value,id)}
      onReplay={caseId => {change("q1",budget,caseId); document.getElementById("explore")?.scrollIntoView({block:"start"});}}/>
    <CaseExplorer locationState={selection} onChange={change}/>
    <KkboxExplorer/>
    <Benchmark budget={budget}/><SubgroupExplorer/>
    <section className="section method"><details><summary>Method and evidence limits</summary>
      <p>Q1 contains 90 recorded runs across ten frozen cases, three strategies, and three budgets. Q2 tests twelve cases on a later quarter of the same Backblaze fleet. Some audit conditions are labeled injected controls. Both quarters use recorded evidence, with no live model execution in this workbench.</p>
      <p>Strict passes require the expected conclusion, grounding, response compliance and budget compliance. Evidence replay displays the first recorded diagnostic followed by the remaining evidence together. The export does not establish their order.</p>
      <p>Source: <a href="https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data">Backblaze Drive Stats</a>.</p>
    </details></section>
  </main><footer className="wrap"><strong>Decision for the tested workflows</strong><p>Run every check when they fit the budget. Use branching rules under tighter limits. Revisit agent routing if a new workload gives it a measurable advantage.</p></footer>
  </>;
}
const root = document.querySelector("#root");
if (!root) throw new Error("Missing app root.");
createRoot(root).render(<App/>);
