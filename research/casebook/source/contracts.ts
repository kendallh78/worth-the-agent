export type Quarter = "q1" | "q2";
export type Budget = 1 | 2 | 3;
export type Tool = "feature-timestamp-audit" | "split-integrity-audit" | "drive-model-recall-audit";
export type Strategy = "run_all" | "protocol_aware" | "langgraph" | "langgraph_hybrid";
export interface Evidence { status: string; evidence_id?: string; [field: string]: unknown }
export interface Run {
  budget: number; case_id: string; strategy?: Strategy; first_tool: string;
  status: string; expected_status?: string; expected_issue_tools?: Tool[]; strict_pass: boolean; semantic_pass?: boolean;
  false_clear?: boolean; missed_issues?: number; unsupported_conclusion?: boolean;
  evidence: Partial<Record<Tool, Evidence>>; raw_answer?: string; error?: string;
  response_channel?: string; elapsed_ms?: number; tool_attempts?: number;
}
export interface Summary {
  budget: number; strategy: Strategy; cases: number; strict_passes: number;
  total_tool_attempts: number; mean_elapsed_ms: number;
}
export interface Subgroup {
  model: string; failed_drives: number; detected_drives: number; recall: number | null;
  status: string; comparator_recall?: number | null; recall_gap_lower?: number | null;
  recall_gap_upper?: number | null; false_alert_rows_per_1000_negative_rows: number | null;
}
export interface Archive {
  q1: Run[]; q2: Run[]; q1summary: Summary[]; q2summary: Summary[]; subgroups: Subgroup[];
  q1Descriptions: Record<string, string>; q2Descriptions: Record<string, string>;
  kkbox: KkboxArchive; kkboxDescriptions: Record<string, string>;
  recoveries: Pick<Run, "case_id" | "budget" | "raw_answer" | "evidence">[];
}
export const tools: Tool[] = ["feature-timestamp-audit","split-integrity-audit","drive-model-recall-audit"];
export const names: Record<Tool,string> = {
  "feature-timestamp-audit":"Feature timing", "split-integrity-audit":"Split integrity",
  "drive-model-recall-audit":"Subgroup recall",
};
export const strategyNames: Record<Strategy,string> = {
  run_all:"Run-all", protocol_aware:"Protocol-aware rules", langgraph:"LangGraph",
  langgraph_hybrid:"LangGraph hybrid",
};
export const toolDetails: Record<Tool,string> = {
  "feature-timestamp-audit":"Were feature values available at prediction time?",
  "split-integrity-audit":"Did training and validation follow their declared protocol?",
  "drive-model-recall-audit":"Does overall performance hide a recall deficit?",
};
export function toolLabel(tool: string) { return names[tool as Tool] ?? "No diagnostic recorded"; }
export function evaluateSelection(reference: Run, selected: Tool[]) {
  const evidence = selected.flatMap(tool => {
    const item = reference.evidence[tool];
    return item ? [{tool, item}] : [];
  });
  const found = evidence.filter(({item}) => item.status === "violation").map(({tool}) => tool);
  const expected = tools.filter(tool => reference.evidence[tool]?.status === "violation");
  const missed = expected.filter(tool => !found.includes(tool));
  const clear = evidence.length === tools.length && evidence.every(({item}) => item.status === "clear");
  const verdict = found.length ? "Issue found" : clear ? "Clear" : "Inconclusive";
  return {evidence, found, missed, verdict};
}

export function traceStages(run: Run) {
  const first = run.first_tool as Tool;
  const firstRecorded = tools.includes(first);
  const firstStage = firstRecorded ? [{tool:first, evidence:run.evidence[first]}] : [];
  const remaining = tools.filter(tool => tool !== first && run.evidence[tool])
    .map(tool => ({tool, evidence:run.evidence[tool]}));
  return {firstStage, remaining};
}

export type KkboxTool = "profile" | "availability" | "validation" | "subgroup";
export type KkboxStrategy = "run_all" | "branching_rules" | "langgraph" | "supervised_router";
export interface KkboxRun {
  case_id: string; budget: number; strategy: KkboxStrategy; finding: string; issues: KkboxTool[];
  tool_calls: KkboxTool[]; budget_used: number; model_calls: number; error: string; elapsed_ms: number;
  evidence: Partial<Record<KkboxTool,Evidence>>; evidence_requests: string[];
  expected: {issues: KkboxTool[]; finding: string}; full_pass: boolean; confirmed_issues: number;
}
export interface KkboxArchive {
  benchmark: string; tool_costs: Record<KkboxTool,number>; cases: KkboxRun[];
  summaries: {strategy: KkboxStrategy; cases: number; full_pass: number; confirmed_issues: number; budget_used: number; model_calls: number}[];
  execution_profile: {provider_attempts: number; retry_attempts: number; rate_limit_responses: number};
}
