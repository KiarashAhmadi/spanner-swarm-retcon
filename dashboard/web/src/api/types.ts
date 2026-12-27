/**
 * TypeScript contracts mirroring Retcon coordinator (/v1/*) and dashboard proxy (/api/*).
 * Matches controlplane/internal/contain/types.go, resolve/{engine,planner,reviews}.go,
 * replay/selector.go, and dashboard read-only endpoints.
 */

export type IncidentPhase =
  | 'FLAGGED'
  | 'CONTAINING'
  | 'CONTAINED'
  | 'RESOLVING'
  | 'REVIEW'
  | 'RESOLVED';

export type StepKind = 'AGENT' | 'HUMAN' | 'RETCON' | 'IMPORT';
export type StepStatus = 'CLEAN' | 'QUARANTINED';
export type RowOp = 'INSERT' | 'UPDATE' | 'DELETE';
export type InputKind = 'READ' | 'TURN' | 'HANDOFF';
export type EdgeKind = 'READ' | 'TURN' | 'HANDOFF' | 'ROW_CARRY';
export type ScopeKind = 'GET' | 'QUERY' | 'AGGREGATE' | 'VECTOR' | 'SQL';
export type HandoffStatus = 'QUEUED' | 'CONSUMED' | 'CANCELLED';
export type ActionStatus = 'PENDING' | 'SENDING' | 'SENT' | 'CANCELLED' | 'COMPENSATION_REQUIRED';
export type ApprovalStatus = 'REQUIRED' | 'APPROVED' | 'REJECTED';
export type ApprovalDecision = 'approve' | 'reject';
export type TablePolicyKind =
  | 'MVCC_RESTORE'
  | 'APPEND_REVERSAL'
  | 'DELTA_RECONCILE'
  | 'REVIEW_ALWAYS'
  | 'READ_ONLY_TRACKED';
export type PlanAction = 'DELETE' | 'REINSERT' | 'RESTORE' | 'MERGE' | 'REVERSE' | 'RECONCILE' | 'NOOP' | 'REVIEW';
export type ReviewReason =
  | 'OVERLAP'
  | 'EDITED_INSERT'
  | 'RETENTION_EXPIRED'
  | 'REFERENTIAL_CONFLICT'
  | 'POLICY_REVIEW'
  | 'CONSTRAINT_VIOLATION';
export type ReviewStatus = 'OPEN' | 'RESOLVED';
export type ReviewChoice = 'keep_current' | 'restore_base' | 'apply_policy';
export type StreamState = 'CREATED' | 'RUNNING' | 'FINISHED';
export type LineageDirection = 'both' | 'forward' | 'upstream';
export type AlertSeverity = 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL' | string;

export interface VectorSummary {
  __retcon_vector__: true;
  length: number;
  element_type: string;
}

export function isVectorSummary(v: unknown): v is VectorSummary {
  return (
    typeof v === 'object' &&
    v !== null &&
    '__retcon_vector__' in v &&
    (v as VectorSummary).__retcon_vector__ === true &&
    typeof (v as VectorSummary).length === 'number'
  );
}

export interface MeResponse {
  email: string;
  auth_mode: 'iap' | 'dev';
}

export interface HealthResponse {
  status: string;
}

export interface DatabaseEntry {
  id: string;
  default: boolean;
}

export interface DatabasesListResponse {
  databases: DatabaseEntry[];
}

export interface ActionRecord {
  action_id: string;
  step_id: string;
  action_type: string;
  payload?: unknown;
  status: ActionStatus;
  approval_status?: ApprovalStatus | string | null;
  approved_by?: string | null;
  approved_at?: string | null;
  compensation_status?: string | null;
  compensation_sent_at?: string | null;
  hold_until?: string;
  sending_at?: string | null;
  sent_at?: string | null;
  incident_id?: string | null;
  created_at?: string;
}

export interface ActionsListResponse {
  actions: ActionRecord[];
  has_more: boolean;
  next_offset: number;
}

export interface TablePolicy {
  table: string;
  policy: TablePolicyKind | string;
  delta_columns?: string[] | null;
  reversal_config?: Record<string, unknown> | null;
}

export interface PoliciesListResponse {
  policies: TablePolicy[];
}

export interface AlertRecord {
  alert_id: string;
  kind: string;
  severity: AlertSeverity;
  table?: string | null;
  row_key?: string | null;
  commit_ts?: string | null;
  incident_id?: string | null;
  step_id?: string | null;
  transaction_tag?: string | null;
  source?: string | null;
  detail?: unknown;
  notified_at?: string | null;
  created_at: string;
}

export interface AlertsListResponse {
  alerts: AlertRecord[];
  has_more: boolean;
  next_offset: number;
}

export interface HandoffRecord {
  handoff_id: string;
  step_id: string;
  to_agent: string;
  payload?: unknown;
  status: HandoffStatus;
  consumed_by_step_id?: string | null;
  replay_of?: string | null;
  incident_id?: string | null;
  created_at?: string;
}

export interface DriftEvent {
  table?: string;
  table_name?: string;
  row_key: string;
  commit_ts: string;
  mod_type: string;
  transaction_tag?: string | null;
  server_transaction_id?: string | null;
  detected_at: string;
}

export interface StreamPartition {
  stream_name: string;
  partition_token: string;
  state: StreamState;
  start_ts: string;
  watermark: string;
  lag_seconds: number;
}

export interface OverviewResponse {
  as_of: string;
  incidents_by_phase: Record<string, number>;
  open_reviews: number;
  open_alerts?: number;
  actions_by_status: Record<string, number>;
  active_quarantined_rows: number;
  total_drift_events: number;
  total_steps: number;
  quarantined_steps: number;
  compensation_actions: ActionRecord[];
  recent_drift: DriftEvent[];
  partitions: StreamPartition[];
}

export interface Incident {
  incident_id: string;
  flagged_step_id: string;
  reason?: string;
  flagged_by: string;
  phase: IncidentPhase;
  steps: number;
  sweeps: number;
  created_at: string;
  contained_at?: string | null;
  resolved_at?: string | null;
  open_reviews?: number;
}

export interface IncidentsListResponse {
  incidents: Incident[];
  has_more: boolean;
  next_offset: number;
}

export interface ResumeResult {
  resumed: string[];
  contained: string[];
  resolved: string[];
  errors?: Record<string, string>;
  databases?: Record<string, ResumeResult>;
}

export interface RowPlan {
  table: string;
  row_key: string;
  policy?: TablePolicyKind | string;
  action: PlanAction;
  review_reason?: ReviewReason;
  poison_columns?: string[];
  healthy_columns?: string[];
  conflict_columns?: string[];
  base_image?: Record<string, unknown> | null;
  poison_image?: Record<string, unknown> | null;
  current_image?: Record<string, unknown> | null;
  after_image?: Record<string, unknown> | null;
}

export interface ActionPreview {
  action_id: string;
  step_id: string;
  action_type: string;
  current_status: ActionStatus | string;
  planned_outcome: string;
}

export interface HandoffPreview {
  handoff_id: string;
  step_id: string;
  to_agent: string;
  current_status: HandoffStatus | string;
  planned_outcome: string;
}

export interface PlanSummary {
  inserts_to_delete: number;
  rows_to_restore: number;
  rows_to_merge: number;
  rows_to_reverse?: number;
  rows_to_reconcile?: number;
  deletes_to_reinsert: number;
  noop_rows: number;
  reviews_required: number;
  actions_to_cancel: number;
  actions_to_compensate: number;
}

export interface PreviewResult {
  step_id: string;
  steps: string[];
  rows: RowPlan[];
  actions: ActionPreview[];
  handoffs: HandoffPreview[];
  summary: PlanSummary;
}

export interface ResolveResult {
  incident_id: string;
  phase: IncidentPhase;
  rows: RowPlan[];
  open_reviews: number;
  retcon_steps?: string[];
  summary: PlanSummary;
  already_final?: boolean;
}

export interface ReviewItem {
  incident_id: string;
  table: string;
  row_key: string;
  reason: ReviewReason;
  conflict_columns?: string[];
  base_image?: Record<string, unknown> | null;
  poison_image?: Record<string, unknown> | null;
  current_image?: Record<string, unknown> | null;
  status: ReviewStatus;
  choice?: ReviewChoice;
  resolved_by?: string;
  created_at: string;
  resolved_at?: string | null;
}

export interface ReviewsListResponse {
  incident_id: string;
  reviews: ReviewItem[];
}

export interface ResolveReviewResult {
  incident_id: string;
  table: string;
  row_key: string;
  choice: ReviewChoice;
  resolved_by: string;
  incident_phase: IncidentPhase;
  retcon_step_id?: string;
  already_resolved?: boolean;
}

export interface ReplayedHandoff {
  original_handoff_id: string;
  new_handoff_id: string;
  to_agent: string;
  already_existed: boolean;
}

export interface ReplayResult {
  incident_id: string;
  step_id?: string;
  replayed: ReplayedHandoff[];
}

export interface StepSummary {
  step_id: string;
  agent_id: string;
  run_id: string;
  turn_seq: number;
  kind: StepKind;
  prev_step_id?: string | null;
  snapshot_ts?: string | null;
  commit_ts: string;
  status: StepStatus;
  incident_id?: string | null;
  quarantined_at?: string | null;
}

export interface StepsListResponse {
  steps: StepSummary[];
  has_more: boolean;
  next_offset: number;
}

export interface StepInput {
  source_step_id: string;
  step_id?: string;
  kind: InputKind;
  table?: string;
  table_name?: string;
  row_key: string;
  snapshot_ts: string;
}

export interface StepScope {
  scope_seq: number;
  table?: string;
  table_name?: string;
  kind: ScopeKind;
  filters: unknown;
  row_limit?: number | null;
  snapshot_ts: string;
}

export interface RowWrite {
  step_id?: string;
  table?: string;
  table_name?: string;
  row_key: string;
  op: RowOp;
  commit_ts: string;
}

export interface StepDetailResponse {
  step: StepSummary;
  next_step_ids: string[];
  inputs: StepInput[];
  scopes: StepScope[];
  writes: RowWrite[];
  handoffs: HandoffRecord[];
  actions: ActionRecord[];
}

export interface LineageNode {
  step_id: string;
  agent_id: string;
  run_id: string;
  turn_seq: number;
  kind: StepKind;
  status: StepStatus;
  incident_id?: string | null;
  commit_ts: string;
  depth: number;
  relation: 'root' | 'downstream' | 'upstream';
}

export interface LineageEdge {
  id: string;
  source: string;
  target: string;
  kind: EdgeKind;
  table?: string;
  table_name?: string;
  row_key?: string;
  handoff_id?: string;
  snapshot_ts?: string;
}

export interface LineageRow {
  table?: string;
  table_name?: string;
  row_key: string;
  writer_step_id: string;
  op: RowOp;
  commit_ts: string;
  quarantined: boolean;
  incident_id?: string | null;
}

export interface LineageResponse {
  root_step_id: string;
  direction: LineageDirection;
  truncated: boolean;
  nodes: LineageNode[];
  edges: LineageEdge[];
  rows: LineageRow[];
  handoffs: HandoffRecord[];
  actions: ActionRecord[];
}

export interface TableColumn {
  name: string;
  type: string;
  nullable: boolean;
  is_vector: boolean;
}

export interface TableSchema {
  name: string;
  tracking_mode?: 'INLINE' | 'SIDECAR';
  policy?: TablePolicyKind | string;
  primary_keys: string[];
  columns: TableColumn[];
}

export interface TablesListResponse {
  tables: TableSchema[];
}

export interface TableRow {
  row_key: string;
  values: Record<string, unknown>;
  retcon_step_id?: string | null;
  retcon_commit_ts?: string | null;
  quarantined: boolean;
  incident_ids: string[];
}

export interface TableRowsResponse {
  table: string;
  primary_keys: string[];
  columns: TableColumn[];
  rows: TableRow[];
  has_more: boolean;
  next_offset: number;
}

export interface QuarantineInterval {
  incident_id: string;
  poison_ts: string;
  restored_ts?: string | null;
}

export interface RowHistoryWrite {
  step_id: string;
  agent_id: string;
  kind: StepKind;
  status: StepStatus;
  incident_id?: string | null;
  op: RowOp;
  commit_ts: string;
}

export interface RowHistoryResponse {
  table: string;
  row_key: string;
  quarantine_intervals: QuarantineInterval[];
  writes: RowHistoryWrite[];
}

export interface RowDiffResponse {
  table: string;
  row_key: string;
  commit_ts: string;
  retention_expired: boolean;
  before: Record<string, unknown> | null;
  after: Record<string, unknown> | null;
  changed_columns: string[];
}

/** Helper to read table name gracefully whether backend returns `table` or `table_name`. */
export function tableNameOf(obj: { table?: string; table_name?: string }): string {
  return obj.table ?? obj.table_name ?? '';
}
