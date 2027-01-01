export type PortalRole = 'staff' | 'supervisor';

export interface PortalMe {
  email: string;
  role: PortalRole;
  auth_mode: 'iap' | 'dev';
  dashboard_url: string;
  database_id: string;
}

export type QueueFilter = 'all' | 'needs-human' | 'mine' | 'vip' | 'resolved';

export type IssueType =
  | 'partial_delivery'
  | 'late_delivery'
  | 'exchange'
  | 'duplicate_charge'
  | 'damaged_item'
  | 'loyalty_dispute';

export const ISSUE_OPTIONS: Array<{ value: IssueType; label: string; hint: string }> = [
  { value: 'partial_delivery', label: 'Partial delivery', hint: 'An item is missing from a delivered parcel' },
  { value: 'late_delivery', label: 'Late delivery', hint: 'Shipment is delayed past the estimated date' },
  { value: 'exchange', label: 'Exchange request', hint: 'Customer wants a different color or variant' },
  { value: 'duplicate_charge', label: 'Duplicate charge', hint: 'Customer sees two charges for one order' },
  { value: 'damaged_item', label: 'Damaged item', hint: 'Product arrived chipped, cracked, or faulty' },
  { value: 'loyalty_dispute', label: 'Loyalty dispute', hint: 'Question about tier status or discount credit' },
];

export interface BudgetCounter {
  scope_key: string;
  max_attempts: number;
  used_attempts: number;
  remaining: number;
  input_tokens: number;
  output_tokens: number;
  throttled_count: number;
  failed_count: number;
}

export interface BudgetSnapshot {
  note?: string;
  day: BudgetCounter;
  defaults: {
    daily_max: number;
    case_max: number;
    rush_max: number;
    vip_max: number;
  };
  runs: Record<string, BudgetCounter>;
}

export interface DeskOverview {
  as_of: string;
  intake_enabled: boolean;
  counts: {
    all: number;
    needs_human: number;
    mine: number;
    vip: number;
    resolved: number;
    open: number;
    quarantined: number;
  };
  workers: {
    ceiling: number;
    active: number;
    idle: number;
    queued: number;
    thinking: number;
    committing: number;
    paused: number;
    throttled: number;
    blocked: number;
  };
  active_run: PortalRun | null;
  active_runs: PortalRun[];
  budget: BudgetSnapshot;
}

export interface CaseSummary {
  ticket_id: string;
  customer_id: string | null;
  customer_name: string | null;
  customer_tier: string | null;
  order_id: string | null;
  order_amount_cents?: number | null;
  order_currency?: string | null;
  primary_image_slug?: string | null;
  subject: string;
  status: string;
  queue: string;
  priority: string;
  category?: string | null;
  owner_kind?: string | null;
  owner_id?: string | null;
  run_tag?: string | null;
  run_id?: string | null;
  updated_at?: string | null;
  step_id?: string | null;
  control_state?: string | null;
  active_work_id?: string | null;
  assigned_human?: string | null;
  version: number;
  archived?: boolean;
  quarantined?: boolean;
  incident_id?: string | null;
}

export interface CustomerRecord {
  customer_id: string;
  name: string | null;
  email: string | null;
  tier: string | null;
  notes: string | null;
  step_id: string | null;
  quarantined?: boolean;
  incident_id?: string | null;
}

export interface OrderItem {
  order_id: string;
  item_id: string;
  sku: string | null;
  title: string;
  variant: string | null;
  quantity: number;
  packed_quantity?: number | null;
  unit_price_cents: number;
  currency: string | null;
  image_slug: string | null;
}

export interface ShipmentEvent {
  event_id: string;
  order_id: string;
  status: string;
  location: string | null;
  summary: string | null;
  occurred_at: string | null;
}

export interface OrderRecord {
  order_id: string;
  customer_id: string | null;
  amount_cents: number;
  discount_pct: number | null;
  status: string;
  currency: string | null;
  carrier: string | null;
  tracking_number: string | null;
  ordered_at: string | null;
  delivered_at: string | null;
  step_id: string | null;
}

export interface OrderCatalogEntry extends OrderRecord {
  customer_name: string | null;
  customer_tier: string | null;
  items: OrderItem[];
  primary_image_slug: string | null;
}

export interface CaseMessage {
  message_id: string;
  ticket_id: string;
  author_kind: string;
  author_id: string | null;
  author_name: string | null;
  visibility: string | null;
  body: string | null;
  cited_facts: string[] | null;
  created_at: string | null;
  step_id: string | null;
  quarantined?: boolean;
  incident_id?: string | null;
}

export interface RefundRecord {
  refund_id: string;
  order_id: string | null;
  customer_id?: string | null;
  amount_cents: number;
  status: string;
  step_id: string | null;
  incident_id?: string | null;
  quarantined: boolean;
}

export interface PaymentRecord {
  payment_id: string;
  order_id: string;
  customer_id: string | null;
  kind: string | null;
  amount_cents: number;
  currency: string | null;
  status: string;
  created_at: string | null;
  step_id: string | null;
  incident_id: string | null;
  quarantined: boolean;
}

export interface LoyaltyEntry {
  entry_id: string;
  customer_id: string;
  order_id: string | null;
  kind: string | null;
  points: number;
  note: string | null;
  created_at: string | null;
  step_id: string | null;
  incident_id: string | null;
  quarantined: boolean;
}

export interface FulfillmentRecord {
  fulfillment_id: string;
  order_id: string;
  item_id: string | null;
  ticket_id: string | null;
  kind: string | null;
  sku: string | null;
  variant: string | null;
  status: string;
  created_at: string | null;
  step_id: string | null;
  incident_id: string | null;
  quarantined: boolean;
}

export interface CaseControl {
  ticket_id: string;
  run_id: string | null;
  version: number;
  control_state: string;
  active_work_id: string | null;
  assigned_human: string | null;
  max_model_attempts: number;
  used_model_attempts: number;
  archived: boolean;
  updated_at: string | null;
}

export interface WorkItemRecord {
  work_id: string;
  run_id: string | null;
  ticket_id: string;
  role: string;
  agent_id: string;
  conv_run_id: string | null;
  priority?: number;
  status: string;
  stage: string | null;
  handoff_id?: string | null;
  slot_id: number | null;
  turn_id?: string | null;
  step_id: string | null;
  pause_after_read?: boolean;
  release_requested?: boolean;
  attempt_count: number;
  max_attempts: number;
  last_error: string | null;
  created_at: string | null;
  started_at: string | null;
  finished_at: string | null;
  updated_at: string | null;
}

export interface QuarantineInfo {
  quarantined: boolean;
  incident_id: string | null;
  rows: Array<{
    table: string;
    row_key: string;
    incident_id: string;
    poison_ts: string;
  }>;
  incidents: Array<{
    incident_id: string;
    flagged_step_id: string;
    phase: string;
    reason: string | null;
    created_at: string | null;
    contained_at: string | null;
    resolved_at: string | null;
  }>;
}

export interface CaseDetail {
  case: CaseSummary & {
    body: string | null;
    resolution: string | null;
  };
  customer: CustomerRecord | null;
  order: OrderRecord | null;
  items: OrderItem[];
  shipment_events: ShipmentEvent[];
  messages: CaseMessage[];
  refunds: RefundRecord[];
  payments: PaymentRecord[];
  loyalty_entries: LoyaltyEntry[];
  fulfillments: FulfillmentRecord[];
  related_cases: CaseSummary[];
  work_items: WorkItemRecord[];
  control: CaseControl | null;
  quarantine: QuarantineInfo | null;
}

export interface WorkerSlot {
  slot_id: number;
  status?: string | null;
  work_id: string | null;
  agent_id: string | null;
  role: string | null;
  ticket_id: string | null;
  stage: string | null;
  acquired_at: string | null;
  expires_at: string | null;
}

export interface AgentsResponse {
  as_of: string;
  ceiling: number;
  active: number;
  idle: number;
  queued: number;
  thinking: number;
  committing: number;
  paused: number;
  throttled: number;
  blocked: number;
  slots: WorkerSlot[];
  recent_work: WorkItemRecord[];
}

export interface ActivityEvent {
  event_id: string;
  seq_ts: string;
  kind: string;
  ticket_id: string | null;
  run_id: string | null;
  agent_id: string | null;
  step_id: string | null;
  incident_id: string | null;
  summary: string;
  meta: Record<string, unknown> | null;
}

export interface RunWorkCounts {
  queued: number;
  claimed: number;
  committing: number;
  paused: number;
  completed: number;
  failed: number;
  cancelled: number;
  quarantined: number;
  throttled: number;
  stopped: number;
}

export interface PortalRun {
  run_id: string;
  mode: 'rush' | 'vip' | string;
  status: string;
  prefix: string | null;
  created_by: string | null;
  duration_seconds: number | null;
  max_model_attempts: number | null;
  used_model_attempts: number;
  target_workers: number | null;
  started_at: string | null;
  expires_at: string | null;
  stopped_at: string | null;
  archived: boolean;
  metadata: Record<string, unknown> | null;
  updated_at: string | null;
  root_step_id: string | null;
  root_outcome: string | null;
  work_counts: RunWorkCounts;
}

export interface DraftNote {
  body: string;
  visibility: 'thread' | 'internal';
}
