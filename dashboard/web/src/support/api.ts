import type {
  ActivityEvent,
  AgentsResponse,
  BudgetSnapshot,
  CaseDetail,
  CaseSummary,
  DeskOverview,
  IssueType,
  OrderCatalogEntry,
  PortalMe,
  PortalRun,
  QueueFilter,
  SandboxReceipt,
} from './types';

export class PortalApiError extends Error {
  status: number;
  body: unknown;

  constructor(status: number, message: string, body?: unknown) {
    super(message);
    this.name = 'PortalApiError';
    this.status = status;
    this.body = body;
  }
}

export function newIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  const rand = Math.random().toString(36).slice(2, 12);
  return `idem-${Date.now()}-${rand}`;
}

export function dashboardStepUrl(dashboardUrl: string | null | undefined, dbId: string | null | undefined, stepId: string | null | undefined): string | null {
  const base = (dashboardUrl ?? '').trim().replace(/\/+$/, '');
  const sid = (stepId ?? '').trim();
  if (!base || !sid) return null;
  const db = (dbId ?? 'support-portal').trim() || 'support-portal';
  return `${base}/steps/${encodeURIComponent(sid)}?db=${encodeURIComponent(db)}`;
}

export function dashboardIncidentUrl(dashboardUrl: string | null | undefined, dbId: string | null | undefined, incidentId: string | null | undefined): string | null {
  const base = (dashboardUrl ?? '').trim().replace(/\/+$/, '');
  const iid = (incidentId ?? '').trim();
  if (!base || !iid) return null;
  const db = (dbId ?? 'support-portal').trim() || 'support-portal';
  return `${base}/incidents/${encodeURIComponent(iid)}?db=${encodeURIComponent(db)}`;
}

export function formatCurrency(cents: number | null | undefined, currency?: string | null): string {
  if (cents === null || cents === undefined || !Number.isFinite(cents)) return '—';
  const code = (currency ?? 'USD').trim().toUpperCase() || 'USD';
  try {
    return new Intl.NumberFormat('en-US', {
      style: 'currency',
      currency: code,
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).format(cents / 100);
  } catch {
    return `$${(cents / 100).toFixed(2)}`;
  }
}

export function formatRoleLabel(role: string | null | undefined): string {
  const r = (role ?? '').trim().toLowerCase();
  switch (r) {
    case 'triage':
      return 'Triage';
    case 'shipping':
      return 'Shipping';
    case 'returns':
      return 'Returns';
    case 'refund':
      return 'Refunds';
    case 'billing':
      return 'Billing';
    case 'loyalty':
      return 'Loyalty';
    case 'escalation':
      return 'Escalation';
    case 'vip_root':
      return 'VIP triage';
    case 'vip_sql_refund_instant':
      return 'Instant refund';
    case 'vip_sql_refund_standard':
      return 'Standard refund';
    case 'vip_sql_propagate':
      return 'Loyalty update';
    case 'vip_vector_refund':
      return 'Memory refund';
    case 'vip_vector_propagate':
      return 'Memory check';
    case 'vip_graph_propagate':
      return 'Linked account';
    case 'vip_handoff':
      return 'Handoff specialist';
    case 'vip_paused':
      return 'Paused reviewer';
    default:
      if (!r) return 'Agent';
      return r.replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase());
  }
}

export function formatCountdown(targetIso: string | null | undefined, nowMs: number): string {
  if (!targetIso) return '—';
  const ms = Date.parse(targetIso) - nowMs;
  if (!Number.isFinite(ms)) return '—';
  const totalSec = Math.max(0, Math.floor(ms / 1000));
  const mins = Math.floor(totalSec / 60);
  const secs = totalSec % 60;
  if (mins >= 60) {
    const hrs = Math.floor(mins / 60);
    const remM = mins % 60;
    return `${hrs}:${String(remM).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
  }
  return `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
}

export function formatElapsed(startIso: string | null | undefined, nowMs: number): string {
  if (!startIso) return '0s';
  const sec = Math.max(0, Math.floor((nowMs - Date.parse(startIso)) / 1000));
  if (!Number.isFinite(sec)) return '—';
  if (sec < 60) return `${sec}s`;
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  return `${m}m ${String(s).padStart(2, '0')}s`;
}

export function formatShortTime(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const diffSec = Math.round((Date.now() - d.getTime()) / 1000);
  if (diffSec < 10 && diffSec >= -5) return 'Just now';
  if (diffSec >= 10 && diffSec < 60) return `${diffSec}s ago`;
  if (diffSec >= 60 && diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec >= 3600 && diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  return d.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
}

export function formatUtc(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}

export function extractArray<T>(raw: unknown, ...keys: string[]): T[] {
  if (Array.isArray(raw)) return raw as T[];
  if (raw && typeof raw === 'object') {
    const rec = raw as Record<string, unknown>;
    for (const k of keys) {
      if (Array.isArray(rec[k])) return rec[k] as T[];
    }
  }
  return [];
}

async function request<T>(path: string, init?: RequestInit & { idempotencyKey?: string }): Promise<T> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const headers = new Headers(init?.headers);
  headers.set('Accept', 'application/json');
  if (method === 'POST') {
    if (!headers.has('Content-Type')) {
      headers.set('Content-Type', 'application/json');
    }
    headers.set('X-Retcon-Portal-Request', '1');
    headers.set('Idempotency-Key', init?.idempotencyKey ?? newIdempotencyKey());
  }

  const resp = await fetch(path, {
    ...init,
    method,
    headers,
    credentials: 'same-origin',
  });

  const text = await resp.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = text;
    }
  }

  if (!resp.ok) {
    const msg =
      (parsed && typeof parsed === 'object' && typeof (parsed as { error?: unknown }).error === 'string'
        ? (parsed as { error: string }).error
        : null) ||
      (parsed && typeof parsed === 'object' && typeof (parsed as { detail?: unknown }).detail === 'string'
        ? (parsed as { detail: string }).detail
        : null) ||
      `Request failed (${resp.status})`;
    throw new PortalApiError(resp.status, msg, parsed);
  }
  return parsed as T;
}

export const portalApi = {
  getMe: () => request<PortalMe>('/api/me'),

  getOverview: () => request<DeskOverview>('/api/desk/overview'),

  listCases: async (params: {
    queue: QueueFilter;
    search?: string;
    includeArchived?: boolean;
    limit?: number;
  }): Promise<CaseSummary[]> => {
    const sp = new URLSearchParams();
    sp.set('queue', params.queue);
    if (params.search && params.search.trim()) sp.set('search', params.search.trim());
    if (params.includeArchived) sp.set('include_archived', 'true');
    if (params.limit) sp.set('limit', String(params.limit));
    const raw = await request<unknown>(`/api/desk/cases?${sp.toString()}`);
    return extractArray<CaseSummary>(raw, 'cases', 'items');
  },

  getCase: (caseId: string) => request<CaseDetail>(`/api/desk/cases/${encodeURIComponent(caseId)}`),

  createCase: (payload: { order_id: string; issue: IssueType; body?: string }) =>
    request<{ ticket_id: string; work_id: string; step_id: string; handoff_id: string; case: CaseSummary }>('/api/desk/cases', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  takeOverCase: (caseId: string, version: number) =>
    request<{ ticket_id: string; version: number; control_state: string; assigned_human: string | null; active_work_id: string | null }>(
      `/api/desk/cases/${encodeURIComponent(caseId)}/take-over`,
      {
        method: 'POST',
        body: JSON.stringify({ version }),
      },
    ),

  releaseCase: (caseId: string, version: number, requeue = false) =>
    request<{ ticket_id: string; version: number; control_state: string; assigned_human: string | null; active_work_id: string | null; work_id?: string | null }>(
      `/api/desk/cases/${encodeURIComponent(caseId)}/release`,
      {
        method: 'POST',
        body: JSON.stringify({ version, requeue }),
      },
    ),

  addNote: (
    caseId: string,
    payload: { body: string; visibility: 'thread' | 'internal'; version: number },
  ) =>
    request<unknown>(`/api/desk/cases/${encodeURIComponent(caseId)}/notes`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  resolveCase: (caseId: string, payload: { resolution?: string; version: number }) =>
    request<unknown>(`/api/desk/cases/${encodeURIComponent(caseId)}/resolve`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  getAgents: () => request<AgentsResponse>('/api/desk/agents'),

  listActivity: async (limit = 60): Promise<ActivityEvent[]> => {
    const raw = await request<unknown>(`/api/desk/activity?limit=${limit}`);
    return extractArray<ActivityEvent>(raw, 'events');
  },

  listRuns: async (includeArchived = false): Promise<{ runs: PortalRun[]; budget?: BudgetSnapshot }> => {
    const sp = new URLSearchParams();
    if (includeArchived) sp.set('include_archived', 'true');
    const qs = sp.toString();
    const raw = await request<{ runs?: PortalRun[]; budget?: BudgetSnapshot } | PortalRun[]>(
      `/api/desk/runs${qs ? `?${qs}` : ''}`,
    );
    if (Array.isArray(raw)) return { runs: raw };
    return { runs: raw.runs ?? [], budget: raw.budget };
  },

  startRun: (payload: { mode: 'rush' | 'vip'; duration_seconds?: number }) =>
    request<{ run_id: string; run: PortalRun; work_ids: string[] }>('/api/desk/runs', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  stopRun: (runId: string) =>
    request<{ run: PortalRun; cancelled_count: number }>(`/api/desk/runs/${encodeURIComponent(runId)}/stop`, {
      method: 'POST',
      body: JSON.stringify({}),
    }),

  archiveRun: (runId: string, archived = true) =>
    request<{ run: PortalRun }>(`/api/desk/runs/${encodeURIComponent(runId)}/archive`, {
      method: 'POST',
      body: JSON.stringify({ archived }),
    }),

  triggerHumanOverlap: (runId: string) =>
    request<{ run_id: string; customer_id: string; step_id: string; notes: string }>(
      `/api/desk/runs/${encodeURIComponent(runId)}/human-overlap`,
      {
        method: 'POST',
        body: JSON.stringify({}),
      },
    ),

  releasePaused: (runId: string) =>
    request<{ run_id: string; released_work_ids: string[] }>(
      `/api/desk/runs/${encodeURIComponent(runId)}/release-paused`,
      {
        method: 'POST',
        body: JSON.stringify({}),
      },
    ),

  listOrders: async (): Promise<OrderCatalogEntry[]> => {
    const raw = await request<unknown>('/api/desk/orders');
    return extractArray<OrderCatalogEntry>(raw, 'orders');
  },

  listReceipts: async (): Promise<SandboxReceipt[]> => {
    const raw = await request<unknown>('/api/desk/receipts');
    return extractArray<SandboxReceipt>(raw, 'receipts');
  },
};
