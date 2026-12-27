import type {
  ActionRecord,
  ActionsListResponse,
  AlertsListResponse,
  ApprovalDecision,
  DatabasesListResponse,
  HealthResponse,
  Incident,
  IncidentsListResponse,
  LineageDirection,
  LineageResponse,
  MeResponse,
  OverviewResponse,
  PoliciesListResponse,
  PreviewResult,
  ReplayResult,
  ResolveResult,
  ResolveReviewResult,
  ResumeResult,
  ReviewChoice,
  ReviewsListResponse,
  RowDiffResponse,
  RowHistoryResponse,
  StepDetailResponse,
  StepsListResponse,
  TableRowsResponse,
  TablesListResponse,
} from './types';

export class ApiError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, message: string, body = '') {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.body = body;
  }
}

let activeDatabaseId: string | null = null;

export function setActiveDatabase(db: string | null): void {
  const trimmed = db?.trim() ?? '';
  activeDatabaseId = trimmed.length > 0 ? trimmed : null;
}

export function getActiveDatabase(): string | null {
  return activeDatabaseId;
}

/**
 * Builds a dashboard proxy API path, prefixing database-scoped routes with
 * `/api/db/{id}` when a database is selected and keeping `/api/...` otherwise.
 */
export function apiPath(subpath: string, db: string | null | undefined = activeDatabaseId): string {
  const normalized = subpath.startsWith('/') ? subpath : `/${subpath}`;
  const trimmed = db?.trim() ?? '';
  if (trimmed.length > 0) {
    return `/api/db/${encodeURIComponent(trimmed)}${normalized}`;
  }
  return `/api${normalized}`;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const headers: Record<string, string> = {
    Accept: 'application/json',
    ...(init?.headers as Record<string, string> | undefined),
  };
  if (init?.body !== undefined && !headers['Content-Type']) {
    headers['Content-Type'] = 'application/json';
  }
  const res = await fetch(path, {
    credentials: 'same-origin',
    ...init,
    headers,
  });
  const text = await res.text();
  if (!res.ok) {
    let msg = `${res.status} ${res.statusText}`;
    try {
      const parsed = JSON.parse(text) as { error?: string };
      if (parsed && typeof parsed.error === 'string' && parsed.error.length > 0) {
        msg = parsed.error;
      }
    } catch {
      if (text.trim().length > 0 && text.length < 300) {
        msg = text.trim();
      }
    }
    throw new ApiError(res.status, msg, text);
  }
  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

function qs(params: Record<string, string | number | boolean | undefined | null>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === undefined || v === null || v === '') continue;
    sp.set(k, String(v));
  }
  const s = sp.toString();
  return s ? `?${s}` : '';
}

export function createApiClient(dbOverride?: string | null) {
  const dbPath = (subpath: string) =>
    apiPath(subpath, dbOverride !== undefined ? dbOverride : activeDatabaseId);

  return {
    // Global (non-database-scoped) endpoints
    getMe: (signal?: AbortSignal) => request<MeResponse>('/api/me', { signal }),
    getHealth: (signal?: AbortSignal) => request<HealthResponse>('/api/health', { signal }),
    listDatabases: (signal?: AbortSignal) => request<DatabasesListResponse>('/api/databases', { signal }),

    // Database-scoped endpoints
    getOverview: (signal?: AbortSignal) => request<OverviewResponse>(dbPath('/overview'), { signal }),

    listIncidents: (
      params: { phase?: string; limit?: number; offset?: number } = {},
      signal?: AbortSignal,
    ) => request<IncidentsListResponse>(dbPath(`/incidents${qs(params)}`), { signal }),

    getIncident: (id: string, signal?: AbortSignal) =>
      request<Incident>(dbPath(`/incidents/${encodeURIComponent(id)}`), { signal }),

    createIncident: (body: { step_id: string; reason: string }) =>
      request<Incident>(dbPath('/incidents'), {
        method: 'POST',
        body: JSON.stringify(body),
      }),

    previewStep: (step_id: string) =>
      request<PreviewResult>(dbPath('/preview'), {
        method: 'POST',
        body: JSON.stringify({ step_id }),
      }),

    resolveIncident: (id: string) =>
      request<ResolveResult>(dbPath(`/incidents/${encodeURIComponent(id)}/resolve`), {
        method: 'POST',
      }),

    listReviews: (id: string, signal?: AbortSignal) =>
      request<ReviewsListResponse>(dbPath(`/incidents/${encodeURIComponent(id)}/reviews`), { signal }),

    resolveReview: (id: string, body: { table: string; row_key: string; choice: ReviewChoice }) =>
      request<ResolveReviewResult>(dbPath(`/incidents/${encodeURIComponent(id)}/reviews`), {
        method: 'POST',
        body: JSON.stringify(body),
      }),

    replayIncident: (id: string, body: { include_root: boolean }) =>
      request<ReplayResult>(dbPath(`/incidents/${encodeURIComponent(id)}/replay`), {
        method: 'POST',
        body: JSON.stringify(body),
      }),

    resumeAll: () =>
      request<ResumeResult>(dbPath('/resume'), {
        method: 'POST',
      }),

    listSteps: (
      params: {
        agent_id?: string;
        run_id?: string;
        kind?: string;
        status?: string;
        incident_id?: string;
        limit?: number;
        offset?: number;
      } = {},
      signal?: AbortSignal,
    ) => request<StepsListResponse>(dbPath(`/steps${qs(params)}`), { signal }),

    getStep: (id: string, signal?: AbortSignal) =>
      request<StepDetailResponse>(dbPath(`/steps/${encodeURIComponent(id)}`), { signal }),

    getLineage: (
      stepId: string,
      params: { direction?: LineageDirection; max_depth?: number; max_nodes?: number } = {},
      signal?: AbortSignal,
    ) => request<LineageResponse>(dbPath(`/lineage/${encodeURIComponent(stepId)}${qs(params)}`), { signal }),

    listTables: (signal?: AbortSignal) => request<TablesListResponse>(dbPath('/tables'), { signal }),

    listTableRows: (
      table: string,
      params: { pk?: string; step_id?: string; quarantined?: boolean | ''; limit?: number; offset?: number } = {},
      signal?: AbortSignal,
    ) => request<TableRowsResponse>(dbPath(`/tables/${encodeURIComponent(table)}/rows${qs(params)}`), { signal }),

    getRowHistory: (table: string, rowKey: string, signal?: AbortSignal) =>
      request<RowHistoryResponse>(
        dbPath(`/tables/${encodeURIComponent(table)}/history${qs({ row_key: rowKey })}`),
        { signal },
      ),

    getRowDiff: (table: string, rowKey: string, commitTs: string, signal?: AbortSignal) =>
      request<RowDiffResponse>(
        dbPath(`/tables/${encodeURIComponent(table)}/diff${qs({ row_key: rowKey, commit_ts: commitTs })}`),
        { signal },
      ),

    listPolicies: (signal?: AbortSignal) => request<PoliciesListResponse>(dbPath('/policies'), { signal }),

    listAlerts: (
      params: { kind?: string; limit?: number; offset?: number } = {},
      signal?: AbortSignal,
    ) => request<AlertsListResponse>(dbPath(`/alerts${qs(params)}`), { signal }),

    listActions: (
      params: { approval_status?: string; status?: string; limit?: number; offset?: number } = {},
      signal?: AbortSignal,
    ) => request<ActionsListResponse>(dbPath(`/actions${qs(params)}`), { signal }),

    decideActionApproval: (id: string, body: { decision: ApprovalDecision }) =>
      request<ActionRecord>(dbPath(`/actions/${encodeURIComponent(id)}/approval`), {
        method: 'POST',
        body: JSON.stringify(body),
      }),
  };
}

export const api = createApiClient();
