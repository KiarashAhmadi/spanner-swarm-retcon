import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  api,
  apiPath,
  createApiClient,
  getActiveDatabase,
  setActiveDatabase,
} from './client';
import { resolveDatabaseSelection } from '../context/AppContext';

function mockFetchOk(payload: unknown = {}) {
  const fn = vi.fn(async (_input: string | URL | Request, _init?: RequestInit) => ({
    ok: true,
    status: 200,
    statusText: 'OK',
    text: async () => JSON.stringify(payload),
  }));
  vi.stubGlobal('fetch', fn);
  return fn;
}

describe('API client multi-database prefixing and isolation (I6, I9, I12)', () => {
  afterEach(() => {
    setActiveDatabase(null);
    vi.unstubAllGlobals();
  });

  it('I6/I12: apiPath prefixes database-scoped paths only when a database is active', () => {
    expect(apiPath('/overview', null)).toBe('/api/overview');
    expect(apiPath('/overview', '')).toBe('/api/overview');
    expect(apiPath('/overview', '   ')).toBe('/api/overview');
    expect(apiPath('policies', null)).toBe('/api/policies');

    expect(apiPath('/overview', 'support-swarm')).toBe('/api/db/support-swarm/overview');
    expect(apiPath('/policies', 'banking-ledger')).toBe('/api/db/banking-ledger/policies');
    expect(apiPath('alerts?kind=GUARD_BREACH', 'bank/prod')).toBe(
      '/api/db/bank%2Fprod/alerts?kind=GUARD_BREACH',
    );
  });

  it('I6/I12: global endpoints never prefix with /api/db even when active database is set', async () => {
    const fetchMock = mockFetchOk({ status: 'ok', databases: [] });
    setActiveDatabase('banking-ledger');
    expect(getActiveDatabase()).toBe('banking-ledger');

    await api.getMe();
    await api.getHealth();
    await api.listDatabases();

    expect(fetchMock.mock.calls.map((c) => c[0])).toEqual([
      '/api/me',
      '/api/health',
      '/api/databases',
    ]);
  });

  it('I6/I12: switching active database routes all read and write calls strictly to that database', async () => {
    const fetchMock = mockFetchOk({});

    setActiveDatabase('support-swarm');
    await api.getOverview();
    await api.listIncidents({ phase: 'CONTAINED', limit: 25, offset: 0 });
    await api.listTables();
    await api.listPolicies();
    await api.listAlerts({ kind: 'GUARD_BREACH', limit: 10, offset: 5 });
    await api.listActions({ approval_status: 'REQUIRED', status: 'PENDING', limit: 50 });
    await api.previewStep('step-1');

    setActiveDatabase('banking-ledger');
    await api.getOverview();
    await api.listPolicies();
    await api.createIncident({ step_id: 'step-2', reason: 'poisoned ledger entry' });
    await api.resolveReview('inc-9', {
      table: 'LedgerEntries',
      row_key: '["e-1"]',
      choice: 'apply_policy',
    });
    await api.resumeAll();

    const urls = fetchMock.mock.calls.map((c) => c[0]);
    expect(urls).toEqual([
      '/api/db/support-swarm/overview',
      '/api/db/support-swarm/incidents?phase=CONTAINED&limit=25&offset=0',
      '/api/db/support-swarm/tables',
      '/api/db/support-swarm/policies',
      '/api/db/support-swarm/alerts?kind=GUARD_BREACH&limit=10&offset=5',
      '/api/db/support-swarm/actions?approval_status=REQUIRED&status=PENDING&limit=50',
      '/api/db/support-swarm/preview',
      '/api/db/banking-ledger/overview',
      '/api/db/banking-ledger/policies',
      '/api/db/banking-ledger/incidents',
      '/api/db/banking-ledger/incidents/inc-9/reviews',
      '/api/db/banking-ledger/resume',
    ]);
  });

  it('I6/I12: createApiClient supports explicit per-database binding and unprefixed fallback', async () => {
    const fetchMock = mockFetchOk({});
    const clientA = createApiClient('support-swarm');
    const clientB = createApiClient('banking-ledger');
    const fallbackClient = createApiClient(null);

    await clientA.listTableRows('Orders', { quarantined: true, limit: 20 });
    await clientB.getRowHistory('LedgerEntries', '["e-1"]');
    await clientB.getRowDiff('LedgerEntries', '["e-1"]', '2026-12-27T00:00:00Z');
    await clientB.getLineage('step-7', { direction: 'forward', max_depth: 5 });
    await fallbackClient.listPolicies();

    expect(fetchMock.mock.calls.map((c) => c[0])).toEqual([
      '/api/db/support-swarm/tables/Orders/rows?quarantined=true&limit=20',
      '/api/db/banking-ledger/tables/LedgerEntries/history?row_key=%5B%22e-1%22%5D',
      '/api/db/banking-ledger/tables/LedgerEntries/diff?row_key=%5B%22e-1%22%5D&commit_ts=2026-12-27T00%3A00%3A00Z',
      '/api/db/banking-ledger/lineage/step-7?direction=forward&max_depth=5',
      '/api/policies',
    ]);
  });

  it('I9: decideActionApproval posts decision without client-supplied decided_by on prefixed and unprefixed routes', async () => {
    const fetchMock = mockFetchOk({ action_id: 'act-1', approval_status: 'APPROVED' });

    setActiveDatabase('banking-ledger');
    await api.decideActionApproval('act-1', { decision: 'approve' });

    setActiveDatabase(null);
    await api.decideActionApproval('act/2', { decision: 'reject' });

    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/db/banking-ledger/actions/act-1/approval');
    expect(fetchMock.mock.calls[0]?.[1]).toMatchObject({
      method: 'POST',
      body: JSON.stringify({ decision: 'approve' }),
    });
    expect(fetchMock.mock.calls[1]?.[0]).toBe('/api/actions/act%2F2/approval');
    expect(fetchMock.mock.calls[1]?.[1]).toMatchObject({
      method: 'POST',
      body: JSON.stringify({ decision: 'reject' }),
    });
  });

  it('I6/I12: resolveDatabaseSelection prioritizes URL param, then stored DB, then registry default', () => {
    const dbs = [
      { id: 'support-swarm', default: true },
      { id: 'banking-ledger', default: false },
    ];
    expect(resolveDatabaseSelection('banking-ledger', 'support-swarm', dbs)).toBe('banking-ledger');
    expect(resolveDatabaseSelection(null, 'banking-ledger', dbs)).toBe('banking-ledger');
    expect(resolveDatabaseSelection('unknown-db', 'banking-ledger', dbs)).toBe('banking-ledger');
    expect(resolveDatabaseSelection('unknown-db', 'also-unknown', dbs)).toBe('support-swarm');
    expect(resolveDatabaseSelection(null, null, dbs)).toBe('support-swarm');
    expect(resolveDatabaseSelection(null, null, [])).toBeNull();
  });
});
