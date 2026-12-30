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

describe('API client multi-database prefixing and isolation (I6, I12)', () => {
  afterEach(() => {
    setActiveDatabase(null);
    vi.unstubAllGlobals();
  });

  it('I6/I12: apiPath prefixes database-scoped paths only when a database is active', () => {
    expect(apiPath('/overview', null)).toBe('/api/overview');
    expect(apiPath('/overview', '')).toBe('/api/overview');
    expect(apiPath('/overview', '   ')).toBe('/api/overview');
    expect(apiPath('policies', null)).toBe('/api/policies');

    expect(apiPath('/overview', 'primary-db')).toBe('/api/db/primary-db/overview');
    expect(apiPath('/policies', 'secondary-db')).toBe('/api/db/secondary-db/policies');
    expect(apiPath('alerts?kind=GUARD_BREACH', 'team/prod')).toBe(
      '/api/db/team%2Fprod/alerts?kind=GUARD_BREACH',
    );
  });

  it('I6/I12: global endpoints never prefix with /api/db even when active database is set', async () => {
    const fetchMock = mockFetchOk({ status: 'ok', databases: [] });
    setActiveDatabase('secondary-db');
    expect(getActiveDatabase()).toBe('secondary-db');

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

    setActiveDatabase('primary-db');
    await api.getOverview();
    await api.listIncidents({ phase: 'CONTAINED', limit: 25, offset: 0 });
    await api.listTables();
    await api.listPolicies();
    await api.listAlerts({ kind: 'GUARD_BREACH', limit: 10, offset: 5 });
    await api.previewStep('step-1');

    setActiveDatabase('secondary-db');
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
      '/api/db/primary-db/overview',
      '/api/db/primary-db/incidents?phase=CONTAINED&limit=25&offset=0',
      '/api/db/primary-db/tables',
      '/api/db/primary-db/policies',
      '/api/db/primary-db/alerts?kind=GUARD_BREACH&limit=10&offset=5',
      '/api/db/primary-db/preview',
      '/api/db/secondary-db/overview',
      '/api/db/secondary-db/policies',
      '/api/db/secondary-db/incidents',
      '/api/db/secondary-db/incidents/inc-9/reviews',
      '/api/db/secondary-db/resume',
    ]);
  });

  it('I6/I12: createApiClient supports explicit per-database binding and unprefixed fallback', async () => {
    const fetchMock = mockFetchOk({});
    const clientA = createApiClient('primary-db');
    const clientB = createApiClient('secondary-db');
    const fallbackClient = createApiClient(null);

    await clientA.listTableRows('Records', { quarantined: true, limit: 20 });
    await clientB.getRowHistory('LedgerEntries', '["e-1"]');
    await clientB.getRowDiff('LedgerEntries', '["e-1"]', '2026-12-27T00:00:00Z');
    await clientB.getLineage('step-7', { direction: 'forward', max_depth: 5 });
    await fallbackClient.listPolicies();

    expect(fetchMock.mock.calls.map((c) => c[0])).toEqual([
      '/api/db/primary-db/tables/Records/rows?quarantined=true&limit=20',
      '/api/db/secondary-db/tables/LedgerEntries/history?row_key=%5B%22e-1%22%5D',
      '/api/db/secondary-db/tables/LedgerEntries/diff?row_key=%5B%22e-1%22%5D&commit_ts=2026-12-27T00%3A00%3A00Z',
      '/api/db/secondary-db/lineage/step-7?direction=forward&max_depth=5',
      '/api/policies',
    ]);
  });

  it('I6/I12: resolveDatabaseSelection prioritizes URL param, then stored DB, then registry default', () => {
    const dbs = [
      { id: 'primary-db', default: true },
      { id: 'secondary-db', default: false },
    ];
    expect(resolveDatabaseSelection('secondary-db', 'primary-db', dbs)).toBe('secondary-db');
    expect(resolveDatabaseSelection(null, 'secondary-db', dbs)).toBe('secondary-db');
    expect(resolveDatabaseSelection('unknown-db', 'secondary-db', dbs)).toBe('secondary-db');
    expect(resolveDatabaseSelection('unknown-db', 'also-unknown', dbs)).toBe('primary-db');
    expect(resolveDatabaseSelection(null, null, dbs)).toBe('primary-db');
    expect(resolveDatabaseSelection(null, null, [])).toBeNull();
  });
});
