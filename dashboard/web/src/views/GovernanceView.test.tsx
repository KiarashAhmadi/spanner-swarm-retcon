import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { setActiveDatabase } from '../api/client';
import { ToastProvider } from '../components/Toast';
import { AppProvider, DB_STORAGE_KEY } from '../context/AppContext';
import { Shell } from '../components/Shell';
import { GovernanceView } from './GovernanceView';
import { OverviewView } from './OverviewView';

// Signal React 19 testing environment for act().
(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

async function flush() {
  for (let i = 0; i < 6; i++) {
    await act(async () => {
      await Promise.resolve();
    });
  }
}

function installFetchMock(requests: Array<{ url: string; method: string }>) {
  const defaultAlerts = [
    {
      alert_id: 'al-guard-1',
      kind: 'GUARD_BREACH',
      severity: 'CRITICAL',
      table: 'Customers',
      row_key: '["cust-42"]',
      source: 'guard:vip-blast-radius',
      detail: { matched_rows: 12 },
      created_at: '2026-12-27T01:05:00Z',
    },
  ];
  const secondaryAlerts = [
    {
      alert_id: 'al-1',
      kind: 'QUARANTINED_ROW_MUTATED_EXTERNALLY',
      severity: 'HIGH',
      table: 'AccountBalances',
      row_key: '["acct-1"]',
      transaction_tag: 'erp-sync',
      source: 'detector',
      detail: { mod_type: 'UPDATE' },
      created_at: '2026-12-27T01:00:00Z',
    },
  ];

  const fetchMock = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    requests.push({ url, method });

    const respond = (data: unknown) => ({
      ok: true,
      status: 200,
      statusText: 'OK',
      text: async () => JSON.stringify(data),
    });

    if (url === '/api/me') {
      return respond({ email: 'ops@example.com', auth_mode: 'iap' });
    }
    if (url === '/api/health') {
      return respond({ status: 'ok' });
    }
    if (url === '/api/databases') {
      return respond({
        databases: [
          { id: 'support-swarm', default: true },
          { id: 'brownfield-db', default: false },
        ],
      });
    }
    if (url.includes('/overview')) {
      const isSecondary = url.startsWith('/api/db/brownfield-db/');
      return respond(
        isSecondary
          ? {
              as_of: '2026-12-27T01:02:00Z',
              incidents_by_phase: { FLAGGED: 1, RESOLVED: 1 },
              open_reviews: 0,
              open_alerts: 2,
              active_quarantined_rows: 1,
              total_steps: 8,
              quarantined_steps: 2,
            }
          : {
              as_of: '2026-12-27T01:00:00Z',
              incidents_by_phase: { CONTAINED: 1, REVIEW: 2, RESOLVED: 4 },
              open_reviews: 2,
              open_alerts: 1,
              active_quarantined_rows: 3,
              total_steps: 12,
              quarantined_steps: 5,
            },
      );
    }
    if (url.includes('/alerts')) {
      const isSecondary = url.startsWith('/api/db/brownfield-db/');
      const kind = new URL(url, 'http://localhost').searchParams.get('kind');
      const all = isSecondary ? secondaryAlerts : defaultAlerts;
      const filtered = kind ? all.filter((a) => a.kind === kind) : all;
      return respond({
        alerts: filtered,
        has_more: false,
        next_offset: 0,
      });
    }
    if (url.includes('/policies')) {
      return respond({
        policies: [
          {
            table: 'LedgerEntries',
            policy: 'APPEND_REVERSAL',
            delta_columns: null,
            reversal_config: { mode: 'ROW', negate_columns: ['Amount'] },
          },
          {
            table: 'AccountBalances',
            policy: 'DELTA_RECONCILE',
            delta_columns: ['Balance'],
            reversal_config: null,
          },
        ],
      });
    }
    return respond({});
  });
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

describe('Dashboard database selector, overview, and governance views (I6, I12)', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
    window.localStorage.clear();
    setActiveDatabase(null);
    // Stub ResizeObserver & matchMedia for jsdom.
    vi.stubGlobal(
      'ResizeObserver',
      class {
        observe() {}
        unobserve() {}
        disconnect() {}
      },
    );
    Object.defineProperty(window, 'matchMedia', {
      writable: true,
      value: vi.fn().mockImplementation(() => ({
        matches: true, // reduced motion -> deterministic synchronous renders
        addEventListener: () => {},
        removeEventListener: () => {},
      })),
    });
  });

  afterEach(async () => {
    await act(async () => {
      root.unmount();
    });
    container.remove();
    window.localStorage.clear();
    setActiveDatabase(null);
    vi.unstubAllGlobals();
  });

  it('I6/I12: renders OverviewView without drift panels across registered databases', async () => {
    const requests: Array<{ url: string; method: string }> = [];
    installFetchMock(requests);

    await act(async () => {
      root.render(
        <MemoryRouter initialEntries={['/']}>
          <ToastProvider>
            <AppProvider>
              <Shell>
                <Routes>
                  <Route path="/" element={<OverviewView />} />
                  <Route path="/governance" element={<GovernanceView />} />
                </Routes>
              </Shell>
            </AppProvider>
          </ToastProvider>
        </MemoryRouter>,
      );
    });
    await flush();

    // No drift alert panel, drift KPI, or change-stream partition watermarks section.
    expect(container.querySelector('[data-testid="overview-drift-alert"]')).toBeNull();
    expect(container.textContent).not.toContain('Drift events');
    expect(container.textContent).not.toContain('Change-stream partition watermarks');

    // Five remaining KPI cards render with expected counts on default database.
    expect(container.querySelectorAll('.card-grid--kpis > *')).toHaveLength(5);
    expect(container.textContent).toContain('Active incidents');
    expect(container.textContent).toContain('Open reviews');
    expect(container.textContent).toContain('Quarantined rows');
    expect(container.textContent).toContain('Quarantined steps');
    expect(container.textContent).toContain('Open alerts');
    expect(container.textContent).toContain('Guard & historical alerts');

    expect(container.querySelector('[data-testid="kpi-active-incidents"]')?.textContent).toBe('3');
    expect(container.querySelector('[data-testid="kpi-open-reviews"]')?.textContent).toBe('2');
    expect(container.querySelector('[data-testid="kpi-quarantined-rows"]')?.textContent).toBe('3');
    expect(container.querySelector('[data-testid="kpi-quarantined-steps"]')?.textContent).toBe('5');
    expect(container.querySelector('[data-testid="kpi-open-alerts"]')?.textContent).toBe('1');

    const openReviewsLink = container
      .querySelector('[data-testid="kpi-open-reviews"]')
      ?.closest('a');
    expect(openReviewsLink?.getAttribute('href')).toBe('/incidents?phase=REVIEW');

    // Hero buttons and phase breakdown remain intact.
    expect(container.querySelector('[data-testid="overview-resume-btn"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="overview-flag-btn"]')).not.toBeNull();
    expect(container.textContent).toContain('Incidents by phase');

    // Switch to brownfield-db and verify overview counts refresh with no drift panels.
    const dbBtn = container.querySelector('[data-testid="db-selector-btn"]') as HTMLButtonElement | null;
    expect(dbBtn).not.toBeNull();
    await act(async () => {
      dbBtn!.click();
    });
    await flush();
    const secondaryOpt = document.querySelector('[data-testid="db-option-brownfield-db"]') as HTMLButtonElement | null;
    expect(secondaryOpt).not.toBeNull();
    await act(async () => {
      secondaryOpt!.click();
    });
    await flush();

    expect(requests.some((r) => r.url.startsWith('/api/db/brownfield-db/overview'))).toBe(true);
    expect(container.querySelector('[data-testid="overview-drift-alert"]')).toBeNull();
    expect(container.textContent).not.toContain('Drift events');
    expect(container.textContent).not.toContain('Change-stream partition watermarks');
    expect(container.querySelector('[data-testid="kpi-active-incidents"]')?.textContent).toBe('1');
    expect(container.querySelector('[data-testid="kpi-open-reviews"]')?.textContent).toBe('0');
    expect(container.querySelector('[data-testid="kpi-quarantined-rows"]')?.textContent).toBe('1');
    expect(container.querySelector('[data-testid="kpi-quarantined-steps"]')?.textContent).toBe('2');
    expect(container.querySelector('[data-testid="kpi-open-alerts"]')?.textContent).toBe('2');
  });

  it('I6/I12: switches databases in Shell, persists selection, and renders read-only alerts and policies', async () => {
    const requests: Array<{ url: string; method: string }> = [];
    installFetchMock(requests);

    await act(async () => {
      root.render(
        <MemoryRouter initialEntries={['/governance']}>
          <ToastProvider>
            <AppProvider>
              <Shell>
                <Routes>
                  <Route path="/" element={<OverviewView />} />
                  <Route path="/governance" element={<GovernanceView />} />
                  <Route path="/policies" element={<GovernanceView />} />
                  <Route path="/alerts" element={<GovernanceView />} />
                </Routes>
              </Shell>
            </AppProvider>
          </ToastProvider>
        </MemoryRouter>,
      );
    });
    await flush();

    // Default database is selected and stored in localStorage.
    const dbBtn = container.querySelector('[data-testid="db-selector-btn"]') as HTMLButtonElement | null;
    expect(dbBtn).not.toBeNull();
    expect(dbBtn?.textContent).toContain('support-swarm');
    expect(window.localStorage.getItem(DB_STORAGE_KEY)).toBe('support-swarm');

    // Default tab is Alerts and no Approvals tab or /actions calls exist.
    expect(container.querySelector('[data-testid="gov-tab-approvals"]')).toBeNull();
    expect(container.querySelector('[data-testid="governance-alerts-section"]')).not.toBeNull();
    expect(container.textContent).toContain('Policies & alerts');
    expect(container.textContent).toContain(
      'Inspect read-only guard and historical alerts and review per-table recovery policies',
    );

    // Default database renders GUARD_BREACH alert.
    expect(container.querySelector('[data-testid="alert-row-al-guard-1"]')).not.toBeNull();
    expect(container.textContent).toContain('GUARD_BREACH');
    expect(container.textContent).toContain('guard:vip-blast-radius');

    // Filter to QUARANTINED_ROW_MUTATED_EXTERNALLY on default database -> updated empty state.
    const extChip = container.querySelector(
      '[data-testid="alert-kind-chip-QUARANTINED_ROW_MUTATED_EXTERNALLY"]',
    ) as HTMLButtonElement | null;
    expect(extChip).not.toBeNull();
    await act(async () => {
      extChip!.click();
    });
    await flush();
    expect(requests.some((r) => r.url.includes('kind=QUARANTINED_ROW_MUTATED_EXTERNALLY'))).toBe(true);
    expect(container.querySelector('[data-testid="alert-row-al-guard-1"]')).toBeNull();
    expect(container.textContent).toContain(
      'Guard-rule breaches appear here alongside any historical pre-M12 alerts.',
    );

    // Filter to GUARD_BREACH -> alert reappears.
    const guardChip = container.querySelector(
      '[data-testid="alert-kind-chip-GUARD_BREACH"]',
    ) as HTMLButtonElement | null;
    expect(guardChip).not.toBeNull();
    await act(async () => {
      guardChip!.click();
    });
    await flush();
    expect(requests.some((r) => r.url.includes('kind=GUARD_BREACH'))).toBe(true);
    expect(container.querySelector('[data-testid="alert-row-al-guard-1"]')).not.toBeNull();

    // Reset filter to All before switching databases.
    const allChip = container.querySelector(
      '[data-testid="alert-kind-chip-ALL"]',
    ) as HTMLButtonElement | null;
    expect(allChip).not.toBeNull();
    await act(async () => {
      allChip!.click();
    });
    await flush();

    // Open database selector menu and switch to brownfield-db.
    await act(async () => {
      dbBtn!.click();
    });
    await flush();
    const secondaryOpt = document.querySelector('[data-testid="db-option-brownfield-db"]') as HTMLButtonElement | null;
    expect(secondaryOpt).not.toBeNull();
    await act(async () => {
      secondaryOpt!.click();
    });
    await flush();

    expect(window.localStorage.getItem(DB_STORAGE_KEY)).toBe('brownfield-db');
    expect(requests.some((r) => r.url.startsWith('/api/db/brownfield-db/alerts'))).toBe(true);
    expect(requests.some((r) => r.url.includes('/actions'))).toBe(false);

    // Historical QUARANTINED_ROW_MUTATED_EXTERNALLY alert from brownfield-db renders cleanly.
    expect(container.querySelector('[data-testid="alert-row-al-1"]')).not.toBeNull();
    expect(container.textContent).toContain('QUARANTINED_ROW_MUTATED_EXTERNALLY');
    expect(container.textContent).toContain('erp-sync');

    // Filter chip on brownfield-db retains historical alert.
    await act(async () => {
      extChip!.click();
    });
    await flush();
    expect(
      requests.some(
        (r) =>
          r.url.startsWith('/api/db/brownfield-db/alerts') &&
          r.url.includes('kind=QUARANTINED_ROW_MUTATED_EXTERNALLY'),
      ),
    ).toBe(true);
    expect(container.querySelector('[data-testid="alert-row-al-1"]')).not.toBeNull();

    // Switch to Policies tab and verify read-only table policies rendering.
    const policiesTab = container.querySelector('[data-testid="gov-tab-policies"]') as HTMLButtonElement | null;
    expect(policiesTab).not.toBeNull();
    await act(async () => {
      policiesTab!.click();
    });
    await flush();
    expect(requests.some((r) => r.url.startsWith('/api/db/brownfield-db/policies'))).toBe(true);
    expect(container.querySelector('[data-testid="policy-row-LedgerEntries"]')).not.toBeNull();
    expect(container.textContent).toContain('APPEND_REVERSAL');
    expect(container.textContent).toContain('DELTA_RECONCILE');
  });
});
