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

describe('Dashboard database selector and governance views (I6, I12)', () => {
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

  it('I6/I12: switches databases in Shell, persists selection, and renders read-only alerts and policies', async () => {
    const requests: Array<{ url: string; method: string }> = [];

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
        return respond({
          as_of: '2026-12-27T01:00:00Z',
          incidents_by_phase: {},
          open_reviews: 0,
          open_alerts: 1,
          active_quarantined_rows: 0,
          total_drift_events: 0,
          total_steps: 5,
          quarantined_steps: 0,
          recent_drift: [],
          partitions: [],
        });
      }
      if (url.includes('/alerts')) {
        const isSecondary = url.startsWith('/api/db/brownfield-db/');
        return respond({
          alerts: isSecondary
            ? [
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
              ]
            : [],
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

    // Read-only alert from brownfield-db renders cleanly.
    expect(container.querySelector('[data-testid="alert-row-al-1"]')).not.toBeNull();
    expect(container.textContent).toContain('QUARANTINED_ROW_MUTATED_EXTERNALLY');
    expect(container.textContent).toContain('erp-sync');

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
