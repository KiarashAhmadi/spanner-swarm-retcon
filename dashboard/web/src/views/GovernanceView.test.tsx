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

describe('Dashboard database selector, governance views, and action approval UI (I6, I9, I12)', () => {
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

  it('I6/I9/I12: switches databases in Shell, persists selection, renders policies/alerts, and approves gated actions', async () => {
    const requests: Array<{ url: string; method: string; body?: string }> = [];

    const fetchMock = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? 'GET';
      const body = typeof init?.body === 'string' ? init.body : undefined;
      requests.push({ url, method, body });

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
          actions_by_status: { PENDING: 1 },
          active_quarantined_rows: 0,
          total_drift_events: 0,
          total_steps: 5,
          quarantined_steps: 0,
          compensation_actions: [],
          recent_drift: [],
          partitions: [],
        });
      }
      if (url.includes('/actions/act-42/approval') && method === 'POST') {
        return respond({
          action_id: 'act-42',
          step_id: 'step-9',
          action_type: 'refund.issue',
          status: 'PENDING',
          approval_status: 'APPROVED',
          approved_by: 'ops@example.com',
          hold_until: '2026-12-28T01:00:00Z',
          created_at: '2026-12-27T01:00:00Z',
          payload: { amount: 1500 },
        });
      }
      if (url.includes('/actions')) {
        const isSecondary = url.startsWith('/api/db/brownfield-db/');
        return respond({
          actions: isSecondary
            ? [
                {
                  action_id: 'act-42',
                  step_id: 'step-9',
                  action_type: 'refund.issue',
                  status: 'PENDING',
                  approval_status: 'REQUIRED',
                  approved_by: null,
                  hold_until: '2026-12-28T01:00:00Z',
                  created_at: '2026-12-27T01:00:00Z',
                  payload: { amount: 1500 },
                },
              ]
            : [],
          has_more: false,
          next_offset: 0,
        });
      }
      if (url.includes('/alerts')) {
        return respond({
          alerts: [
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
          ],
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
                  <Route path="/actions" element={<GovernanceView />} />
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
    expect(requests.some((r) => r.url.startsWith('/api/db/brownfield-db/actions'))).toBe(true);

    // Gated action from brownfield-db renders with Approve button.
    const approveBtn = container.querySelector('[data-testid="approve-action-act-42"]') as HTMLButtonElement | null;
    expect(approveBtn).not.toBeNull();

    await act(async () => {
      approveBtn!.click();
    });
    await flush();

    // Confirm approval inside the Liquid Glass dialog.
    const confirmBtn = document.querySelector(
      '[data-testid="action-approval-dialog-confirm"]',
    ) as HTMLButtonElement | null;
    expect(confirmBtn).not.toBeNull();
    await act(async () => {
      confirmBtn!.click();
    });
    await flush();

    const approvalCall = requests.find(
      (r) => r.url === '/api/db/brownfield-db/actions/act-42/approval' && r.method === 'POST',
    );
    expect(approvalCall).toBeDefined();
    expect(approvalCall?.body).toBe(JSON.stringify({ decision: 'approve' }));

    // Reject button also opens confirmation dialog and POSTs {decision: "reject"} without decided_by.
    const rejectBtn = container.querySelector('[data-testid="reject-action-act-42"]') as HTMLButtonElement | null;
    expect(rejectBtn).not.toBeNull();
    await act(async () => {
      rejectBtn!.click();
    });
    await flush();
    const rejectConfirmBtn = document.querySelector(
      '[data-testid="action-approval-dialog-confirm"]',
    ) as HTMLButtonElement | null;
    expect(rejectConfirmBtn).not.toBeNull();
    await act(async () => {
      rejectConfirmBtn!.click();
    });
    await flush();
    const rejectCall = requests.find(
      (r) =>
        r.url === '/api/db/brownfield-db/actions/act-42/approval' &&
        r.method === 'POST' &&
        r.body === JSON.stringify({ decision: 'reject' }),
    );
    expect(rejectCall).toBeDefined();

    // Switch to Alerts tab and verify read-only alert rendering.
    const alertsTab = container.querySelector('[data-testid="gov-tab-alerts"]') as HTMLButtonElement | null;
    expect(alertsTab).not.toBeNull();
    await act(async () => {
      alertsTab!.click();
    });
    await flush();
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
    expect(container.querySelector('[data-testid="policy-row-LedgerEntries"]')).not.toBeNull();
    expect(container.textContent).toContain('APPEND_REVERSAL');
    expect(container.textContent).toContain('DELTA_RECONCILE');
  });
});
