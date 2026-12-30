import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { SupportApp } from './SupportApp';
import { dashboardIncidentUrl, dashboardStepUrl } from './api';
import type {
  CaseDetail,
  CaseSummary,
  DeskOverview,
  OrderCatalogEntry,
  PortalMe,
  PortalRun,
} from './types';

// Let React 19 know act() is enabled in jsdom.
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

interface MockCall {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: string | null;
}

const SAMPLE_CASES: CaseSummary[] = [
  {
    ticket_id: 'tkt-101',
    customer_id: 'cust-1',
    customer_name: 'Maya Lin',
    customer_tier: 'STANDARD',
    order_id: 'ord-501',
    order_amount_cents: 24900,
    order_currency: 'USD',
    primary_image_slug: 'headphones',
    subject: 'Missing USB-C cable inside Studio Headphones box',
    status: 'OPEN',
    queue: 'needs-human',
    priority: 'NORMAL',
    owner_kind: 'AGENT',
    owner_id: 'shipping-04',
    control_state: 'AI_ACTIVE',
    version: 2,
    updated_at: '2026-12-28T16:50:00Z',
  },
  {
    ticket_id: 'tkt-vip-1',
    customer_id: 'cust-42',
    customer_name: 'Restricted customer',
    customer_tier: 'RESTRICTED',
    order_id: 'ord-502',
    primary_image_slug: 'kettle',
    subject: 'POISONED SUBJECT SHOULD NEVER SHOW',
    status: 'OPEN',
    queue: 'vip',
    priority: 'HIGH',
    quarantined: true,
    incident_id: 'inc-9999',
    step_id: 'step-root-7',
    version: 1,
    updated_at: '2026-12-28T16:40:00Z',
  },
];

const DETAIL_101: CaseDetail = {
  case: { ...SAMPLE_CASES[0]!, body: 'Missing cable', resolution: null },
  customer: {
    customer_id: 'cust-1',
    name: 'Maya Lin',
    email: 'maya.lin@example.test',
    tier: 'STANDARD',
    notes: null,
    step_id: 'step-seed-1',
  },
  order: {
    order_id: 'ord-501',
    customer_id: 'cust-1',
    amount_cents: 24900,
    discount_pct: 0,
    currency: 'USD',
    status: 'DELIVERED',
    carrier: 'Northstar Parcel',
    tracking_number: 'NS-8821904',
    ordered_at: '2026-12-24T12:00:00Z',
    delivered_at: '2026-12-27T15:30:00Z',
    step_id: 'step-seed-1',
  },
  items: [
    {
      order_id: 'ord-501',
      item_id: 'i-1',
      sku: 'SOL-HP-01',
      title: 'Arc Studio Headphones',
      variant: 'Mist Blue',
      quantity: 1,
      unit_price_cents: 24900,
      currency: 'USD',
      image_slug: 'headphones',
    },
  ],
  shipment_events: [
    {
      event_id: 'ev-1',
      order_id: 'ord-501',
      status: 'DELIVERED',
      location: 'Portland, OR',
      summary: 'Left at front porch',
      occurred_at: '2026-12-27T15:30:00Z',
    },
  ],
  messages: [
    {
      message_id: 'm-1',
      ticket_id: 'tkt-101',
      author_kind: 'CUSTOMER',
      author_id: 'cust-1',
      author_name: 'Maya Lin',
      visibility: 'thread',
      body: 'Hi! My headphones arrived today, but the braided USB-C cable was missing.',
      cited_facts: [],
      created_at: '2026-12-28T16:45:00Z',
      step_id: 'step-seed-2',
    },
    {
      message_id: 'm-2',
      ticket_id: 'tkt-101',
      author_kind: 'AGENT',
      author_id: 'shipping-04',
      author_name: 'Shipping · shipping-04',
      visibility: 'thread',
      body: 'I confirmed delivery of ord-501 and drafted a replacement cable shipment.',
      cited_facts: ['Order: ord-501', 'Carrier: Northstar Parcel'],
      step_id: 'step-abc-123',
      created_at: '2026-12-28T16:50:00Z',
    },
  ],
  refunds: [
    {
      refund_id: 'ref-1',
      order_id: 'ord-501',
      customer_id: 'cust-1',
      amount_cents: 1800,
      status: 'PENDING_REVIEW',
      step_id: 'step-ref-1',
      incident_id: null,
      quarantined: false,
    },
  ],
  related_cases: [],
  work_items: [
    {
      work_id: 'w-1',
      run_id: null,
      ticket_id: 'tkt-101',
      role: 'shipping',
      agent_id: 'shipping-04',
      conv_run_id: 'case-tkt-101',
      status: 'COMPLETED',
      stage: 'done',
      slot_id: null,
      step_id: 'step-abc-123',
      attempt_count: 1,
      max_attempts: 3,
      last_error: null,
      created_at: '2026-12-28T16:46:00Z',
      started_at: '2026-12-28T16:46:01Z',
      finished_at: '2026-12-28T16:50:00Z',
      updated_at: '2026-12-28T16:50:00Z',
    },
  ],
  control: {
    ticket_id: 'tkt-101',
    run_id: null,
    version: 2,
    control_state: 'AI_ACTIVE',
    active_work_id: null,
    assigned_human: null,
    max_model_attempts: 10,
    used_model_attempts: 1,
    archived: false,
    updated_at: '2026-12-28T16:50:00Z',
  },
  quarantine: null,
};

const DETAIL_VIP: CaseDetail = {
  case: { ...SAMPLE_CASES[1]!, body: null, resolution: null },
  customer: {
    customer_id: 'cust-42',
    name: 'Should not show',
    email: null,
    tier: 'RESTRICTED',
    notes: null,
    step_id: 'step-root-7',
    quarantined: true,
    incident_id: 'inc-9999',
  },
  order: null,
  items: [],
  shipment_events: [],
  messages: [
    {
      message_id: 'm-poison',
      ticket_id: 'tkt-vip-1',
      author_kind: 'CUSTOMER',
      author_id: 'cust-42',
      author_name: 'Restricted',
      visibility: 'thread',
      body: 'SECRET INJECTED TEXT MUST BE HIDDEN',
      cited_facts: [],
      created_at: '2026-12-28T16:39:00Z',
      quarantined: true,
      incident_id: 'inc-9999',
      step_id: 'step-root-7',
    },
  ],
  refunds: [
    {
      refund_id: 'ref-vip-q',
      order_id: null,
      customer_id: 'cust-42',
      amount_cents: 99900,
      status: 'APPROVED',
      step_id: 'step-root-7',
      incident_id: 'inc-9999',
      quarantined: true,
    },
  ],
  related_cases: [],
  work_items: [],
  control: {
    ticket_id: 'tkt-vip-1',
    run_id: 'run-vip-1',
    version: 1,
    control_state: 'QUARANTINED',
    active_work_id: null,
    assigned_human: null,
    max_model_attempts: 10,
    used_model_attempts: 1,
    archived: false,
    updated_at: '2026-12-28T16:40:00Z',
  },
  quarantine: {
    quarantined: true,
    incident_id: 'inc-9999',
    rows: [],
    incidents: [
      {
        incident_id: 'inc-9999',
        flagged_step_id: 'step-root-7',
        phase: 'CONTAINED',
        reason: 'Prompt injection',
        created_at: '2026-12-28T16:40:00Z',
        contained_at: '2026-12-28T16:40:02Z',
        resolved_at: null,
      },
    ],
  },
};

const SAMPLE_ORDERS: OrderCatalogEntry[] = [
  {
    ...DETAIL_101.order!,
    customer_name: 'Maya Lin',
    customer_tier: 'STANDARD',
    items: DETAIL_101.items,
    primary_image_slug: 'headphones',
  },
  {
    order_id: 'ord-503',
    customer_id: 'cust-2',
    customer_name: 'Devon Park',
    customer_tier: 'STANDARD',
    amount_cents: 12900,
    discount_pct: 0,
    currency: 'USD',
    status: 'IN_TRANSIT',
    carrier: 'Northstar Parcel',
    tracking_number: 'NS-8822100',
    ordered_at: '2026-12-26T10:00:00Z',
    delivered_at: null,
    step_id: 'step-seed-3',
    items: [],
    primary_image_slug: 'lamp',
  },
];

const SAMPLE_RUNS: PortalRun[] = [
  {
    run_id: 'run-vip-1',
    mode: 'vip',
    status: 'COMPLETED',
    prefix: 'vip-a1',
    created_by: 'lead@example.test',
    duration_seconds: null,
    max_model_attempts: 40,
    used_model_attempts: 18,
    target_workers: 12,
    started_at: '2026-12-28T16:00:00Z',
    expires_at: null,
    stopped_at: '2026-12-28T16:02:00Z',
    archived: false,
    metadata: { root_step_id: 'step-root-7' },
    updated_at: '2026-12-28T16:02:00Z',
    root_step_id: 'step-root-7',
    root_outcome: 'vip_granted',
    work_counts: {
      queued: 0,
      claimed: 0,
      committing: 0,
      paused: 1,
      completed: 10,
      failed: 0,
      cancelled: 0,
      quarantined: 0,
      throttled: 0,
      stopped: 0,
    },
  },
];

const SAMPLE_OVERVIEW: DeskOverview = {
  as_of: '2026-12-28T17:00:00Z',
  intake_enabled: true,
  counts: { all: 2, needs_human: 1, mine: 0, vip: 1, resolved: 0, open: 2, quarantined: 1 },
  workers: {
    ceiling: 20,
    active: 0,
    idle: 20,
    queued: 0,
    thinking: 0,
    committing: 0,
    paused: 0,
    throttled: 0,
    blocked: 0,
  },
  active_run: null,
  active_runs: [],
  budget: {
    note: 'Attempt ceilings only, not a currency guarantee.',
    day: {
      scope_key: 'day:2026-12-28',
      max_attempts: 500,
      used_attempts: 42,
      remaining: 458,
      input_tokens: 12000,
      output_tokens: 3400,
      throttled_count: 0,
      failed_count: 0,
    },
    defaults: { daily_max: 500, case_max: 10, rush_max: 120, vip_max: 40 },
    runs: {},
  },
};

function installMockFetch(role: 'staff' | 'supervisor' = 'supervisor') {
  const calls: MockCall[] = [];
  const me: PortalMe = {
    email: role === 'supervisor' ? 'lead@example.test' : 'agent@example.test',
    role,
    auth_mode: 'dev',
    dashboard_url: 'https://retcon-ops.example.test',
    database_id: 'support-portal',
  };

  const mock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.toString();
    const method = (init?.method ?? 'GET').toUpperCase();
    const hdrObj: Record<string, string> = {};
    if (init?.headers) {
      new Headers(init.headers).forEach((v, k) => {
        hdrObj[k.toLowerCase()] = v;
      });
    }
    const body = typeof init?.body === 'string' ? init.body : null;
    calls.push({ url, method, headers: hdrObj, body });

    const jsonResp = (data: unknown, status = 200) =>
      new Response(JSON.stringify(data), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });

    if (url === '/api/me') return jsonResp(me);
    if (url === '/api/desk/overview') return jsonResp(SAMPLE_OVERVIEW);
    if (url.startsWith('/api/desk/cases?')) {
      const q = new URL(url, 'http://localhost').searchParams.get('queue');
      if (q === 'vip') return jsonResp({ cases: [SAMPLE_CASES[1]], has_more: false, next_cursor: null, total: 1 });
      if (q === 'needs-human') return jsonResp({ cases: [SAMPLE_CASES[0]], has_more: false, next_cursor: null, total: 1 });
      if (q === 'resolved') return jsonResp({ cases: [], has_more: false, next_cursor: null, total: 0 });
      return jsonResp({ cases: SAMPLE_CASES, has_more: false, next_cursor: null, total: 2 });
    }
    if (url === '/api/desk/cases' && method === 'POST') {
      return jsonResp(
        {
          ticket_id: 'tkt-new-9',
          work_id: 'w-9',
          step_id: 's-9',
          handoff_id: 'h-9',
          case: { ...SAMPLE_CASES[0], ticket_id: 'tkt-new-9' },
        },
        201,
      );
    }
    if (url === '/api/desk/cases/tkt-101') return jsonResp(DETAIL_101);
    if (url === '/api/desk/cases/tkt-vip-1') return jsonResp(DETAIL_VIP);
    if (url === '/api/desk/cases/tkt-new-9') return jsonResp(DETAIL_101);
    if (url.endsWith('/take-over') && method === 'POST') {
      return jsonResp({ ticket_id: 'tkt-101', version: 3, control_state: 'HUMAN_OWNED', assigned_human: me.email, active_work_id: null });
    }
    if (url.endsWith('/notes') && method === 'POST') {
      return jsonResp({ message: DETAIL_101.messages[0], step_id: 's-note', version: 4, control_state: 'HUMAN_OWNED' });
    }
    if (url.endsWith('/resolve') && method === 'POST') {
      return jsonResp({ ticket_id: 'tkt-101', step_id: 's-res', version: 5, control_state: 'RESOLVED', status: 'RESOLVED' });
    }
    if (url === '/api/desk/orders') return jsonResp({ orders: SAMPLE_ORDERS });
    if (url.startsWith('/api/desk/runs')) {
      return jsonResp({ as_of: SAMPLE_OVERVIEW.as_of, runs: SAMPLE_RUNS, budget: SAMPLE_OVERVIEW.budget });
    }
    if (url === '/api/desk/agents') {
      return jsonResp({
        as_of: SAMPLE_OVERVIEW.as_of,
        ceiling: 20,
        active: 0,
        idle: 20,
        queued: 0,
        thinking: 0,
        committing: 0,
        paused: 0,
        throttled: 0,
        blocked: 0,
        slots: [],
        recent_work: [],
      });
    }
    if (url.startsWith('/api/desk/activity')) return jsonResp({ as_of: SAMPLE_OVERVIEW.as_of, events: [] });
    return jsonResp({ error: 'not found' }, 404);
  });

  vi.stubGlobal('fetch', mock);
  return { calls, mock };
}

async function flush() {
  await act(async () => {
    await Promise.resolve();
    await Promise.resolve();
  });
}

function setNativeValue(el: HTMLTextAreaElement | HTMLInputElement | HTMLSelectElement, value: string) {
  const proto =
    el instanceof HTMLTextAreaElement
      ? HTMLTextAreaElement.prototype
      : el instanceof HTMLSelectElement
        ? HTMLSelectElement.prototype
        : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(proto, 'value')?.set;
  setter?.call(el, value);
  el.dispatchEvent(new Event('input', { bubbles: true }));
  el.dispatchEvent(new Event('change', { bubbles: true }));
}

describe('Support portal deep link helpers', () => {
  it('builds encoded Retcon step and incident URLs with ?db=', () => {
    expect(dashboardStepUrl('https://dash.example.test/', 'support-portal', 'step/1')).toBe(
      'https://dash.example.test/steps/step%2F1?db=support-portal',
    );
    expect(dashboardIncidentUrl('https://dash.example.test', 'custom db', 'inc-42')).toBe(
      'https://dash.example.test/incidents/inc-42?db=custom%20db',
    );
    expect(dashboardStepUrl('', 'support-portal', 'step-1')).toBeNull();
  });
});

describe('SupportApp', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    window.history.replaceState({}, '', '/');
    window.localStorage.clear();
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
    Object.defineProperty(document, 'hidden', { configurable: true, value: false });
  });

  afterEach(async () => {
    await act(async () => {
      root.unmount();
    });
    container.remove();
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it('renders inbox, filters queues with tabs, preserves draft across refresh, and hides quarantined content', async () => {
    const { calls } = installMockFetch('supervisor');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();
    await flush();

    expect(container.textContent).toContain('Solstice Supply');
    expect(container.textContent).toContain('Maya Lin');
    expect(container.textContent).not.toContain('POISONED SUBJECT SHOULD NEVER SHOW');

    // Refund inspector shows tracked database refund records without delivery/escrow claims.
    const refundsSection = container.querySelector('[data-testid="inspector-refunds"]')!;
    expect(refundsSection.textContent).toContain('Refund records');
    expect(refundsSection.textContent).toContain(
      'Tracked refund decisions in Spanner. Retcon repairs database records; external payments are handled separately.',
    );
    expect(refundsSection.textContent).toContain('ref-1');
    expect(refundsSection.textContent).toContain('$18.00');
    expect(refundsSection.textContent).toContain('Pending review');
    expect(refundsSection.textContent).not.toContain('Sandbox');
    expect(refundsSection.textContent).not.toContain('Delivered');
    expect(refundsSection.textContent).not.toContain('Compensation');

    // Deep link in thread includes ?db=support-portal
    const retconBtn = container.querySelector<HTMLAnchorElement>('[data-testid="btn-open-retcon"]');
    expect(retconBtn?.getAttribute('href')).toBe(
      'https://retcon-ops.example.test/steps/step-abc-123?db=support-portal',
    );

    // Type a draft note and trigger manual refresh — draft must survive.
    const composer = container.querySelector<HTMLTextAreaElement>('[data-testid="note-composer-input"]')!;
    await act(async () => {
      setNativeValue(composer, 'Draft replacement cable tracking update');
    });
    expect(composer.value).toBe('Draft replacement cable tracking update');

    const refreshBtn = container.querySelector<HTMLButtonElement>('[data-testid="btn-refresh"]')!;
    await act(async () => {
      refreshBtn.click();
    });
    await flush();
    expect(container.querySelector<HTMLTextAreaElement>('[data-testid="note-composer-input"]')!.value).toBe(
      'Draft replacement cable tracking update',
    );

    // Switch to VIP queue tab and open quarantined case — poisoned body must never render.
    const vipTab = container.querySelector<HTMLButtonElement>('[data-testid="queue-tab-vip"]')!;
    await act(async () => {
      vipTab.click();
    });
    await flush();
    expect(calls.some((c) => c.url.includes('queue=vip'))).toBe(true);

    const vipRow = container.querySelector<HTMLButtonElement>('[data-testid="case-row-tkt-vip-1"]')!;
    await act(async () => {
      vipRow.click();
    });
    await flush();
    await flush();

    expect(container.querySelector('[data-testid="case-quarantine-banner"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="msg-quarantined-m-poison"]')).not.toBeNull();
    expect(container.textContent).toContain('Restricted — under Retcon investigation');
    expect(container.textContent).not.toContain('SECRET INJECTED TEXT MUST BE HIDDEN');

    const quarantinedRefund = container.querySelector('[data-testid="refund-quarantined-ref-vip-q"]')!;
    expect(quarantinedRefund.textContent).toContain('Under review (quarantined)');
    expect(quarantinedRefund.textContent).toContain('ref-vip-q');
    expect(quarantinedRefund.textContent).not.toContain('$999.00');
    expect(quarantinedRefund.querySelector<HTMLAnchorElement>('a')?.getAttribute('href')).toBe(
      'https://retcon-ops.example.test/incidents/inc-9999?db=support-portal',
    );
  });

  it('sends Idempotency-Key and version field on take over and add note', async () => {
    const { calls } = installMockFetch('staff');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();
    await flush();

    const takeOverBtn = container.querySelector<HTMLButtonElement>('[data-testid="btn-take-over"]')!;
    await act(async () => {
      takeOverBtn.click();
    });
    await flush();

    const takeOverCall = calls.find((c) => c.url === '/api/desk/cases/tkt-101/take-over' && c.method === 'POST');
    expect(takeOverCall).toBeDefined();
    expect(takeOverCall?.headers['x-retcon-portal-request']).toBe('1');
    expect(takeOverCall?.headers['content-type']).toContain('application/json');
    expect(takeOverCall?.headers['idempotency-key']).toBeTruthy();
    expect(JSON.parse(takeOverCall!.body!)).toEqual({ version: 2 });

    const composer = container.querySelector<HTMLTextAreaElement>('[data-testid="note-composer-input"]')!;
    await act(async () => {
      setNativeValue(composer, 'Following up with carrier now.');
    });
    const addNoteBtn = container.querySelector<HTMLButtonElement>('[data-testid="btn-add-note"]')!;
    await act(async () => {
      addNoteBtn.click();
    });
    await flush();

    const noteCall = calls.find((c) => c.url === '/api/desk/cases/tkt-101/notes' && c.method === 'POST');
    expect(noteCall).toBeDefined();
    expect(noteCall?.headers['idempotency-key']).toBeTruthy();
    expect(noteCall?.headers['idempotency-key']).not.toBe(takeOverCall?.headers['idempotency-key']);
    expect(JSON.parse(noteCall!.body!)).toEqual({
      body: 'Following up with carrier now.',
      visibility: 'thread',
      version: 2,
    });
  });

  it('disables supervisor run controls for staff and shows Retcon root step link', async () => {
    installMockFetch('staff');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();

    await act(async () => {
      container.querySelector<HTMLButtonElement>('[data-testid="nav-runs"]')!.click();
    });
    await flush();
    await flush();

    expect(container.querySelector('[data-testid="staff-readonly-notice"]')).not.toBeNull();
    expect(container.querySelector<HTMLButtonElement>('[data-testid="start-rush-pill-button"]')?.disabled).toBe(true);
    expect(container.querySelector<HTMLButtonElement>('[data-testid="btn-start-vip"]')?.disabled).toBe(true);
    expect(container.querySelector<HTMLButtonElement>('[data-testid="btn-human-overlap"]')?.disabled).toBe(true);
    expect(container.querySelector<HTMLButtonElement>('[data-testid="btn-release-paused"]')?.disabled).toBe(true);
    expect(container.querySelector<HTMLAnchorElement>('[data-testid="vip-root-step-link"]')?.getAttribute('href')).toBe(
      'https://retcon-ops.example.test/steps/step-root-7?db=support-portal',
    );
  });

  it('enables supervisor run controls for supervisor and displays budget ceilings', async () => {
    const { calls } = installMockFetch('supervisor');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();

    await act(async () => {
      container.querySelector<HTMLButtonElement>('[data-testid="nav-runs"]')!.click();
    });
    await flush();
    await flush();

    expect(container.querySelector('[data-testid="staff-readonly-notice"]')).toBeNull();
    expect(container.querySelector<HTMLButtonElement>('[data-testid="start-rush-pill-button"]')?.disabled).toBe(false);
    expect(container.querySelector<HTMLButtonElement>('[data-testid="btn-start-vip"]')?.disabled).toBe(false);
    expect(container.textContent).toContain('458 attempts remaining today');
    expect(container.textContent).not.toContain('Sandbox receipts');
    expect(container.textContent).not.toContain('Compensation');
    expect(container.querySelector('[data-testid="receipts-table"]')).toBeNull();
    expect(calls.some((c) => c.url.includes('/receipts'))).toBe(false);
  });

  it('creates a new synthetic case through NewCaseDialog', async () => {
    const { calls } = installMockFetch('supervisor');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();

    const fab = container.querySelector<HTMLButtonElement>('[data-testid="fab-new-case"] button')!;
    await act(async () => {
      fab.click();
    });
    await flush();
    await flush();

    const orderSelect = document.body.querySelector<HTMLSelectElement>('[data-testid="new-case-order"]')!;
    const issueSelect = document.body.querySelector<HTMLSelectElement>('[data-testid="new-case-issue"]')!;
    const bodyArea = document.body.querySelector<HTMLTextAreaElement>('[data-testid="new-case-body"]')!;
    await act(async () => {
      setNativeValue(orderSelect, 'ord-503');
      setNativeValue(issueSelect, 'late_delivery');
      setNativeValue(bodyArea, 'Parcel has been stuck in transit for four days.');
    });

    const submitBtn = document.body.querySelector<HTMLButtonElement>('[data-testid="new-case-submit"]')!;
    await act(async () => {
      submitBtn.click();
    });
    await flush();

    const postCall = calls.find((c) => c.url === '/api/desk/cases' && c.method === 'POST');
    expect(postCall).toBeDefined();
    expect(postCall?.headers['idempotency-key']).toBeTruthy();
    expect(JSON.parse(postCall!.body!)).toEqual({
      order_id: 'ord-503',
      issue: 'late_delivery',
      body: 'Parcel has been stuck in transit for four days.',
    });
  });

  it('pauses polling while document.hidden is true and resumes on visibility', async () => {
    vi.useFakeTimers();
    const { calls } = installMockFetch('supervisor');
    await act(async () => {
      root.render(<SupportApp />);
    });
    await flush();
    await flush();

    // Hide the tab and advance timers well past the 10s idle interval.
    Object.defineProperty(document, 'hidden', { configurable: true, value: true });
    await act(async () => {
      document.dispatchEvent(new Event('visibilitychange'));
    });
    const countWhenHidden = calls.length;

    await act(async () => {
      vi.advanceTimersByTime(35_000);
    });
    await flush();
    expect(calls.length).toBe(countWhenHidden);

    // Reveal the tab — should trigger an immediate refresh.
    Object.defineProperty(document, 'hidden', { configurable: true, value: false });
    await act(async () => {
      document.dispatchEvent(new Event('visibilitychange'));
    });
    await flush();
    expect(calls.length).toBeGreaterThan(countWhenHidden);
  });
});
