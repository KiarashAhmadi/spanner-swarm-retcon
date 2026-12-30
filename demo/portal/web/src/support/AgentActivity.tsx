import { Icon } from '../components/Icon';
import {
  dashboardIncidentUrl,
  dashboardStepUrl,
  formatElapsed,
  formatRoleLabel,
  formatShortTime,
  formatUtc,
} from './api';
import type { ActivityEvent, AgentsResponse, PortalMe, WorkerSlot } from './types';

interface AgentActivityProps {
  agents: AgentsResponse | null;
  activity: ActivityEvent[];
  me: PortalMe | null;
  nowMs: number;
  onOpenCase: (ticketId: string) => void;
}

function slotTone(slot: WorkerSlot): 'neutral' | 'primary' | 'warning' | 'error' {
  if (!slot.work_id) return 'neutral';
  const st = (slot.stage ?? slot.status ?? '').toLowerCase();
  if (st === 'paused' || st === 'throttled') return 'warning';
  if (st === 'quarantined' || st === 'blocked' || st === 'failed') return 'error';
  return 'primary';
}

export function AgentActivity({ agents, activity, me, nowMs, onOpenCase }: AgentActivityProps) {
  const maxSlots = agents?.ceiling ?? Math.max(20, agents?.slots?.length ?? 20);
  const slotMap = new Map<number, WorkerSlot>();
  for (const s of agents?.slots ?? []) {
    slotMap.set(s.slot_id, s);
  }
  const normalizedSlots: WorkerSlot[] = Array.from({ length: maxSlots }, (_, i) => {
    const id = i + 1;
    return (
      slotMap.get(id) ?? {
        slot_id: id,
        work_id: null,
        agent_id: null,
        role: null,
        ticket_id: null,
        stage: null,
        acquired_at: null,
        expires_at: null,
      }
    );
  });

  const activeCount = agents?.active ?? normalizedSlots.filter((s) => Boolean(s.work_id)).length;
  const idleCount = agents?.idle ?? Math.max(0, maxSlots - activeCount);
  const recentWork = agents?.recent_work ?? [];
  const dashUrl = me?.dashboard_url ?? '';
  const dbId = me?.database_id ?? 'support-portal';

  const metrics: Array<{ label: string; value: number; tone: string }> = [
    { label: 'Active', value: activeCount, tone: 'primary' },
    { label: 'Queued', value: agents?.queued ?? 0, tone: 'secondary' },
    { label: 'Thinking', value: agents?.thinking ?? 0, tone: 'primary' },
    { label: 'Committing', value: agents?.committing ?? 0, tone: 'secondary' },
    { label: 'Paused', value: agents?.paused ?? 0, tone: 'warning' },
    { label: 'Throttled', value: agents?.throttled ?? 0, tone: 'warning' },
    { label: 'Blocked', value: agents?.blocked ?? 0, tone: 'error' },
    { label: 'Idle', value: idleCount, tone: 'neutral' },
  ];

  return (
    <div className="sp-page-scroll" data-testid="agents-view">
      <div className="sp-page-inner">
        <header className="sp-page-head">
          <div>
            <h1 className="sp-page-title">Agents &amp; live activity</h1>
            <p className="sp-page-subtitle">
              <strong className="tabular">{activeCount} of {maxSlots}</strong> shared worker slots currently active.{' '}
              {maxSlots} is the shared concurrency ceiling across all cases and runs — not {maxSlots} permanent bots.
            </p>
          </div>
          <div className="sp-metric-strip">
            {metrics.map((m) => (
              <div key={m.label} className={`sp-metric-pill sp-metric-pill--${m.tone}`}>
                <span className="sp-metric-val tabular">{m.value}</span>
                <span className="sp-metric-lbl">{m.label}</span>
              </div>
            ))}
          </div>
        </header>

        {/* Tonal 20-slot grid (NO glass on repeated tiles) */}
        <section className="sp-card">
          <div className="sp-card-head">
            <h2 className="sp-card-title">Shared worker slots</h2>
            <span className="sp-micro sp-muted tabular">Ceiling: {maxSlots} concurrent turns</span>
          </div>
          <div className="sp-slot-grid" data-testid="worker-slot-grid">
            {normalizedSlots.map((slot) => {
              const busy = Boolean(slot.work_id);
              const tone = slotTone(slot);
              return (
                <div
                  key={slot.slot_id}
                  className={`sp-slot-tile ${busy ? 'is-busy' : 'is-idle'}`}
                  data-testid={`worker-slot-${slot.slot_id}`}
                >
                  <div className="sp-slot-top">
                    <span className="mono sp-micro sp-muted">Slot {String(slot.slot_id).padStart(2, '0')}</span>
                    <span className={`badge badge--${tone} badge--dot`}>
                      {busy ? (slot.stage ?? slot.status ?? 'working').toLowerCase() : 'idle'}
                    </span>
                  </div>
                  {busy ? (
                    <>
                      <div className="sp-slot-role">{formatRoleLabel(slot.role)}</div>
                      <div className="mono sp-micro sp-muted sp-truncate">{slot.agent_id ?? 'worker'}</div>
                      <div className="sp-slot-foot">
                        {slot.ticket_id ? (
                          <button
                            type="button"
                            className="sp-link-btn mono sp-micro"
                            onClick={() => onOpenCase(slot.ticket_id!)}
                          >
                            {slot.ticket_id}
                          </button>
                        ) : (
                          <span className="sp-micro sp-muted">—</span>
                        )}
                        <span className="mono sp-micro tabular sp-muted">
                          {formatElapsed(slot.acquired_at, nowMs)}
                        </span>
                      </div>
                    </>
                  ) : (
                    <div className="sp-slot-idle-text sp-micro sp-muted">Available for lease</div>
                  )}
                </div>
              );
            })}
          </div>
        </section>

        {/* Two-column lower section */}
        <div className="sp-two-col">
          <section className="sp-card">
            <h2 className="sp-card-title">Recent work items</h2>
            {recentWork.length === 0 ? (
              <p className="sp-muted sp-small">No recent completed or blocked work items.</p>
            ) : (
              <ul className="sp-feed-list">
                {recentWork.slice(0, 20).map((wi) => {
                  const stepUrl = dashboardStepUrl(dashUrl, dbId, wi.step_id);
                  const tone =
                    wi.status === 'COMPLETED'
                      ? 'success'
                      : wi.status === 'QUARANTINED' || wi.status === 'FAILED'
                        ? 'error'
                        : wi.status === 'PAUSED' || wi.status === 'THROTTLED'
                          ? 'warning'
                          : 'neutral';
                  return (
                    <li key={wi.work_id} className="sp-feed-row">
                      <div className="sp-feed-main">
                        <span style={{ fontWeight: 500 }}>{formatRoleLabel(wi.role)}</span>
                        <span className="mono sp-micro sp-muted">{wi.agent_id}</span>
                        <span className={`badge badge--${tone}`}>{wi.status.toLowerCase()}</span>
                      </div>
                      <div className="sp-feed-sub">
                        <button type="button" className="sp-link-btn mono sp-micro" onClick={() => onOpenCase(wi.ticket_id)}>
                          {wi.ticket_id}
                        </button>
                        {stepUrl && (
                          <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                            Open in Retcon
                            <Icon name="open_in_new" size="sm" />
                          </a>
                        )}
                        <span className="sp-micro sp-muted tabular" title={formatUtc(wi.finished_at ?? wi.updated_at)}>
                          {formatShortTime(wi.finished_at ?? wi.updated_at)}
                        </span>
                      </div>
                    </li>
                  );
                })}
              </ul>
            )}
          </section>

          <section className="sp-card">
            <h2 className="sp-card-title">Live activity feed</h2>
            {activity.length === 0 ? (
              <p className="sp-muted sp-small">No activity events recorded yet.</p>
            ) : (
              <ul className="sp-feed-list" data-testid="activity-feed">
                {activity.slice(0, 30).map((ev) => {
                  const incUrl = dashboardIncidentUrl(dashUrl, dbId, ev.incident_id);
                  const stepUrl = dashboardStepUrl(dashUrl, dbId, ev.step_id);
                  return (
                    <li key={ev.event_id} className="sp-feed-row">
                      <div className="sp-feed-main">
                        <span>{ev.summary}</span>
                      </div>
                      <div className="sp-feed-sub">
                        <span className="badge badge--neutral">{ev.kind.toLowerCase().replace(/_/g, ' ')}</span>
                        {ev.ticket_id && (
                          <button type="button" className="sp-link-btn mono sp-micro" onClick={() => onOpenCase(ev.ticket_id!)}>
                            {ev.ticket_id}
                          </button>
                        )}
                        {(incUrl ?? stepUrl) && (
                          <a className="sp-inline-link sp-micro" href={(incUrl ?? stepUrl)!} target="_blank" rel="noreferrer">
                            {incUrl ? 'Incident' : 'Step'}
                            <Icon name="open_in_new" size="sm" />
                          </a>
                        )}
                        <span className="sp-micro sp-muted tabular" title={formatUtc(ev.seq_ts)}>
                          {formatShortTime(ev.seq_ts)}
                        </span>
                      </div>
                    </li>
                  );
                })}
              </ul>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}
