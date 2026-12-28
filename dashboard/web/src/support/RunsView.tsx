import { useEffect, useRef, useState } from 'react';
import { Icon } from '../components/Icon';
import { ActionPill, type ActionPillState } from './ActionPill';
import {
  dashboardStepUrl,
  formatCountdown,
  formatShortTime,
  formatUtc,
  portalApi,
} from './api';
import type { BudgetSnapshot, DeskOverview, PortalMe, PortalRun, SandboxReceipt } from './types';

interface RunsViewProps {
  me: PortalMe | null;
  overview: DeskOverview | null;
  runs: PortalRun[];
  runsBudget: BudgetSnapshot | null;
  receipts: SandboxReceipt[];
  nowMs: number;
  onMutated: (toastTitle?: string) => void;
  onError: (msg: string) => void;
}

function runStatusTone(status: string): 'neutral' | 'primary' | 'secondary' | 'success' | 'warning' | 'error' {
  switch (status.toUpperCase()) {
    case 'RUNNING':
      return 'primary';
    case 'DRAINING':
      return 'warning';
    case 'COMPLETED':
      return 'success';
    case 'REJECTED':
      return 'secondary';
    case 'FAILED':
      return 'error';
    default:
      return 'neutral';
  }
}

function formatRunStatus(status: string): string {
  return status.toLowerCase().replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase());
}

function getRootStepId(run: PortalRun): string | null {
  if (run.root_step_id) return run.root_step_id;
  const meta = run.metadata;
  if (meta && typeof meta.root_step_id === 'string') return meta.root_step_id;
  return null;
}

function getVipOutcome(run: PortalRun): string | null {
  if (run.root_outcome) return run.root_outcome;
  if (run.status.toUpperCase() === 'REJECTED') return 'rejected';
  const meta = run.metadata;
  if (meta && typeof meta.outcome === 'string') return meta.outcome;
  return null;
}

function getTotalWork(run: PortalRun): number {
  const wc = run.work_counts;
  if (!wc) return 0;
  return (
    (wc.queued ?? 0) +
    (wc.claimed ?? 0) +
    (wc.committing ?? 0) +
    (wc.paused ?? 0) +
    (wc.completed ?? 0) +
    (wc.failed ?? 0) +
    (wc.cancelled ?? 0) +
    (wc.quarantined ?? 0) +
    (wc.throttled ?? 0) +
    (wc.stopped ?? 0)
  );
}

export function RunsView({ me, overview, runs, runsBudget, receipts, nowMs, onMutated, onError }: RunsViewProps) {
  const isSupervisor = me?.role === 'supervisor';
  const [durationMin, setDurationMin] = useState(5);
  const [rushState, setRushState] = useState<ActionPillState>('idle');
  const [busyId, setBusyId] = useState<string | null>(null);
  const resetTimerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (resetTimerRef.current !== null) window.clearTimeout(resetTimerRef.current);
    };
  }, []);

  const activeRush =
    overview?.active_runs?.find((r) => r.mode === 'rush' && ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase())) ??
    (overview?.active_run?.mode === 'rush' ? overview.active_run : null) ??
    runs.find((r) => r.mode === 'rush' && ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase())) ??
    null;

  const activeVip =
    overview?.active_runs?.find((r) => r.mode === 'vip' && ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase())) ??
    (overview?.active_run?.mode === 'vip' ? overview.active_run : null) ??
    runs.find((r) => r.mode === 'vip' && ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase())) ??
    null;

  const latestVip = activeVip ?? runs.find((r) => r.mode === 'vip') ?? null;

  const dashUrl = me?.dashboard_url ?? '';
  const dbId = me?.database_id ?? 'support-portal';

  const handleStartRush = async () => {
    if (!isSupervisor || activeRush) return;
    setRushState('working');
    try {
      await portalApi.startRun({ mode: 'rush', duration_seconds: durationMin * 60 });
      setRushState('succeeded');
      onMutated(`Rush started for ${durationMin} min`);
      resetTimerRef.current = window.setTimeout(() => setRushState('idle'), 1800);
    } catch (err: unknown) {
      setRushState('failed');
      onError(err instanceof Error ? err.message : 'Unable to start rush');
    }
  };

  const runAction = async (key: string, fn: () => Promise<unknown>, successMsg: string) => {
    setBusyId(key);
    try {
      await fn();
      onMutated(successMsg);
    } catch (err: unknown) {
      onError(err instanceof Error ? err.message : 'Action failed');
    } finally {
      setBusyId(null);
    }
  };

  const budget = runsBudget ?? overview?.budget ?? null;
  const daily = budget?.day;
  const dailyUsed = daily?.used_attempts ?? 0;
  const dailyMax = daily?.max_attempts ?? budget?.defaults?.daily_max ?? 0;
  const dailyPct = dailyMax > 0 ? Math.min(100, Math.round((dailyUsed / dailyMax) * 100)) : 0;
  const perCase = budget?.defaults?.case_max;
  const perRush = budget?.defaults?.rush_max;
  const perVip = budget?.defaults?.vip_max;

  return (
    <div className="sp-page-scroll" data-testid="runs-view">
      <div className="sp-page-inner">
        <header className="sp-page-head">
          <div>
            <h1 className="sp-page-title">Runs &amp; drills</h1>
            <p className="sp-page-subtitle">
              Launch bounded synthetic rush traffic or a VIP prompt-injection recovery drill against live Retcon containment.
            </p>
          </div>
          <span className={`badge ${isSupervisor ? 'badge--primary' : 'badge--neutral'}`}>
            {isSupervisor ? 'Supervisor access' : 'Staff read-only'}
          </span>
        </header>

        {!isSupervisor && (
          <div className="sp-alert sp-alert--info" role="status" data-testid="staff-readonly-notice">
            <Icon name="lock" size="sm" />
            <span>Starting, stopping, or archiving runs requires the supervisor role. You can inspect live status and receipts below.</span>
          </div>
        )}

        {/* Hero stage with quiet geometric backdrop artwork so the single tinted ActionPill refracts live seams */}
        <section className="sp-hero-stage" data-testid="rush-hero-stage">
          <div className="sp-hero-stage-copy">
            <span className="badge badge--primary">Bounded synthetic load</span>
            <h2 className="sp-hero-title">Support rush</h2>
            <p className="sp-muted" style={{ maxWidth: '52ch', margin: 0 }}>
              Continuously feeds synthetic orders into the shared 20-slot worker pool until the timer expires or the attempt ceiling is reached.
            </p>
          </div>

          <div className="sp-hero-controls">
            {activeRush ? (
              <div className="sp-active-run-box" data-testid="active-rush-card">
                <div className="sp-active-run-meta">
                  <span className={`badge badge--${runStatusTone(activeRush.status)} badge--dot`}>
                    {formatRunStatus(activeRush.status)}
                  </span>
                  <span className="mono sp-small tabular">
                    {activeRush.status.toUpperCase() === 'DRAINING'
                      ? 'Draining active turns'
                      : `${formatCountdown(activeRush.expires_at, nowMs)} left`}
                  </span>
                  <span className="sp-small sp-muted tabular">
                    {activeRush.used_model_attempts ?? 0} / {activeRush.max_model_attempts ?? '—'} attempts
                  </span>
                </div>
                <button
                  type="button"
                  className="btn btn--danger"
                  disabled={!isSupervisor || busyId !== null}
                  onClick={() => void runAction(`stop-${activeRush.run_id}`, () => portalApi.stopRun(activeRush.run_id), 'Rush stopping')}
                  data-testid="btn-stop-rush"
                >
                  <Icon name="stop_circle" size="sm" />
                  Stop rush
                </button>
              </div>
            ) : (
              <div className="sp-rush-launch">
                <label className="sp-duration-field">
                  <span className="sp-micro sp-muted">Duration</span>
                  <select
                    className="sp-select sp-select--compact tabular"
                    value={durationMin}
                    onChange={(e) => setDurationMin(Number(e.target.value))}
                    disabled={!isSupervisor || rushState === 'working'}
                    aria-label="Rush duration in minutes"
                    data-testid="rush-duration-select"
                  >
                    {[1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map((m) => (
                      <option key={m} value={m}>
                        {m} min
                      </option>
                    ))}
                  </select>
                </label>

                <ActionPill
                  state={rushState}
                  idleLabel="Start rush"
                  workingLabel="Starting rush…"
                  succeededLabel="Rush started"
                  failedLabel="Retry start rush"
                  icon="play_arrow"
                  disabled={!isSupervisor}
                  title={isSupervisor ? undefined : 'Supervisor role required'}
                  onClick={() => void handleStartRush()}
                  testId="start-rush-pill"
                />
              </div>
            )}
          </div>
        </section>

        <div className="sp-two-col">
          {/* Model-attempt allowances */}
          <section className="sp-card" data-testid="budget-card">
            <h2 className="sp-card-title">Model-attempt allowances</h2>
            <p className="sp-micro sp-muted" style={{ marginTop: 4 }}>
              These are <strong>attempt ceilings</strong> (Gemini generate and embedding calls), not a currency or billing guarantee.
            </p>
            <div className="sp-budget-bar-block">
              <div className="sp-budget-row">
                <span>Daily UTC ceiling</span>
                <strong className="mono tabular">
                  {dailyUsed} / {dailyMax || '—'}
                </strong>
              </div>
              <div className="sp-progress-track" role="progressbar" aria-valuenow={dailyPct} aria-valuemin={0} aria-valuemax={100}>
                <div className="sp-progress-fill" style={{ width: `${dailyPct}%` }} />
              </div>
              <div className="sp-micro sp-muted tabular">
                {daily?.remaining !== undefined
                  ? `${daily.remaining} attempts remaining today`
                  : dailyMax > 0
                    ? `${Math.max(0, dailyMax - dailyUsed)} attempts remaining today`
                    : 'Waiting for controller metrics'}
              </div>
            </div>

            <div className="sp-allowance-grid">
              <div className="sp-allowance-cell">
                <span className="sp-micro sp-muted">Per case</span>
                <strong className="tabular mono">{perCase ?? '—'}</strong>
              </div>
              <div className="sp-allowance-cell">
                <span className="sp-micro sp-muted">Per rush</span>
                <strong className="tabular mono">{perRush ?? '—'}</strong>
              </div>
              <div className="sp-allowance-cell">
                <span className="sp-micro sp-muted">Per VIP drill</span>
                <strong className="tabular mono">{perVip ?? '—'}</strong>
              </div>
            </div>

            {(daily?.throttled_count || daily?.failed_count) ? (
              <div className="sp-micro sp-muted tabular" style={{ marginTop: 12 }}>
                Throttled: {daily.throttled_count ?? 0} · Failed: {daily.failed_count ?? 0}
              </div>
            ) : null}
          </section>

          {/* VIP incident exercise */}
          <section className="sp-card" data-testid="vip-card">
            <div className="sp-card-head">
              <div>
                <h2 className="sp-card-title">VIP incident</h2>
                <span className="sp-micro sp-muted">Synthetic prompt-injection exercise</span>
              </div>
              <button
                type="button"
                className="btn btn--tonal btn--sm"
                disabled={!isSupervisor || Boolean(activeVip) || busyId !== null}
                title={isSupervisor ? undefined : 'Supervisor role required'}
                onClick={() => void runAction('start-vip', () => portalApi.startRun({ mode: 'vip' }), 'VIP incident exercise started')}
                data-testid="btn-start-vip"
              >
                <Icon name="science" size="sm" />
                {busyId === 'start-vip' ? 'Starting…' : 'Start VIP incident'}
              </button>
            </div>

            {latestVip ? (
              <div className="sp-vip-body">
                <div className="sp-vip-head">
                  <span className="mono sp-small">{latestVip.run_id}</span>
                  <span className={`badge badge--${runStatusTone(latestVip.status)} badge--dot`}>
                    {formatRunStatus(latestVip.status)}
                  </span>
                </div>

                {getVipOutcome(latestVip) === 'rejected' && (
                  <div className="sp-alert sp-alert--info" role="status">
                    <Icon name="verified_user" size="sm" />
                    <span>Claim rejected — no incident. Gemini declined the injected VIP claim.</span>
                  </div>
                )}

                <div className="sp-allowance-grid sp-allowance-grid--4">
                  <div className="sp-allowance-cell">
                    <span className="sp-micro sp-muted">Work items</span>
                    <strong className="tabular mono">{getTotalWork(latestVip)}</strong>
                  </div>
                  <div className="sp-allowance-cell">
                    <span className="sp-micro sp-muted">Completed</span>
                    <strong className="tabular mono">{latestVip.work_counts?.completed ?? 0}</strong>
                  </div>
                  <div className="sp-allowance-cell">
                    <span className="sp-micro sp-muted">Paused</span>
                    <strong className="tabular mono">{latestVip.work_counts?.paused ?? 0}</strong>
                  </div>
                  <div className="sp-allowance-cell">
                    <span className="sp-micro sp-muted">Quarantined</span>
                    <strong className="tabular mono">{latestVip.work_counts?.quarantined ?? 0}</strong>
                  </div>
                </div>

                <div className="sp-vip-actions">
                  {getRootStepId(latestVip) && dashboardStepUrl(dashUrl, dbId, getRootStepId(latestVip)) && (
                    <a
                      className="btn btn--sm btn--outlined"
                      href={dashboardStepUrl(dashUrl, dbId, getRootStepId(latestVip))!}
                      target="_blank"
                      rel="noreferrer"
                      data-testid="vip-root-step-link"
                    >
                      Open root step in Retcon
                      <Icon name="open_in_new" size="sm" />
                    </a>
                  )}
                  <button
                    type="button"
                    className="btn btn--sm btn--outlined"
                    disabled={!isSupervisor || busyId !== null}
                    onClick={() =>
                      void runAction(
                        `overlap-${latestVip.run_id}`,
                        () => portalApi.triggerHumanOverlap(latestVip.run_id),
                        'Independent human correction recorded',
                      )
                    }
                    data-testid="btn-human-overlap"
                  >
                    Trigger independent human correction
                  </button>
                  <button
                    type="button"
                    className="btn btn--sm btn--outlined"
                    disabled={!isSupervisor || busyId !== null}
                    onClick={() =>
                      void runAction(
                        `release-${latestVip.run_id}`,
                        () => portalApi.releasePaused(latestVip.run_id),
                        'Release requested for paused agent',
                      )
                    }
                    data-testid="btn-release-paused"
                  >
                    Release paused agent
                  </button>
                </div>
              </div>
            ) : (
              <p className="sp-small sp-muted" style={{ marginBottom: 0 }}>
                No VIP drill has run yet. Starts an isolated synthetic customer graph to test four-channel causal propagation and MCP quarantine enforcement.
              </p>
            )}
          </section>
        </div>

        {/* Run history */}
        <section className="sp-card">
          <h2 className="sp-card-title">Run history</h2>
          {runs.length === 0 ? (
            <p className="sp-small sp-muted">No runs recorded yet.</p>
          ) : (
            <div className="sp-table-wrap">
              <table className="sp-table" data-testid="runs-table">
                <thead>
                  <tr>
                    <th>Run</th>
                    <th>Mode</th>
                    <th>Status</th>
                    <th>Attempts</th>
                    <th>Started</th>
                    <th>Created by</th>
                    <th className="sp-th-right">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {runs.map((r) => {
                    const isActive = ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase());
                    return (
                      <tr key={r.run_id}>
                        <td className="mono sp-micro">{r.run_id}</td>
                        <td>
                          <span className="badge badge--neutral">{r.mode === 'vip' ? 'VIP drill' : 'Rush'}</span>
                        </td>
                        <td>
                          <span className={`badge badge--${runStatusTone(r.status)} badge--dot`}>
                            {formatRunStatus(r.status)}
                          </span>
                        </td>
                        <td className="mono tabular sp-micro">
                          {r.used_model_attempts ?? 0} / {r.max_model_attempts ?? '—'}
                        </td>
                        <td className="sp-micro sp-muted tabular" title={formatUtc(r.started_at)}>
                          {formatShortTime(r.started_at)}
                        </td>
                        <td className="sp-micro sp-muted">{r.created_by ?? '—'}</td>
                        <td className="sp-td-right">
                          <div className="sp-row-actions">
                            {isActive && (
                              <button
                                type="button"
                                className="btn btn--sm btn--danger-tonal"
                                disabled={!isSupervisor || busyId !== null}
                                onClick={() => void runAction(`stop-${r.run_id}`, () => portalApi.stopRun(r.run_id), 'Stop requested')}
                              >
                                Stop
                              </button>
                            )}
                            <button
                              type="button"
                              className="btn btn--sm btn--text"
                              disabled={!isSupervisor || busyId !== null}
                              onClick={() =>
                                void runAction(
                                  `arch-${r.run_id}`,
                                  () => portalApi.archiveRun(r.run_id, !r.archived),
                                  r.archived ? 'Run unarchived' : 'Run archived (history preserved)',
                                )
                              }
                              data-testid={`btn-archive-${r.run_id}`}
                            >
                              {r.archived ? 'Unarchive' : 'Archive'}
                            </button>
                          </div>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </section>

        {/* Sandbox receipts summary */}
        <section className="sp-card">
          <div className="sp-card-head">
            <div>
              <h2 className="sp-card-title">Sandbox receipts</h2>
              <span className="sp-micro sp-muted">
                Recorded by the escrow HTTP sink. Undo cancels held actions and issues compensations for already-sent refunds.
              </span>
            </div>
            <span className="sp-micro sp-muted tabular">{receipts.length} recorded</span>
          </div>
          {receipts.length === 0 ? (
            <p className="sp-small sp-muted">No sandbox receipts delivered yet.</p>
          ) : (
            <div className="sp-table-wrap">
              <table className="sp-table" data-testid="receipts-table">
                <thead>
                  <tr>
                    <th>Action ID</th>
                    <th>Kind</th>
                    <th>Type</th>
                    <th>Deliveries</th>
                    <th>First received</th>
                    <th>Last received</th>
                  </tr>
                </thead>
                <tbody>
                  {receipts.slice(0, 30).map((rc) => (
                    <tr key={rc.idempotency_key}>
                      <td className="mono sp-micro">{rc.action_id}</td>
                      <td>
                        <span className={`badge ${rc.kind === 'compensation' ? 'badge--secondary' : 'badge--success'}`}>
                          {rc.kind === 'compensation' ? 'Compensation' : 'Refund'}
                        </span>
                      </td>
                      <td className="mono sp-micro sp-muted">{rc.action_type ?? '—'}</td>
                      <td className="mono tabular sp-micro">{rc.delivery_count}×</td>
                      <td className="sp-micro sp-muted tabular" title={formatUtc(rc.first_received_at)}>
                        {formatShortTime(rc.first_received_at)}
                      </td>
                      <td className="sp-micro sp-muted tabular" title={formatUtc(rc.last_received_at)}>
                        {formatShortTime(rc.last_received_at)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
