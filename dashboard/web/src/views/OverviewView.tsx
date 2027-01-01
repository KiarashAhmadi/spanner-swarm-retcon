import { useState } from 'react';
import { Link } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { Incident, OverviewResponse } from '../api/types';
import { useApp } from '../context/AppContext';
import { GlassSurface } from '../glass/GlassSurface';
import { useAsync } from '../hooks/useAsync';
import { formatNumber, formatRelative, formatTimestamp } from '../utils/format';
import { kindLabel, nextAction, plural, stepName, turnLabel } from '../utils/labels';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import { ErrorBanner, PhaseBadge, StepStatusBadge } from '../components/Primitives';
import { useToast } from '../components/Toast';

/** Open phases, those waiting on a person first. */
const OPEN_PHASES = ['REVIEW', 'CONTAINED', 'FLAGGED', 'CONTAINING', 'RESOLVING'] as const;
const SHOWN_PER_PHASE = 5;

interface OverviewData {
  overview: OverviewResponse;
  open: Incident[];
}

function headline(o: OverviewResponse): { title: string; text: string } {
  const n = (phase: string) => o.incidents_by_phase[phase] ?? 0;
  const waiting = n('REVIEW') + n('CONTAINED');
  const running = n('FLAGGED') + n('CONTAINING') + n('RESOLVING');
  if (waiting > 0) {
    return {
      title: waiting === 1 ? '1 incident needs your attention' : `${formatNumber(waiting)} incidents need your attention`,
      text: 'The affected rows stay quarantined, and agents can’t build on them, until you finish.',
    };
  }
  if (running > 0) {
    return {
      title: 'Recovery in progress',
      text: 'Retcon is working through the affected steps and rows. Nothing needs you right now.',
    };
  }
  return {
    title: 'No open incidents',
    text: 'If an agent gets something wrong, flag the step. You’ll see everything it affected before anything changes.',
  };
}

export function OverviewView() {
  const { activeDb, pollMs, refreshSeq, triggerRefresh, openFlagModal } = useApp();
  const { push } = useToast();
  const { data, loading, error, reload } = useAsync(
    async (sig): Promise<OverviewData> => {
      const overview = await api.getOverview(sig);
      const lists = await Promise.all(
        OPEN_PHASES.filter((p) => (overview.incidents_by_phase[p] ?? 0) > 0).map((phase) =>
          api.listIncidents({ phase, limit: SHOWN_PER_PHASE }, sig),
        ),
      );
      return { overview, open: lists.flatMap((l) => l.incidents) };
    },
    [activeDb],
    { pollMs, refreshKey: refreshSeq },
  );
  // Recovery work would crowd out the steps an operator might want to flag.
  const activity = useAsync(
    async (sig) => (await api.listSteps({ limit: 50 }, sig)).steps.filter((s) => s.kind !== 'RETCON').slice(0, 5),
    [activeDb],
    { pollMs, refreshKey: refreshSeq },
  );

  const [resumeOpen, setResumeOpen] = useState(false);
  const [resuming, setResuming] = useState(false);

  const overview = data?.overview;
  const counts = overview?.incidents_by_phase ?? {};
  const openCount = OPEN_PHASES.reduce((sum, p) => sum + (counts[p] ?? 0), 0);
  const unfinished = (counts.FLAGGED ?? 0) + (counts.CONTAINING ?? 0) + (counts.RESOLVING ?? 0);
  const head = overview ? headline(overview) : null;

  const handleResume = async () => {
    setResuming(true);
    try {
      const res = await api.resumeAll();
      const errCount = res.errors ? Object.keys(res.errors).length : 0;
      push({
        kind: errCount > 0 ? 'error' : 'success',
        title: errCount > 0 ? 'Some incidents could not continue' : 'Recovery continued',
        description: `${plural(res.contained?.length ?? 0, 'incident')} contained, ${formatNumber(res.resolved?.length ?? 0)} resolved${errCount ? `, ${formatNumber(errCount)} failed` : ''}.`,
      });
      setResumeOpen(false);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Could not continue recovery',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setResuming(false);
    }
  };

  const kpis: Array<{
    to?: string;
    label: string;
    icon: string;
    value?: number;
    sub: string;
    color?: string;
    testId: string;
  }> = [
    {
      to: '/incidents',
      label: 'Open incidents',
      icon: 'shield',
      value: openCount,
      sub: overview ? `${formatNumber(counts.RESOLVED ?? 0)} resolved so far` : '',
      testId: 'kpi-active-incidents',
    },
    {
      to: '/incidents?phase=REVIEW',
      label: 'Rows to review',
      icon: 'rate_review',
      value: overview?.open_reviews,
      sub: 'Waiting for your decision',
      color: 'var(--md-warning)',
      testId: 'kpi-open-reviews',
    },
    {
      to: '/alerts',
      label: 'Alerts',
      icon: 'notifications_active',
      value: overview?.open_alerts ?? 0,
      sub: 'Raised by guard rules',
      color: 'var(--md-error)',
      testId: 'kpi-open-alerts',
    },
    {
      // Not a link: these are the open incidents' rows, spread over many tables.
      label: 'Quarantined rows',
      icon: 'lock',
      value: overview?.active_quarantined_rows,
      sub: 'Agents can’t build on these',
      color: 'var(--md-error)',
      testId: 'kpi-quarantined-rows',
    },
  ];

  return (
    <div data-testid="overview-view">
      {/* Single vivid hero stage showcasing live optical glass (Tinted + Clear) */}
      <section className="hero-stage" aria-label="Status">
        <div className="hero-stage-copy">
          <h1 className="hero-stage-title" data-testid="overview-headline">
            {head?.title ?? (error ? 'Status unavailable' : 'Checking status…')}
          </h1>
          {head && <p className="hero-stage-desc">{head.text}</p>}
        </div>

        <div className="hero-stage-actions">
          {unfinished > 0 && (
            <GlassSurface
              material="clear"
              radius="pill"
              interactive
              data-testid="hero-resume-glass"
              style={{ height: 48 }}
            >
              <button
                type="button"
                className="btn--glass-inner"
                onClick={() => setResumeOpen(true)}
                data-testid="overview-resume-btn"
              >
                <Icon name="play_arrow" size="sm" />
                Continue stalled recovery
              </button>
            </GlassSurface>
          )}
          <GlassSurface
            material="tinted"
            tone="primary"
            radius="pill"
            interactive
            data-testid="hero-flag-glass"
            style={{ height: 48 }}
          >
            <button
              type="button"
              className="btn--glass-inner"
              onClick={() => openFlagModal()}
              data-testid="overview-flag-btn"
            >
              <Icon name="flag" size="sm" filled />
              Flag a bad step
            </button>
          </GlassSurface>
        </div>
      </section>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {data && data.open.length > 0 && (
        <section className="section" style={{ marginTop: 0, marginBottom: 24 }} data-testid="overview-open-incidents">
          <h2 className="section-title">Open incidents</h2>
          <div className="stack-col" style={{ gap: 10 }}>
            {data.open.map((inc) => {
              const waiting = inc.phase === 'REVIEW' || inc.phase === 'CONTAINED';
              const to = `/incidents/${encodeURIComponent(inc.incident_id)}`;
              return (
                <div key={inc.incident_id} className="incident-card">
                  <div style={{ minWidth: 0, flex: 1 }}>
                    <div className="stack-row" style={{ gap: 10 }}>
                      <Link to={to} className="incident-card-title">{inc.reason || 'No reason given'}</Link>
                      <PhaseBadge phase={inc.phase} />
                    </div>
                    <div className="muted" style={{ fontSize: 13, marginTop: 4 }} title={formatTimestamp(inc.created_at)}>
                      Flagged {formatRelative(inc.created_at)} by {inc.flagged_by}
                    </div>
                  </div>
                  <Link
                    to={to}
                    className={`btn ${waiting ? 'btn--filled' : 'btn--outlined'}`}
                    data-testid={`incident-next-${inc.incident_id}`}
                  >
                    {nextAction(inc)}
                    <Icon name="arrow_forward" size="sm" />
                  </Link>
                </div>
              );
            })}
          </div>
          {openCount > data.open.length && (
            <Link to="/incidents" className="btn btn--sm btn--text" style={{ marginTop: 8 }}>
              View all {formatNumber(openCount)} open incidents
            </Link>
          )}
        </section>
      )}

      {/* KPI Cards (tonal — never glass on data cards!) */}
      <div className="card-grid card-grid--kpis">
        {kpis.map((k) => {
          const body = (
            <>
              <div className="kpi-label">
                <span>{k.label}</span>
                <Icon name={k.icon} size="sm" />
              </div>
              <div
                className="kpi-value"
                data-testid={k.testId}
                style={{ color: k.color && (k.value ?? 0) > 0 ? k.color : undefined }}
              >
                {overview ? formatNumber(k.value) : '—'}
              </div>
              <div className="kpi-sub">{loading && !overview ? 'Loading…' : k.sub}</div>
            </>
          );
          return k.to ? (
            <Link key={k.testId} to={k.to} className="tonal-card kpi-card">{body}</Link>
          ) : (
            <div key={k.testId} className="tonal-card">{body}</div>
          );
        })}
      </div>

      <div className="overview-columns">
        <section className="tonal-card">
          <div className="tonal-card-header">
            <h2 className="tonal-card-title">Latest steps</h2>
            <Link to="/steps" className="btn btn--sm btn--text">View all</Link>
          </div>
          {activity.error ? (
            <ErrorBanner message={activity.error} onRetry={activity.reload} />
          ) : (
            <div className="picker-list" style={{ maxHeight: 'none' }}>
              {(activity.data ?? []).map((s) => (
                <Link key={s.step_id} to={`/steps/${encodeURIComponent(s.step_id)}`} className="picker-item">
                  <span style={{ minWidth: 0, flex: 1 }}>
                    <span className="picker-title">{stepName(s)}</span>
                    <span className="muted picker-sub">
                      {[kindLabel(s.kind), turnLabel(s), s.run_id].filter(Boolean).join(' · ')}
                    </span>
                  </span>
                  {s.status === 'QUARANTINED' && <StepStatusBadge status={s.status} />}
                  <span className="muted tabular" style={{ fontSize: 12.5 }} title={formatTimestamp(s.commit_ts)}>
                    {formatRelative(s.commit_ts)}
                  </span>
                </Link>
              ))}
              {activity.data?.length === 0 && (
                <p className="muted" style={{ margin: 0, padding: '8px 12px', fontSize: 13.5 }}>
                  No steps yet. They appear here as agents save work through Retcon.
                </p>
              )}
            </div>
          )}
        </section>

        <section className="tonal-card">
          <div className="tonal-card-header">
            <h2 className="tonal-card-title">How recovery works</h2>
          </div>
          <ol className="how-list">
            <li>
              <strong>Flag</strong>
              <span>Pick the step that went wrong and preview everything it affected.</span>
            </li>
            <li>
              <strong>Contain</strong>
              <span>Affected steps and rows are quarantined, so agents can’t build on them.</span>
            </li>
            <li>
              <strong>Repair</strong>
              <span>Retcon undoes the affected changes and asks you where later edits conflict.</span>
            </li>
            <li>
              <strong>Replay</strong>
              <span>If needed, put valid requests caught in the incident back in the queue.</span>
            </li>
          </ol>
        </section>
      </div>

      <ConfirmDialog
        open={resumeOpen}
        onClose={() => setResumeOpen(false)}
        onConfirm={() => void handleResume()}
        title="Continue stalled recovery?"
        confirmLabel="Continue"
        busy={resuming}
        testId="resume-confirm-dialog"
        description={`Picks up ${plural(unfinished, 'incident')} that started containing or repairing but hasn’t finished${activeDb ? ` in ${activeDb}` : ''}. Work already done isn’t repeated.`}
      />
    </div>
  );
}
