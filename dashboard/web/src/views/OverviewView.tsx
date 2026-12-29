import { useState } from 'react';
import { Link } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import { useApp } from '../context/AppContext';
import { GlassSurface } from '../glass/GlassSurface';
import { useAsync } from '../hooks/useAsync';
import { formatNumber, formatRelative } from '../utils/format';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import { Badge, ErrorBanner, phaseTone } from '../components/Primitives';
import { useToast } from '../components/Toast';

const PHASES = ['FLAGGED', 'CONTAINING', 'CONTAINED', 'RESOLVING', 'REVIEW', 'RESOLVED'] as const;

export function OverviewView() {
  const { activeDb, pollMs, refreshSeq, triggerRefresh, openFlagModal } = useApp();
  const { push } = useToast();
  const { data, loading, error, reload } = useAsync((sig) => api.getOverview(sig), [activeDb], {
    pollMs,
    refreshKey: refreshSeq,
  });

  const [resumeOpen, setResumeOpen] = useState(false);
  const [resuming, setResuming] = useState(false);

  const activeIncidents = data
    ? (data.incidents_by_phase.FLAGGED ?? 0) +
      (data.incidents_by_phase.CONTAINING ?? 0) +
      (data.incidents_by_phase.CONTAINED ?? 0) +
      (data.incidents_by_phase.RESOLVING ?? 0) +
      (data.incidents_by_phase.REVIEW ?? 0)
    : 0;

  const handleResume = async () => {
    setResuming(true);
    try {
      const res = await api.resumeAll();
      const errCount = res.errors ? Object.keys(res.errors).length : 0;
      const summary = `Resumed ${res.resumed?.length ?? 0}, contained ${res.contained?.length ?? 0}, resolved ${res.resolved?.length ?? 0}${errCount ? `, ${errCount} error(s)` : ''}.`;
      push({
        kind: errCount > 0 ? 'error' : 'success',
        title: errCount > 0 ? 'Resume finished with errors' : 'Incomplete incidents resumed',
        description: summary,
      });
      setResumeOpen(false);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Failed to resume incidents',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setResuming(false);
    }
  };

  return (
    <div data-testid="overview-view">
      {/* Single vivid hero stage showcasing live optical glass (Tinted + Clear) */}
      <section className="hero-stage" aria-label="Recovery command stage">
        <div className="hero-stage-copy">
          <div className="hero-stage-eyebrow">
            <Icon name="verified_user" size="sm" filled />
            <span>
              Live causal recovery
              {activeDb ? ` · ${activeDb}` : ''}
              {data ? ` · snapshot ${formatRelative(data.as_of)}` : ''}
            </span>
          </div>
          <h1 className="hero-stage-title">Spanner swarm recovery console</h1>
          <p className="hero-stage-desc">
            Inspect transactional agent lineage, preview blast radii without mutations, contain poisoned
            cones, resolve column-level conflicts, and replay clean downstream work.
          </p>
        </div>

        <div className="hero-stage-actions">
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
              Resume incomplete
            </button>
          </GlassSurface>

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
              <Icon name="shield" size="sm" filled />
              Flag & contain step
            </button>
          </GlassSurface>
        </div>
      </section>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {/* KPI Cards (tonal — never glass on data cards!) */}
      <div className="card-grid card-grid--kpis" style={{ marginTop: 16 }}>
        <Link to="/incidents" className="tonal-card" style={{ textDecoration: 'none', color: 'inherit' }}>
          <div className="kpi-label">
            <span>Active incidents</span>
            <Icon name="shield" size="sm" />
          </div>
          <div className="kpi-value" data-testid="kpi-active-incidents">
            {loading && !data ? '—' : formatNumber(activeIncidents)}
          </div>
          <div className="kpi-sub">
            {data ? `${formatNumber(data.incidents_by_phase.RESOLVED ?? 0)} resolved` : 'Loading…'}
          </div>
        </Link>

        <Link to="/incidents?phase=REVIEW" className="tonal-card" style={{ textDecoration: 'none', color: 'inherit' }}>
          <div className="kpi-label">
            <span>Open reviews</span>
            <Icon name="rate_review" size="sm" />
          </div>
          <div
            className="kpi-value"
            data-testid="kpi-open-reviews"
            style={{ color: data && data.open_reviews > 0 ? 'var(--md-warning)' : undefined }}
          >
            {loading && !data ? '—' : formatNumber(data?.open_reviews)}
          </div>
          <div className="kpi-sub">Rows awaiting human decision</div>
        </Link>

        <Link to="/tables?quarantined=true" className="tonal-card" style={{ textDecoration: 'none', color: 'inherit' }}>
          <div className="kpi-label">
            <span>Quarantined rows</span>
            <Icon name="lock" size="sm" />
          </div>
          <div
            className="kpi-value"
            data-testid="kpi-quarantined-rows"
            style={{ color: data && data.active_quarantined_rows > 0 ? 'var(--md-error)' : undefined }}
          >
            {loading && !data ? '—' : formatNumber(data?.active_quarantined_rows)}
          </div>
          <div className="kpi-sub">Active poison intervals</div>
        </Link>

        <Link to="/steps?status=QUARANTINED" className="tonal-card" style={{ textDecoration: 'none', color: 'inherit' }}>
          <div className="kpi-label">
            <span>Quarantined steps</span>
            <Icon name="history" size="sm" />
          </div>
          <div className="kpi-value" data-testid="kpi-quarantined-steps">
            {loading && !data ? '—' : formatNumber(data?.quarantined_steps)}
          </div>
          <div className="kpi-sub">
            {data ? `of ${formatNumber(data.total_steps)} total steps` : 'Loading…'}
          </div>
        </Link>

        <Link to="/alerts" className="tonal-card" style={{ textDecoration: 'none', color: 'inherit' }}>
          <div className="kpi-label">
            <span>Open alerts</span>
            <Icon name="notifications_active" size="sm" />
          </div>
          <div
            className="kpi-value"
            data-testid="kpi-open-alerts"
            style={{ color: data && (data.open_alerts ?? 0) > 0 ? 'var(--md-error)' : undefined }}
          >
            {loading && !data ? '—' : formatNumber(data?.open_alerts ?? 0)}
          </div>
          <div className="kpi-sub">Guard & historical alerts</div>
        </Link>
      </div>

      {/* Incidents by phase strip */}
      <div className="tonal-card">
        <div className="tonal-card-header">
          <h2 className="tonal-card-title">Incidents by phase</h2>
          <Link to="/incidents" className="btn btn--sm btn--text">View all</Link>
        </div>
        <div className="breakdown-strip">
          {PHASES.map((phase) => {
            const count = data?.incidents_by_phase[phase] ?? 0;
            return (
              <Link key={phase} to={`/incidents?phase=${phase}`} className="breakdown-pill">
                <Badge tone={phaseTone(phase)} dot>{phase}</Badge>
                <span className="breakdown-count">{formatNumber(count)}</span>
              </Link>
            );
          })}
        </div>
      </div>

      <ConfirmDialog
        open={resumeOpen}
        onClose={() => setResumeOpen(false)}
        onConfirm={() => void handleResume()}
        title="Resume incomplete incidents?"
        confirmLabel="Resume incomplete"
        busy={resuming}
        testId="resume-confirm-dialog"
        description={
          activeDb
            ? `Calls POST /api/db/${activeDb}/resume to idempotently continue every incident currently in FLAGGED, CONTAINING, or RESOLVING in ${activeDb}.`
            : 'Calls POST /api/resume to idempotently continue every incident currently in FLAGGED, CONTAINING, or RESOLVING.'
        }
      />
    </div>
  );
}
