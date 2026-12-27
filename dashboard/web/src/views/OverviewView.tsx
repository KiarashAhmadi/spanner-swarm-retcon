import { useState } from 'react';
import { Link } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import { useApp } from '../context/AppContext';
import { GlassSurface } from '../glass/GlassSurface';
import { useAsync } from '../hooks/useAsync';
import {
  formatDuration,
  formatNumber,
  formatRelative,
  formatRowKey,
  formatTimestamp,
  lineageUrl,
  shortId,
  tableRowUrl,
} from '../utils/format';
import {
  ActionApprovalDialog,
  type PendingActionApproval,
} from '../components/ActionApprovalDialog';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import {
  actionStatusTone,
  approvalStatusTone,
  Badge,
  EmptyState,
  ErrorBanner,
  IdChip,
  phaseTone,
  SkeletonRows,
} from '../components/Primitives';
import { useToast } from '../components/Toast';

const PHASES = ['FLAGGED', 'CONTAINING', 'CONTAINED', 'RESOLVING', 'REVIEW', 'RESOLVED'] as const;
const ACTION_STATUSES = ['PENDING', 'SENDING', 'SENT', 'CANCELLED', 'COMPENSATION_REQUIRED'] as const;

export function OverviewView() {
  const { activeDb, pollMs, refreshSeq, triggerRefresh, openFlagModal } = useApp();
  const { push } = useToast();
  const { data, loading, error, reload } = useAsync((sig) => api.getOverview(sig), [activeDb], {
    pollMs,
    refreshKey: refreshSeq,
  });
  const pendingActionsState = useAsync(
    (sig) => api.listActions({ approval_status: 'REQUIRED', limit: 25 }, sig),
    [activeDb],
    { pollMs, refreshKey: refreshSeq },
  );

  const [approvalsExpanded, setApprovalsExpanded] = useState(true);
  const [pendingApproval, setPendingApproval] = useState<PendingActionApproval | null>(null);
  const [compExpanded, setCompExpanded] = useState(false);
  const [driftExpanded, setDriftExpanded] = useState(false);
  const [resumeOpen, setResumeOpen] = useState(false);
  const [resuming, setResuming] = useState(false);

  const pendingApprovals = (pendingActionsState.data?.actions ?? []).filter(
    (a) => a.approval_status === 'REQUIRED' && a.status === 'PENDING',
  );

  const activeIncidents = data
    ? (data.incidents_by_phase.FLAGGED ?? 0) +
      (data.incidents_by_phase.CONTAINING ?? 0) +
      (data.incidents_by_phase.CONTAINED ?? 0) +
      (data.incidents_by_phase.RESOLVING ?? 0) +
      (data.incidents_by_phase.REVIEW ?? 0)
    : 0;

  const compCount = data ? (data.actions_by_status.COMPENSATION_REQUIRED ?? data.compensation_actions.length) : 0;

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

      {/* Expandable panel for gated actions awaiting human approval */}
      {pendingApprovals.length > 0 && (
        <div className="alert-panel alert-panel--warning" data-testid="overview-approvals-alert">
          <button
            type="button"
            className="alert-panel-trigger"
            aria-expanded={approvalsExpanded}
            onClick={() => setApprovalsExpanded((v) => !v)}
          >
            <span className="stack-row">
              <Icon name="verified_user" filled />
              <span>
                {formatNumber(pendingApprovals.length)} gated action{pendingApprovals.length === 1 ? '' : 's'} awaiting approval
              </span>
              <Badge tone="warning">APPROVAL REQUIRED</Badge>
            </span>
            <Icon name={approvalsExpanded ? 'expand_less' : 'expand_more'} />
          </button>
          {approvalsExpanded && (
            <div className="alert-panel-body">
              <div className="table-wrap" style={{ marginTop: 12 }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Action</th>
                      <th>Type</th>
                      <th>Step</th>
                      <th>Approval</th>
                      <th>Hold until</th>
                      <th>Decision</th>
                    </tr>
                  </thead>
                  <tbody>
                    {pendingApprovals.map((a) => (
                      <tr key={a.action_id}>
                        <td><IdChip id={a.action_id} /></td>
                        <td className="mono">{a.action_type}</td>
                        <td>
                          <IdChip id={a.step_id} to={`/steps/${encodeURIComponent(a.step_id)}`} />
                        </td>
                        <td>
                          <Badge tone={approvalStatusTone(a.approval_status ?? 'REQUIRED')}>
                            {a.approval_status ?? 'REQUIRED'}
                          </Badge>
                        </td>
                        <td className="mono muted" title={formatTimestamp(a.hold_until)}>
                          {formatTimestamp(a.hold_until)}
                        </td>
                        <td>
                          <div className="stack-row">
                            <button
                              type="button"
                              className="btn btn--sm btn--filled"
                              onClick={() => setPendingApproval({ action: a, decision: 'approve' })}
                            >
                              <Icon name="check" size="sm" />
                              Approve
                            </button>
                            <button
                              type="button"
                              className="btn btn--sm btn--danger-tonal"
                              onClick={() => setPendingApproval({ action: a, decision: 'reject' })}
                            >
                              <Icon name="close" size="sm" />
                              Reject
                            </button>
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <div style={{ marginTop: 10, textAlign: 'right' }}>
                <Link to="/actions" className="btn btn--sm btn--text">
                  View all escrow actions
                </Link>
              </div>
            </div>
          )}
        </div>
      )}

      {/* Compact inline expandable alert panels for compensation actions and drift events */}
      {data && (compCount > 0 || data.compensation_actions.length > 0) && (
        <div className="alert-panel alert-panel--error" data-testid="overview-comp-alert">
          <button
            type="button"
            className="alert-panel-trigger"
            aria-expanded={compExpanded}
            onClick={() => setCompExpanded((v) => !v)}
          >
            <span className="stack-row">
              <Icon name="warning" filled />
              <span>
                {formatNumber(compCount)} action{compCount === 1 ? '' : 's'} requiring compensation
              </span>
              <Badge tone="error">COMPENSATION_REQUIRED</Badge>
            </span>
            <Icon name={compExpanded ? 'expand_less' : 'expand_more'} />
          </button>
          {compExpanded && (
            <div className="alert-panel-body">
              <div className="table-wrap" style={{ marginTop: 12 }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Action</th>
                      <th>Type</th>
                      <th>Step</th>
                      <th>Incident</th>
                      <th>Sent / created</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.compensation_actions.map((a) => (
                      <tr key={a.action_id}>
                        <td><IdChip id={a.action_id} /></td>
                        <td className="mono">{a.action_type}</td>
                        <td>
                          <div className="stack-row">
                            <IdChip id={a.step_id} to={`/steps/${encodeURIComponent(a.step_id)}`} />
                            <Link to={lineageUrl(a.step_id)} title="Open in lineage" aria-label="Open step in lineage">
                              <Icon name="account_tree" size="sm" />
                            </Link>
                          </div>
                        </td>
                        <td>
                          {a.incident_id ? (
                            <IdChip id={a.incident_id} to={`/incidents/${encodeURIComponent(a.incident_id)}`} />
                          ) : (
                            <span className="muted">—</span>
                          )}
                        </td>
                        <td className="mono muted" title={formatTimestamp(a.sent_at ?? a.created_at)}>
                          {formatRelative(a.sent_at ?? a.created_at)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      )}

      {data && data.recent_drift.length > 0 && (
        <div className="alert-panel alert-panel--warning" data-testid="overview-drift-alert">
          <button
            type="button"
            className="alert-panel-trigger"
            aria-expanded={driftExpanded}
            onClick={() => setDriftExpanded((v) => !v)}
          >
            <span className="stack-row">
              <Icon name="troubleshoot" filled />
              <span>
                {formatNumber(data.total_drift_events)} drift event{data.total_drift_events === 1 ? '' : 's'} detected
                (showing {data.recent_drift.length} newest)
              </span>
              <Badge tone="warning">Untracked write</Badge>
            </span>
            <Icon name={driftExpanded ? 'expand_less' : 'expand_more'} />
          </button>
          {driftExpanded && (
            <div className="alert-panel-body">
              <div className="table-wrap" style={{ marginTop: 12 }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Table</th>
                      <th>Row key</th>
                      <th>Mod</th>
                      <th>Transaction tag</th>
                      <th>Commit time</th>
                      <th>Detected</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.recent_drift.map((d) => {
                      const tbl = d.table ?? d.table_name ?? '';
                      return (
                        <tr key={`${tbl}:${d.row_key}:${d.commit_ts}`}>
                          <td className="mono">
                            <Link to={tableRowUrl(tbl)}>{tbl}</Link>
                          </td>
                          <td className="mono">
                            <Link to={tableRowUrl(tbl, d.row_key)}>{formatRowKey(d.row_key)}</Link>
                          </td>
                          <td><Badge tone="warning">{d.mod_type}</Badge></td>
                          <td className="mono">
                            {d.transaction_tag ? (
                              <Badge tone="secondary">{d.transaction_tag}</Badge>
                            ) : (
                              <span className="muted">—</span>
                            )}
                          </td>
                          <td className="mono" title={formatTimestamp(d.commit_ts)}>
                            {formatRelative(d.commit_ts)}
                          </td>
                          <td className="mono muted" title={formatTimestamp(d.detected_at)}>
                            {formatRelative(d.detected_at)}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      )}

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
          <div className="kpi-sub">Guard & quarantine alerts</div>
        </Link>

        <div className="tonal-card">
          <div className="kpi-label">
            <span>Drift events</span>
            <Icon name="troubleshoot" size="sm" />
          </div>
          <div
            className="kpi-value"
            style={{ color: data && data.total_drift_events > 0 ? 'var(--md-warning)' : undefined }}
          >
            {loading && !data ? '—' : formatNumber(data?.total_drift_events)}
          </div>
          <div className="kpi-sub">Untracked change-stream writes</div>
        </div>
      </div>

      {/* Incidents by phase & Actions by status strips */}
      <div className="card-grid card-grid--2">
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

        <div className="tonal-card">
          <div className="tonal-card-header">
            <h2 className="tonal-card-title">Escrow actions by status</h2>
            <span className="muted" style={{ fontSize: 12 }}>
              {data ? formatTimestamp(data.as_of) : ''}
            </span>
          </div>
          <div className="breakdown-strip">
            {ACTION_STATUSES.map((status) => {
              const count = data?.actions_by_status[status] ?? 0;
              return (
                <div key={status} className="breakdown-pill">
                  <Badge tone={actionStatusTone(status)}>{status.replace('_', ' ')}</Badge>
                  <span className="breakdown-count">{formatNumber(count)}</span>
                </div>
              );
            })}
          </div>
        </div>
      </div>

      {/* StreamPartitions watermark lag table */}
      <section className="section">
        <div className="tonal-card">
          <div className="tonal-card-header">
            <h2 className="tonal-card-title">Change-stream partition watermarks</h2>
            <Badge tone="neutral">{data ? `${data.partitions.length} partitions` : '…'}</Badge>
          </div>
          {loading && !data ? (
            <SkeletonRows rows={3} cols={5} />
          ) : !data || data.partitions.length === 0 ? (
            <EmptyState
              icon="stream"
              title="No stream partitions recorded"
              description="Active Spanner change-stream partitions will appear here once the drift detector starts."
            />
          ) : (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Stream</th>
                    <th>Partition token</th>
                    <th>State</th>
                    <th>Watermark</th>
                    <th>Lag</th>
                  </tr>
                </thead>
                <tbody>
                  {data.partitions.map((p) => {
                    const lagTone = p.lag_seconds > 60 ? 'error' : p.lag_seconds > 15 ? 'warning' : 'success';
                    return (
                      <tr key={`${p.stream_name}:${p.partition_token}`}>
                        <td className="mono">{p.stream_name}</td>
                        <td className="mono" title={p.partition_token}>{shortId(p.partition_token, 12, 6)}</td>
                        <td>
                          <Badge tone={p.state === 'RUNNING' ? 'success' : p.state === 'FINISHED' ? 'neutral' : 'secondary'}>
                            {p.state}
                          </Badge>
                        </td>
                        <td className="mono" title={formatTimestamp(p.watermark)}>
                          {formatTimestamp(p.watermark)}
                        </td>
                        <td>
                          <Badge tone={lagTone}>{formatDuration(p.lag_seconds)}</Badge>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </section>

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

      <ActionApprovalDialog
        pending={pendingApproval}
        onClose={() => setPendingApproval(null)}
        onCompleted={() => triggerRefresh()}
      />
    </div>
  );
}
