import { useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { Incident, PreviewResult, ReplayResult, ReviewChoice, ReviewItem } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatRelative, formatRowKey, formatTimestamp, isLiveIncidentPhase, lineageUrl } from '../utils/format';
import { keepOption, phaseLabel, plural, restoreOption, stepName } from '../utils/labels';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import { ImpactDetails, RepairOutcomes } from '../components/ImpactSummary';
import { Badge, ErrorBanner, IdChip, PhaseBadge, SkeletonRows, Switch } from '../components/Primitives';
import { ReviewCard } from '../components/ReviewCard';
import { useToast } from '../components/Toast';

type StageState = 'done' | 'current' | 'todo' | 'skipped';

/** The coordinator's six phases, grouped into the steps an operator thinks in. */
function stages(inc: Incident, reviewCount: number | null): Array<{ label: string; state: StageState }> {
  const p = inc.phase;
  const contained = p !== 'FLAGGED' && p !== 'CONTAINING';
  const repaired = p === 'REVIEW' || p === 'RESOLVED';
  const resolved = p === 'RESOLVED';
  return [
    { label: 'Flagged', state: 'done' },
    { label: contained ? 'Contained' : 'Containing', state: contained ? 'done' : 'current' },
    {
      label: repaired ? 'Repaired' : p === 'RESOLVING' ? 'Repairing' : 'Repair',
      state: repaired ? 'done' : contained ? 'current' : 'todo',
    },
    {
      label: resolved && reviewCount === 0 ? 'Review not needed' : resolved ? 'Reviewed' : 'Review',
      state: resolved ? (reviewCount === 0 ? 'skipped' : 'done') : p === 'REVIEW' ? 'current' : 'todo',
    },
    { label: 'Resolved', state: resolved ? 'done' : 'todo' },
  ];
}

export function IncidentDetailView() {
  const { id = '' } = useParams();
  const { activeDb, pollMs, refreshSeq, triggerRefresh } = useApp();
  const { push } = useToast();
  const reviewRef = useRef<HTMLElement | null>(null);

  // Automatic 2s polling while viewing an incident in FLAGGED/CONTAINING/RESOLVING (paused when hidden).
  const [livePoll, setLivePoll] = useState(false);

  const incState = useAsync(
    async (sig) => {
      const res = await api.getIncident(id, sig);
      setLivePoll(isLiveIncidentPhase(res.phase));
      return res;
    },
    [activeDb, id],
    { enabled: Boolean(id), pollMs: livePoll ? 2000 : pollMs, refreshKey: refreshSeq },
  );

  const revState = useAsync(
    (sig) => api.listReviews(id, sig),
    [activeDb, id],
    { enabled: Boolean(id), pollMs: livePoll ? 2000 : pollMs, refreshKey: refreshSeq },
  );

  const incident = incState.data;
  const flaggedStepId = incident?.flagged_step_id ?? '';
  const flagged = useAsync((sig) => api.getStep(flaggedStepId, sig), [activeDb, flaggedStepId], {
    enabled: Boolean(flaggedStepId),
  });

  const reviews = revState.data?.reviews ?? [];
  const openReviews = reviews.filter((r) => r.status === 'OPEN');
  const decidedReviews = reviews.filter((r) => r.status !== 'OPEN');

  // Table policies decide which review choices the coordinator accepts.
  const policies = useAsync((sig) => api.listPolicies(sig), [activeDb], { enabled: reviews.length > 0 });
  const policyOf = (table: string) => policies.data?.policies.find((p) => p.table === table)?.policy;

  // Repair confirmation with a fresh preview
  const [resolveOpen, setResolveOpen] = useState(false);
  const [resolvePreview, setResolvePreview] = useState<PreviewResult | null>(null);
  const [resolvePreviewLoading, setResolvePreviewLoading] = useState(false);
  const [resolving, setResolving] = useState(false);

  const openResolveModal = async () => {
    setResolveOpen(true);
    setResolvePreview(null);
    if (!flaggedStepId) return;
    setResolvePreviewLoading(true);
    try {
      setResolvePreview(await api.previewStep(flaggedStepId));
    } catch {
      setResolvePreview(null);
    } finally {
      setResolvePreviewLoading(false);
    }
  };

  const handleResolve = async () => {
    if (!incident) return;
    setResolving(true);
    try {
      const res = await api.resolveIncident(incident.incident_id);
      push({
        kind: 'success',
        title: res.open_reviews > 0 ? `${plural(res.open_reviews, 'row')} ${res.open_reviews === 1 ? 'needs' : 'need'} your decision` : 'Incident resolved',
        description:
          res.open_reviews > 0
            ? 'Everything else is repaired.'
            : `${plural(res.rows?.length ?? 0, 'affected row')} handled.`,
      });
      setResolveOpen(false);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Repair failed',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setResolving(false);
    }
  };

  // Review decision confirmation
  const [pendingDecision, setPendingDecision] = useState<{ item: ReviewItem; choice: ReviewChoice } | null>(null);
  const [deciding, setDeciding] = useState(false);

  const handleDecision = async () => {
    if (!incident || !pendingDecision) return;
    setDeciding(true);
    try {
      const res = await api.resolveReview(incident.incident_id, {
        table: pendingDecision.item.table,
        row_key: pendingDecision.item.row_key,
        choice: pendingDecision.choice,
      });
      const left = Math.max(0, openReviews.length - 1);
      push({
        kind: 'success',
        title: res.incident_phase === 'RESOLVED' ? 'Incident resolved' : 'Decision saved',
        description:
          res.incident_phase === 'RESOLVED' ? 'That was the last row to review.' : `${plural(left, 'row')} left to review.`,
      });
      setPendingDecision(null);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Could not save the decision',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setDeciding(false);
    }
  };

  // Healing replay confirmation
  const [replayOpen, setReplayOpen] = useState(false);
  const [includeRoot, setIncludeRoot] = useState(false);
  const [replaying, setReplaying] = useState(false);
  const [lastReplay, setLastReplay] = useState<ReplayResult | null>(null);

  const handleReplay = async () => {
    if (!incident) return;
    setReplaying(true);
    try {
      const res = await api.replayIncident(incident.incident_id, { include_root: includeRoot });
      setLastReplay(res);
      const added = (res.replayed ?? []).filter((r) => !r.already_existed).length;
      push({
        kind: 'success',
        title: added > 0 ? `${plural(added, 'request')} back in the queue` : 'Nothing new to replay',
        description:
          added > 0
            ? `Agents will handle ${added === 1 ? 'it' : 'them'} with the repaired data.`
            : (res.replayed ?? []).length > 0
              ? 'These requests were already replayed.'
              : 'No valid requests from outside were caught in this incident.',
      });
      setReplayOpen(false);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Replay failed',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setReplaying(false);
    }
  };

  const decision = pendingDecision
    ? pendingDecision.choice === 'keep_current'
      ? keepOption(pendingDecision.item)
      : pendingDecision.choice === 'restore_base'
        ? restoreOption(pendingDecision.item, policyOf(pendingDecision.item.table))
        : { label: 'Apply table policy', detail: 'Undoes the mistake the way this table’s policy describes.' }
    : null;

  const nextStep = (inc: Incident) => {
    switch (inc.phase) {
      case 'CONTAINED':
        return {
          tone: 'action',
          icon: 'build',
          title: 'Next: repair the affected rows',
          text: 'The damage has stopped spreading. Retcon can now undo what the affected steps wrote. Later edits that don’t conflict are kept.',
          action: (
            <button
              type="button"
              className="btn btn--filled"
              onClick={() => void openResolveModal()}
              data-testid="incident-resolve-btn"
            >
              <Icon name="build" size="sm" />
              Repair affected rows
            </button>
          ),
        };
      case 'RESOLVING':
        return {
          tone: 'busy',
          icon: 'sync',
          title: 'Repairing affected rows',
          text: 'This page updates by itself. If it seems stuck, continue the repair. Work already done isn’t repeated.',
          action: (
            <button
              type="button"
              className="btn btn--outlined"
              onClick={() => void openResolveModal()}
              data-testid="incident-resolve-btn"
            >
              Continue repair
            </button>
          ),
        };
      case 'REVIEW': {
        // The reviews request can lag or fail, so don't claim a count until it is known.
        const n = openReviews.length;
        return {
          tone: 'action',
          icon: 'rate_review',
          title: n > 0 ? `Next: decide what to do with ${plural(n, 'row')}` : 'Next: review the remaining rows',
          text: 'Everything Retcon could repair safely is done. What’s left was changed again or needs approval, so it waits for you.',
          action: (
            <button
              type="button"
              className="btn btn--filled"
              onClick={() => reviewRef.current?.scrollIntoView({ behavior: 'smooth', block: 'start' })}
              data-testid="incident-review-btn"
            >
              <Icon name="arrow_downward" size="sm" />
              Review rows
            </button>
          ),
        };
      }
      case 'RESOLVED':
        return {
          tone: 'done',
          icon: 'check_circle',
          title: 'Recovery finished',
          text: 'If valid requests were handled by the affected steps, their work was undone too. Replay puts those requests back in the queue.',
          action: (
            <button
              type="button"
              className="btn btn--outlined"
              onClick={() => {
                setIncludeRoot(false);
                setReplayOpen(true);
              }}
              data-testid="incident-replay-btn"
            >
              <Icon name="replay" size="sm" />
              Replay valid requests
            </button>
          ),
        };
      default:
        return {
          tone: 'busy',
          icon: 'sync',
          title: 'Containing the damage',
          text: 'Retcon is quarantining every step and row that depended on the flagged step. This page updates by itself.',
          action: null,
        };
    }
  };

  const next = incident ? nextStep(incident) : null;

  return (
    <div data-testid="incident-detail-view">
      <div style={{ marginBottom: 12 }}>
        <Link to="/incidents" className="btn btn--sm btn--text" style={{ paddingLeft: 0 }}>
          <Icon name="arrow_back" size="sm" />
          All incidents
        </Link>
      </div>

      {incState.error && <ErrorBanner message={incState.error} onRetry={incState.reload} />}

      {incState.loading && !incident ? (
        <SkeletonRows rows={4} cols={4} />
      ) : !incident || !next ? null : (
        <>
          <div className="page-header" style={{ marginBottom: 18 }}>
            <div style={{ minWidth: 0 }}>
              <div className="stack-row" style={{ marginBottom: 6 }}>
                <PhaseBadge phase={incident.phase} />
              </div>
              <h1 className="page-title">{incident.reason || 'Incident'}</h1>
              <p className="page-subtitle" title={formatTimestamp(incident.created_at)}>
                Flagged {formatRelative(incident.created_at)} by {incident.flagged_by}
              </p>
            </div>
            <div className="page-actions">
              <Link
                to={lineageUrl(incident.flagged_step_id, 'forward')}
                className="btn btn--outlined"
                data-testid="incident-open-lineage"
              >
                <Icon name="account_tree" size="sm" />
                See how it spread
              </Link>
            </div>
          </div>

          <ol className="phase-stepper" aria-label="Recovery progress">
            {stages(incident, revState.data ? reviews.length : null).map((s) => (
              <li
                key={s.label}
                className={`phase-step ${s.state}`}
                aria-current={s.state === 'current' ? 'step' : undefined}
              >
                {s.state === 'done' && <Icon name="check" size="sm" />}
                {s.label}
              </li>
            ))}
          </ol>

          <section className={`next-step next-step--${next.tone}`} data-testid="incident-next-step">
            <Icon name={next.icon} />
            <div style={{ flex: 1, minWidth: 220 }}>
              <h2>{next.title}</h2>
              <p>{next.text}</p>
            </div>
            {next.action}
          </section>

          {lastReplay && (lastReplay.replayed ?? []).length > 0 && (
            <section className="section">
              <h2 className="section-title">Replayed requests</h2>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Sent to</th>
                      <th>Result</th>
                      <th>New handoff</th>
                      <th>Original handoff</th>
                    </tr>
                  </thead>
                  <tbody>
                    {lastReplay.replayed.map((r) => (
                      <tr key={r.original_handoff_id}>
                        <td>{r.to_agent}</td>
                        <td>
                          <Badge tone={r.already_existed ? 'neutral' : 'success'}>
                            {r.already_existed ? 'Replayed earlier' : 'Back in the queue'}
                          </Badge>
                        </td>
                        <td><IdChip id={r.new_handoff_id} /></td>
                        <td><IdChip id={r.original_handoff_id} /></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          {revState.error && <ErrorBanner message={revState.error} onRetry={revState.reload} />}

          {(reviews.length > 0 || incident.phase === 'REVIEW') && (
            <section className="section review-section" data-testid="review-queue" ref={reviewRef}>
              <h2 className="section-title">
                Rows to review
                <Badge tone={openReviews.length > 0 ? 'warning' : 'success'}>
                  {decidedReviews.length} of {reviews.length} decided
                </Badge>
              </h2>
              {revState.loading && !revState.data ? (
                <SkeletonRows rows={3} cols={4} />
              ) : (
                <div className="stack-col" style={{ gap: 16 }}>
                  {[...openReviews, ...decidedReviews].map((item) => (
                    <ReviewCard
                      key={`${item.table}:${item.row_key}`}
                      item={item}
                      policy={policyOf(item.table)}
                      onChoose={(choice) => setPendingDecision({ item, choice })}
                    />
                  ))}
                </div>
              )}
            </section>
          )}

          <section className="section">
            <h2 className="section-title">Details</h2>
            <div className="tonal-card">
              <div className="meta-grid">
                <div>
                  <div className="meta-item-label">Started with</div>
                  <div className="meta-item-value">
                    <Link to={`/steps/${encodeURIComponent(incident.flagged_step_id)}`}>
                      {flagged.data ? stepName(flagged.data.step) : 'Flagged step'}
                    </Link>
                  </div>
                </div>
                <div>
                  <div className="meta-item-label">Steps affected</div>
                  <div className="meta-item-value">{plural(incident.steps, 'step')}</div>
                </div>
                <div>
                  <div className="meta-item-label">Contained</div>
                  <div className="meta-item-value">{formatTimestamp(incident.contained_at)}</div>
                </div>
                <div>
                  <div className="meta-item-label">Resolved</div>
                  <div className="meta-item-value">{formatTimestamp(incident.resolved_at)}</div>
                </div>
              </div>
              <details className="disclosure" style={{ marginTop: 14 }}>
                <summary>Technical details</summary>
                <div className="meta-grid">
                  <div>
                    <div className="meta-item-label">Incident ID</div>
                    <IdChip id={incident.incident_id} full />
                  </div>
                  <div>
                    <div className="meta-item-label">Flagged step ID</div>
                    <IdChip id={incident.flagged_step_id} full to={`/steps/${encodeURIComponent(incident.flagged_step_id)}`} />
                  </div>
                  <div>
                    <div className="meta-item-label">Phase</div>
                    <div className="meta-item-value mono" title={phaseLabel(incident.phase)}>{incident.phase}</div>
                  </div>
                  <div>
                    <div className="meta-item-label">Flagged at</div>
                    <div className="meta-item-value">{formatTimestamp(incident.created_at)}</div>
                  </div>
                  <div>
                    <div className="meta-item-label">Containment sweeps</div>
                    <div className="meta-item-value">{incident.sweeps}</div>
                  </div>
                  <div>
                    <div className="meta-item-label">First quarantined here</div>
                    <div className="meta-item-value">
                      <Link to={`/steps?incident_id=${encodeURIComponent(incident.incident_id)}`}>View steps</Link>
                    </div>
                  </div>
                </div>
              </details>
            </div>
          </section>

          <ConfirmDialog
            open={resolveOpen}
            onClose={() => setResolveOpen(false)}
            onConfirm={() => void handleResolve()}
            title="Repair affected rows?"
            confirmLabel="Repair"
            busy={resolving}
            testId="resolve-confirm-dialog"
            description="Retcon undoes what the affected steps wrote. Rows it can’t decide safely are left alone and wait for you."
          >
            {resolvePreviewLoading ? (
              <p className="muted">Checking what will change…</p>
            ) : resolvePreview ? (
              <div className="stack-col">
                <RepairOutcomes preview={resolvePreview} />
                <ImpactDetails preview={{ ...resolvePreview, handoffs: [] }} />
              </div>
            ) : (
              <p className="muted">The preview isn’t available right now. You can still repair.</p>
            )}
          </ConfirmDialog>

          <ConfirmDialog
            open={Boolean(pendingDecision)}
            onClose={() => setPendingDecision(null)}
            onConfirm={() => void handleDecision()}
            title={decision ? `${decision.label}?` : ''}
            confirmLabel={decision?.label ?? 'Confirm'}
            destructive={Boolean(decision && 'danger' in decision && decision.danger)}
            busy={deciding}
            testId="review-decision-dialog"
            description={
              pendingDecision && decision ? (
                <>
                  <strong>
                    {pendingDecision.item.table} {formatRowKey(pendingDecision.item.row_key)}
                  </strong>
                  <br />
                  {decision.detail} This decision can’t be changed afterwards.
                </>
              ) : null
            }
          />

          <ConfirmDialog
            open={replayOpen}
            onClose={() => setReplayOpen(false)}
            onConfirm={() => void handleReplay()}
            title="Replay valid requests?"
            confirmLabel="Replay"
            busy={replaying}
            testId="replay-confirm-dialog"
            description="Puts requests that came from outside the incident back in the queue, so agents handle them again with the repaired data. Requests already replayed are skipped. Retcon doesn’t undo emails, payments or other external effects."
          >
            <div style={{ marginTop: 12 }}>
              <Switch
                id="replay-include-root"
                testId="replay-include-root-switch"
                checked={includeRoot}
                onChange={setIncludeRoot}
                label="Also replay the request that started the incident"
              />
              {includeRoot && (
                <div className="alert-panel alert-panel--warning note" style={{ marginTop: 12 }}>
                  The flagged step will get the same input again. Only do this if you’ve fixed what caused the mistake.
                </div>
              )}
            </div>
          </ConfirmDialog>
        </>
      )}
    </div>
  );
}
