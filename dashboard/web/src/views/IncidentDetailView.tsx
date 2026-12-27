import { useMemo, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { IncidentPhase, PreviewResult, ReplayResult, ReviewChoice, ReviewItem } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import {
  formatNumber,
  formatRelative,
  formatRowKey,
  formatTimestamp,
  isLiveIncidentPhase,
  lineageUrl,
  shortId,
  tableRowUrl,
} from '../utils/format';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import {
  Badge,
  CellValue,
  EmptyState,
  ErrorBanner,
  IdChip,
  phaseTone,
  SkeletonRows,
  Switch,
} from '../components/Primitives';
import { useToast } from '../components/Toast';

const ORDERED_PHASES: IncidentPhase[] = [
  'FLAGGED',
  'CONTAINING',
  'CONTAINED',
  'RESOLVING',
  'REVIEW',
  'RESOLVED',
];

function collectColumns(item: ReviewItem): string[] {
  const set = new Set<string>();
  for (const img of [item.base_image, item.poison_image, item.current_image]) {
    if (img && typeof img === 'object' && !Array.isArray(img)) {
      for (const k of Object.keys(img)) set.add(k);
    }
  }
  for (const k of item.conflict_columns ?? []) set.add(k);
  return Array.from(set).sort();
}

export function IncidentDetailView() {
  const { id = '' } = useParams();
  const { activeDb, pollMs, refreshSeq, triggerRefresh } = useApp();
  const { push } = useToast();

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
  const reviews = revState.data?.reviews ?? [];
  const openReviewCount = reviews.filter((r) => r.status === 'OPEN').length;

  // Resolve confirmation with live preview impact
  const [resolveOpen, setResolveOpen] = useState(false);
  const [resolvePreview, setResolvePreview] = useState<PreviewResult | null>(null);
  const [resolvePreviewLoading, setResolvePreviewLoading] = useState(false);
  const [resolving, setResolving] = useState(false);

  const openResolveModal = async () => {
    setResolveOpen(true);
    if (!incident?.flagged_step_id) return;
    setResolvePreviewLoading(true);
    try {
      const p = await api.previewStep(incident.flagged_step_id);
      setResolvePreview(p);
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
        title: `Incident ${res.phase.toLowerCase()}`,
        description:
          res.open_reviews > 0
            ? `${res.open_reviews} row(s) routed to human review.`
            : `${res.rows?.length ?? 0} row(s) processed with ${res.retcon_steps?.length ?? 0} RETCON step(s).`,
      });
      setResolveOpen(false);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Resolve failed',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setResolving(false);
    }
  };

  // Review decision confirmation
  const [pendingDecision, setPendingDecision] = useState<{
    item: ReviewItem;
    choice: ReviewChoice;
  } | null>(null);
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
      push({
        kind: 'success',
        title: 'Review decision recorded',
        description: `${res.table} ${formatRowKey(res.row_key)} -> ${res.choice}. Incident is now ${res.incident_phase}.`,
      });
      setPendingDecision(null);
      triggerRefresh();
    } catch (err) {
      push({
        kind: 'error',
        title: 'Failed to submit review decision',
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
      push({
        kind: 'success',
        title: 'Healing replay enqueued',
        description: `${res.replayed?.length ?? 0} handoff(s) processed.`,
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

  const phaseIdx = useMemo(
    () => (incident ? ORDERED_PHASES.indexOf(incident.phase) : -1),
    [incident],
  );

  const canResolve = incident?.phase === 'CONTAINED' || incident?.phase === 'RESOLVING';
  const canReplay = incident?.phase === 'RESOLVED';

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
      ) : !incident ? null : (
        <>
          <div className="page-header">
            <div>
              <div className="stack-row" style={{ marginBottom: 6 }}>
                <Badge tone={phaseTone(incident.phase)} dot>{incident.phase}</Badge>
                {livePoll && (
                  <Badge tone="secondary">
                    <Icon name="sync" size="sm" />
                    Live polling (2s)
                  </Badge>
                )}
              </div>
              <h1 className="page-title">
                Incident <span className="mono">{shortId(incident.incident_id, 10, 6)}</span>
              </h1>
              <p className="page-subtitle">
                {incident.reason || 'No reason provided.'}
              </p>
            </div>
            <div className="page-actions">
              <Link
                to={lineageUrl(incident.flagged_step_id, 'both')}
                className="btn btn--outlined"
                data-testid="incident-open-lineage"
              >
                <Icon name="account_tree" size="sm" />
                Open in lineage
              </Link>
              <Link
                to={`/steps?incident_id=${encodeURIComponent(incident.incident_id)}`}
                className="btn btn--outlined"
              >
                <Icon name="history" size="sm" />
                View steps
              </Link>
              {canResolve && (
                <button
                  type="button"
                  className="btn btn--filled"
                  onClick={() => void openResolveModal()}
                  data-testid="incident-resolve-btn"
                >
                  <Icon name="build" size="sm" />
                  Resolve incident
                </button>
              )}
              {canReplay && (
                <button
                  type="button"
                  className="btn btn--tonal"
                  onClick={() => {
                    setIncludeRoot(false);
                    setReplayOpen(true);
                  }}
                  data-testid="incident-replay-btn"
                >
                  <Icon name="replay" size="sm" />
                  Healing replay
                </button>
              )}
            </div>
          </div>

          {/* Phase progress indicator */}
          <div className="phase-stepper" aria-label="Incident phase progress">
            {ORDERED_PHASES.map((ph, i) => {
              // If RESOLVED without stopping in REVIEW, treat REVIEW as skipped/done cleanly.
              const isCurrent = ph === incident.phase;
              const isDone = phaseIdx > i;
              const cls = isCurrent
                ? ph === 'REVIEW'
                  ? 'review'
                  : 'current'
                : isDone
                  ? 'done'
                  : '';
              return (
                <div key={ph} className="stack-row" style={{ gap: 6 }}>
                  <span className={`phase-step ${cls}`}>
                    {isDone && <Icon name="check" size="sm" />}
                    {ph}
                  </span>
                  {i < ORDERED_PHASES.length - 1 && <span className="phase-connector" aria-hidden="true" />}
                </div>
              );
            })}
          </div>

          {/* Metadata & summary */}
          <div className="tonal-card">
            <div className="meta-grid">
              <div>
                <div className="meta-item-label">Incident ID</div>
                <div className="meta-item-value"><IdChip id={incident.incident_id} full /></div>
              </div>
              <div>
                <div className="meta-item-label">Flagged step</div>
                <div className="meta-item-value">
                  <IdChip id={incident.flagged_step_id} to={`/steps/${encodeURIComponent(incident.flagged_step_id)}`} />
                </div>
              </div>
              <div>
                <div className="meta-item-label">Flagged by</div>
                <div className="meta-item-value">{incident.flagged_by}</div>
              </div>
              <div>
                <div className="meta-item-label">Quarantined steps</div>
                <div className="meta-item-value mono">{formatNumber(incident.steps)}</div>
              </div>
              <div>
                <div className="meta-item-label">Containment sweeps</div>
                <div className="meta-item-value mono">{formatNumber(incident.sweeps)}</div>
              </div>
              <div>
                <div className="meta-item-label">Open reviews</div>
                <div className="meta-item-value mono">{formatNumber(openReviewCount)}</div>
              </div>
              <div>
                <div className="meta-item-label">Created</div>
                <div className="meta-item-value mono" title={formatTimestamp(incident.created_at)}>
                  {formatTimestamp(incident.created_at)}
                </div>
              </div>
              <div>
                <div className="meta-item-label">Contained</div>
                <div className="meta-item-value mono">{formatTimestamp(incident.contained_at)}</div>
              </div>
              <div>
                <div className="meta-item-label">Resolved</div>
                <div className="meta-item-value mono">{formatTimestamp(incident.resolved_at)}</div>
              </div>
            </div>
          </div>

          {/* Last healing replay result */}
          {lastReplay && (
            <div className="section tonal-card">
              <h2 className="section-title">
                <Icon name="replay" />
                Last healing replay ({lastReplay.replayed.length} handoff{lastReplay.replayed.length === 1 ? '' : 's'})
              </h2>
              {lastReplay.replayed.length === 0 ? (
                <p className="muted" style={{ margin: 0 }}>
                  No eligible external handoffs were found to replay for this incident.
                </p>
              ) : (
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Original handoff</th>
                        <th>New handoff</th>
                        <th>To agent</th>
                        <th>Status</th>
                      </tr>
                    </thead>
                    <tbody>
                      {lastReplay.replayed.map((r) => (
                        <tr key={r.original_handoff_id}>
                          <td><IdChip id={r.original_handoff_id} /></td>
                          <td><IdChip id={r.new_handoff_id} /></td>
                          <td className="mono">{r.to_agent}</td>
                          <td>
                            <Badge tone={r.already_existed ? 'neutral' : 'success'}>
                              {r.already_existed ? 'Already replayed' : 'Enqueued'}
                            </Badge>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          )}

          {/* Human review queue */}
          <section className="section" data-testid="review-queue">
            <h2 className="section-title">
              <Icon name="rate_review" />
              Human review queue
              <Badge tone={openReviewCount > 0 ? 'warning' : 'neutral'}>
                {openReviewCount} open / {reviews.length} total
              </Badge>
            </h2>

            {revState.error && <ErrorBanner message={revState.error} onRetry={revState.reload} />}

            {revState.loading && !revState.data ? (
              <SkeletonRows rows={3} cols={4} />
            ) : reviews.length === 0 ? (
              <div className="tonal-card">
                <EmptyState
                  icon="check_circle"
                  title="No review items"
                  description="Conflicting overlapping edits, edited inserts, referential conflicts, or expired MVCC rows appear here after running Resolve."
                />
              </div>
            ) : (
              <div className="stack-col">
                {reviews.map((item) => {
                  const cols = collectColumns(item);
                  const conflictSet = new Set(item.conflict_columns ?? []);
                  const isOpen = item.status === 'OPEN';
                  const cannotRestore = item.reason === 'RETENTION_EXPIRED';
                  return (
                    <div
                      key={`${item.table}:${item.row_key}`}
                      className="tonal-card"
                      data-testid={`review-item-${item.table}`}
                    >
                      <div className="tonal-card-header" style={{ flexWrap: 'wrap' }}>
                        <div className="stack-row">
                          <span className="mono" style={{ fontWeight: 600 }}>{item.table}</span>
                          <Link to={tableRowUrl(item.table, item.row_key)} className="mono">
                            {formatRowKey(item.row_key)}
                          </Link>
                          <Badge tone="warning">{item.reason}</Badge>
                          <Badge tone={isOpen ? 'error' : 'success'}>{item.status}</Badge>
                        </div>
                        {isOpen ? (
                          <div className="stack-row">
                            <button
                              type="button"
                              className="btn btn--sm btn--outlined"
                              onClick={() => setPendingDecision({ item, choice: 'keep_current' })}
                              data-testid="review-keep-current-btn"
                            >
                              Keep current
                            </button>
                            {(item.reason === 'POLICY_REVIEW' || item.reason === 'CONSTRAINT_VIOLATION') && (
                              <button
                                type="button"
                                className="btn btn--sm btn--tonal"
                                title="Execute the table's configured reversal or delta-reconcile policy under human approval"
                                onClick={() => setPendingDecision({ item, choice: 'apply_policy' })}
                                data-testid="review-apply-policy-btn"
                              >
                                Apply policy
                              </button>
                            )}
                            <button
                              type="button"
                              className="btn btn--sm btn--danger"
                              disabled={cannotRestore}
                              title={
                                cannotRestore
                                  ? 'Cannot restore base because MVCC version retention expired.'
                                  : item.reason === 'REFERENTIAL_CONFLICT'
                                    ? 'Delete poisoned parent once blocking referencing child rows are removed (returns 409 Conflict if any remain).'
                                    : 'Restore the pre-poison MVCC base image'
                              }
                              onClick={() => setPendingDecision({ item, choice: 'restore_base' })}
                              data-testid="review-restore-base-btn"
                            >
                              Restore base
                            </button>
                          </div>
                        ) : (
                          <div className="muted" style={{ fontSize: 12.5 }}>
                            Resolved as <strong className="mono">{item.choice}</strong> by{' '}
                            <strong>{item.resolved_by ?? 'unknown'}</strong>{' '}
                            {item.resolved_at ? `(${formatRelative(item.resolved_at)})` : ''}
                          </div>
                        )}
                      </div>

                      <div className="table-wrap">
                        <table className="data-table">
                          <thead>
                            <tr>
                              <th>Column</th>
                              <th>Base (before poison)</th>
                              <th>Poison (last tainted)</th>
                              <th>Current (live)</th>
                            </tr>
                          </thead>
                          <tbody>
                            {cols.length === 0 ? (
                              <tr>
                                <td colSpan={4} className="muted">No column snapshots captured.</td>
                              </tr>
                            ) : (
                              cols.map((col) => {
                                const isConflict = conflictSet.has(col);
                                const baseVal =
                                  item.base_image && typeof item.base_image === 'object'
                                    ? item.base_image[col]
                                    : undefined;
                                const poisonVal =
                                  item.poison_image && typeof item.poison_image === 'object'
                                    ? item.poison_image[col]
                                    : undefined;
                                const curVal =
                                  item.current_image && typeof item.current_image === 'object'
                                    ? item.current_image[col]
                                    : undefined;
                                return (
                                  <tr key={col} className={isConflict ? 'diff-conflict' : ''}>
                                    <td className="mono">
                                      <div className="stack-row" style={{ gap: 6 }}>
                                        <span>{col}</span>
                                        {isConflict && (
                                          <Badge tone="error" title="Conflicting column">
                                            conflict
                                          </Badge>
                                        )}
                                      </div>
                                    </td>
                                    <td className="mono" style={{ fontSize: 12.5 }}>
                                      {item.base_image == null ? (
                                        <span className="muted">(absent)</span>
                                      ) : (
                                        <CellValue value={baseVal} maxLen={140} />
                                      )}
                                    </td>
                                    <td className="mono" style={{ fontSize: 12.5 }}>
                                      {item.poison_image == null ? (
                                        <span className="muted">(absent)</span>
                                      ) : (
                                        <CellValue value={poisonVal} maxLen={140} />
                                      )}
                                    </td>
                                    <td className="mono" style={{ fontSize: 12.5 }}>
                                      {item.current_image == null ? (
                                        <span className="muted">(absent)</span>
                                      ) : (
                                        <CellValue value={curVal} maxLen={140} />
                                      )}
                                    </td>
                                  </tr>
                                );
                              })
                            )}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </section>

          {/* Resolve confirm dialog */}
          <ConfirmDialog
            open={resolveOpen}
            onClose={() => setResolveOpen(false)}
            onConfirm={() => void handleResolve()}
            title="Resolve incident?"
            confirmLabel="Resolve incident"
            busy={resolving}
            testId="resolve-confirm-dialog"
            description="Executes surgical MVCC undo in idempotent batches, recording RETCON lineage and routing overlapping edits to human review."
          >
            {resolvePreviewLoading ? (
              <p className="muted">Computing latest dry-run impact…</p>
            ) : resolvePreview ? (
              <div className="meta-grid" style={{ marginTop: 8 }}>
                <div>
                  <div className="meta-item-label">Restore / merge</div>
                  <div className="meta-item-value mono">
                    {resolvePreview.summary.rows_to_restore + resolvePreview.summary.rows_to_merge}
                  </div>
                </div>
                <div>
                  <div className="meta-item-label">Delete / reinsert</div>
                  <div className="meta-item-value mono">
                    {resolvePreview.summary.inserts_to_delete + resolvePreview.summary.deletes_to_reinsert}
                  </div>
                </div>
                {((resolvePreview.summary.rows_to_reverse ?? 0) > 0 ||
                  (resolvePreview.summary.rows_to_reconcile ?? 0) > 0) && (
                  <div>
                    <div className="meta-item-label">Reverse / reconcile</div>
                    <div className="meta-item-value mono">
                      {(resolvePreview.summary.rows_to_reverse ?? 0) +
                        (resolvePreview.summary.rows_to_reconcile ?? 0)}
                    </div>
                  </div>
                )}
                <div>
                  <div className="meta-item-label">No-op rows</div>
                  <div className="meta-item-value mono">{resolvePreview.summary.noop_rows}</div>
                </div>
                <div>
                  <div className="meta-item-label">Reviews required</div>
                  <div className="meta-item-value mono">{resolvePreview.summary.reviews_required}</div>
                </div>
              </div>
            ) : null}
          </ConfirmDialog>

          {/* Review decision confirm dialog */}
          <ConfirmDialog
            open={Boolean(pendingDecision)}
            onClose={() => setPendingDecision(null)}
            onConfirm={() => void handleDecision()}
            title={
              pendingDecision?.choice === 'restore_base'
                ? 'Restore base image?'
                : pendingDecision?.choice === 'apply_policy'
                  ? 'Apply table recovery policy?'
                  : 'Keep current row?'
            }
            confirmLabel={
              pendingDecision?.choice === 'restore_base'
                ? 'Restore base'
                : pendingDecision?.choice === 'apply_policy'
                  ? 'Apply policy'
                  : 'Keep current'
            }
            destructive={pendingDecision?.choice === 'restore_base'}
            busy={deciding}
            testId="review-decision-dialog"
            description={
              pendingDecision
                ? pendingDecision.choice === 'restore_base'
                  ? `Writes the pre-poison MVCC image back to ${pendingDecision.item.table} (${formatRowKey(pendingDecision.item.row_key)}) as a RETCON step and clears its quarantine.`
                  : pendingDecision.choice === 'apply_policy'
                    ? `Executes the configured domain recovery policy (reversal or delta reconcile) for ${pendingDecision.item.table} (${formatRowKey(pendingDecision.item.row_key)}) as a RETCON step and clears its quarantine.`
                    : `Keeps all current business columns on ${pendingDecision.item.table} (${formatRowKey(pendingDecision.item.row_key)}) and clears its quarantine (re-stamping RetconStepId if needed).`
                : ''
            }
          />

          {/* Healing replay confirm dialog */}
          <ConfirmDialog
            open={replayOpen}
            onClose={() => setReplayOpen(false)}
            onConfirm={() => void handleReplay()}
            title="Run healing replay?"
            confirmLabel="Enqueue replay"
            busy={replaying}
            testId="replay-confirm-dialog"
            description="Re-enqueues legitimate external handoffs that were consumed by steps inside the contaminated cone."
          >
            <div style={{ marginTop: 12 }}>
              <Switch
                id="replay-include-root"
                testId="replay-include-root-switch"
                checked={includeRoot}
                onChange={setIncludeRoot}
                label="Include root flagged step's handoff"
              />
              {includeRoot && (
                <div
                  className="alert-panel alert-panel--warning"
                  style={{ padding: '10px 14px', marginTop: 12, fontSize: 13 }}
                >
                  <strong>Warning:</strong> Replaying the root handoff re-runs the original input that triggered
                  this incident. Only enable if the root cause (e.g. prompt or tool bug) has already been fixed.
                </div>
              )}
            </div>
          </ConfirmDialog>
        </>
      )}
    </div>
  );
}
