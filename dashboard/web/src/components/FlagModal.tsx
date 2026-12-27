import { useEffect, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { PreviewResult } from '../api/types';
import { useApp } from '../context/AppContext';
import { formatNumber, formatRowKey, shortId } from '../utils/format';
import { ConfirmDialog, Dialog } from './Dialog';
import { Icon } from './Icon';
import {
  actionStatusTone,
  Badge,
  ErrorBanner,
  handoffStatusTone,
  planActionTone,
} from './Primitives';
import { useToast } from './Toast';

/**
 * Flag & contain modal:
 * - Opens on Dry-Run Preview first (POST /api/preview, read-only, I12).
 * - Displays summary counts, planned row actions, actions to cancel/compensate, and handoffs.
 * - Provides a "Contain immediately" escape hatch (requires reason + confirmation dialog).
 * - Confirming containment calls POST /api/incidents (proxy stamps flagged_by server-side).
 */
export function FlagModal() {
  const { flagModalOpen, flagModalStepId, closeFlagModal, triggerRefresh } = useApp();
  const { push } = useToast();
  const navigate = useNavigate();

  const [stepId, setStepId] = useState('');
  const [reason, setReason] = useState('');
  const [preview, setPreview] = useState<PreviewResult | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [immediateMode, setImmediateMode] = useState(false);
  const [showConfirmReason, setShowConfirmReason] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const runPreview = async (targetId: string) => {
    const trimmed = targetId.trim();
    if (!trimmed) {
      setPreviewError('Enter a step ID to preview blast radius.');
      return;
    }
    setPreviewLoading(true);
    setPreviewError(null);
    setPreview(null);
    try {
      const res = await api.previewStep(trimmed);
      setPreview(res);
    } catch (err) {
      setPreviewError(err instanceof ApiError ? err.message : String(err));
    } finally {
      setPreviewLoading(false);
    }
  };

  useEffect(() => {
    if (!flagModalOpen) return;
    const initial = (flagModalStepId ?? '').trim();
    setStepId(initial);
    setReason('');
    setPreview(null);
    setPreviewError(null);
    setConfirmOpen(false);
    setImmediateMode(false);
    setShowConfirmReason(false);
    if (initial) {
      void runPreview(initial);
    }
  }, [flagModalOpen, flagModalStepId]);

  const handleContain = async () => {
    const trimmed = stepId.trim();
    if (!trimmed || !reason.trim()) return;
    setSubmitting(true);
    try {
      const inc = await api.createIncident({ step_id: trimmed, reason: reason.trim() });
      push({
        kind: 'success',
        title: 'Incident contained',
        description: `Created ${shortId(inc.incident_id)} (${inc.phase}) covering ${inc.steps} steps.`,
      });
      setConfirmOpen(false);
      closeFlagModal();
      triggerRefresh();
      navigate(`/incidents/${encodeURIComponent(inc.incident_id)}`);
    } catch (err) {
      push({
        kind: 'error',
        title: 'Failed to contain step',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setSubmitting(false);
    }
  };

  const canContain = stepId.trim().length > 0 && reason.trim().length > 0;

  return (
    <>
      <Dialog
        open={flagModalOpen}
        onClose={submitting ? () => {} : closeFlagModal}
        title="Flag & contain step"
        wide
        testId="flag-modal"
        footer={
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', width: '100%', gap: 8, flexWrap: 'wrap' }}>
            <button
              type="button"
              className="btn btn--text"
              style={{ color: 'var(--md-error)' }}
              disabled={!stepId.trim() || submitting}
              data-testid="flag-immediate-btn"
              onClick={() => {
                setImmediateMode(true);
                setShowConfirmReason(!reason.trim());
                setConfirmOpen(true);
              }}
            >
              <Icon name="bolt" size="sm" />
              Contain immediately
            </button>
            <div className="stack-row">
              <button type="button" className="btn btn--text" onClick={closeFlagModal} disabled={submitting}>
                Cancel
              </button>
              <button
                type="button"
                className="btn btn--danger"
                disabled={!preview || !canContain || submitting}
                data-testid="flag-contain-btn"
                onClick={() => {
                  setImmediateMode(false);
                  setShowConfirmReason(!reason.trim());
                  setConfirmOpen(true);
                }}
              >
                <Icon name="shield" size="sm" />
                Contain incident
              </button>
            </div>
          </div>
        }
      >
        <p style={{ marginTop: 0 }}>
          Run a read-only dry-run preview first to inspect the causal cone before quarantining steps and rows.
          Your verified operator identity is stamped automatically by the proxy.
        </p>

        <div className="stack-row" style={{ alignItems: 'flex-end', marginBottom: 16 }}>
          <div style={{ flex: 1, minWidth: 220 }}>
            <label className="field-label" htmlFor="flag-step-id">
              Step ID
            </label>
            <input
              id="flag-step-id"
              data-testid="flag-step-input"
              className="field-input mono"
              style={{ width: '100%' }}
              placeholder="Paste step UUID…"
              value={stepId}
              onChange={(e) => setStepId(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') void runPreview(stepId);
              }}
            />
          </div>
          <button
            type="button"
            className="btn btn--tonal"
            disabled={previewLoading || !stepId.trim()}
            data-testid="flag-preview-btn"
            onClick={() => void runPreview(stepId)}
          >
            <Icon name="visibility" size="sm" />
            {previewLoading ? 'Previewing…' : 'Run dry-run preview'}
          </button>
        </div>

        <div style={{ marginBottom: 18 }}>
          <label className="field-label" htmlFor="flag-reason">
            Reason (required to contain)
          </label>
          <input
            id="flag-reason"
            data-testid="flag-reason-input"
            className="field-input"
            style={{ width: '100%' }}
            placeholder="e.g. Compromised agent turn wrote invalid state"
            value={reason}
            onChange={(e) => setReason(e.target.value)}
          />
        </div>

        {previewError && <ErrorBanner message={previewError} />}

        {preview && (
          <div data-testid="flag-preview-results" className="stack-col">
            <div className="card-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(100px, 1fr))', gap: 10 }}>
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Steps in cone</div>
                <div className="kpi-value" style={{ fontSize: 22 }}>{formatNumber(preview.steps.length)}</div>
              </div>
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Restore / merge</div>
                <div className="kpi-value" style={{ fontSize: 22 }}>
                  {formatNumber(preview.summary.rows_to_restore + preview.summary.rows_to_merge)}
                </div>
              </div>
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Delete / reinsert</div>
                <div className="kpi-value" style={{ fontSize: 22 }}>
                  {formatNumber(preview.summary.inserts_to_delete + preview.summary.deletes_to_reinsert)}
                </div>
              </div>
              {((preview.summary.rows_to_reverse ?? 0) > 0 ||
                (preview.summary.rows_to_reconcile ?? 0) > 0) && (
                <div className="tonal-card" style={{ padding: 12 }}>
                  <div className="kpi-label">Reverse / reconcile</div>
                  <div className="kpi-value" style={{ fontSize: 22 }}>
                    {formatNumber(
                      (preview.summary.rows_to_reverse ?? 0) +
                        (preview.summary.rows_to_reconcile ?? 0),
                    )}
                  </div>
                </div>
              )}
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Reviews required</div>
                <div className="kpi-value" style={{ fontSize: 22, color: preview.summary.reviews_required > 0 ? 'var(--md-warning)' : undefined }}>
                  {formatNumber(preview.summary.reviews_required)}
                </div>
              </div>
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Cancel actions</div>
                <div className="kpi-value" style={{ fontSize: 22 }}>{formatNumber(preview.summary.actions_to_cancel)}</div>
              </div>
              <div className="tonal-card" style={{ padding: 12 }}>
                <div className="kpi-label">Compensate</div>
                <div className="kpi-value" style={{ fontSize: 22, color: preview.summary.actions_to_compensate > 0 ? 'var(--md-error)' : undefined }}>
                  {formatNumber(preview.summary.actions_to_compensate)}
                </div>
              </div>
            </div>

            {preview.rows.length > 0 && (
              <div>
                <div className="section-title" style={{ fontSize: 14 }}>
                  Planned row actions ({preview.rows.length})
                </div>
                <div className="table-wrap" style={{ maxHeight: 200, overflowY: 'auto' }}>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Table</th>
                        <th>Row key</th>
                        <th>Plan</th>
                        <th>Columns</th>
                      </tr>
                    </thead>
                    <tbody>
                      {preview.rows.map((r) => (
                        <tr key={`${r.table}:${r.row_key}`}>
                          <td className="mono">{r.table}</td>
                          <td className="mono">{formatRowKey(r.row_key)}</td>
                          <td>
                            <Badge tone={planActionTone(r.action)}>{r.action}</Badge>
                            {r.review_reason && (
                              <span className="muted" style={{ marginLeft: 6, fontSize: 11.5 }}>
                                {r.review_reason}
                              </span>
                            )}
                          </td>
                          <td className="mono" style={{ fontSize: 12 }}>
                            {r.conflict_columns?.length
                              ? `conflict: ${r.conflict_columns.join(', ')}`
                              : r.poison_columns?.join(', ') || '—'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            {preview.actions.length > 0 && (
              <div>
                <div className="section-title" style={{ fontSize: 14 }}>
                  Actions ({preview.actions.length})
                </div>
                <div className="table-wrap" style={{ maxHeight: 160, overflowY: 'auto' }}>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Action</th>
                        <th>Current</th>
                        <th>Planned</th>
                      </tr>
                    </thead>
                    <tbody>
                      {preview.actions.map((a) => (
                        <tr key={a.action_id}>
                          <td className="mono">{a.action_type}</td>
                          <td><Badge tone={actionStatusTone(a.current_status)}>{a.current_status}</Badge></td>
                          <td><Badge tone={actionStatusTone(a.planned_outcome)}>{a.planned_outcome}</Badge></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            {preview.handoffs.length > 0 && (
              <div>
                <div className="section-title" style={{ fontSize: 14 }}>
                  Handoffs ({preview.handoffs.length})
                </div>
                <div className="table-wrap" style={{ maxHeight: 140, overflowY: 'auto' }}>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>To agent</th>
                        <th>Current</th>
                        <th>Planned</th>
                      </tr>
                    </thead>
                    <tbody>
                      {preview.handoffs.map((h) => (
                        <tr key={h.handoff_id}>
                          <td className="mono">{h.to_agent}</td>
                          <td><Badge tone={handoffStatusTone(h.current_status)}>{h.current_status}</Badge></td>
                          <td><Badge tone={handoffStatusTone(h.planned_outcome)}>{h.planned_outcome}</Badge></td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        )}
      </Dialog>

      <ConfirmDialog
        open={confirmOpen}
        onClose={() => setConfirmOpen(false)}
        onConfirm={() => void handleContain()}
        title={immediateMode ? 'Contain immediately without preview?' : 'Confirm incident containment'}
        confirmLabel="Contain incident"
        destructive
        busy={submitting}
        confirmDisabled={!canContain}
        testId="flag-confirm-dialog"
        description={
          immediateMode
            ? `This skips inspecting the dry-run plan and immediately quarantines the causal cone starting at ${shortId(stepId)}.`
            : `This will quarantine ${preview?.steps.length ?? 0} step(s), ${preview?.rows.length ?? 0} affected row(s), cancel ${preview?.summary.actions_to_cancel ?? 0} pending action(s), and mark ${preview?.summary.actions_to_compensate ?? 0} sent action(s) for compensation.`
        }
      >
        {showConfirmReason && (
          <div>
            <label className="field-label" htmlFor="flag-confirm-reason">
              Reason (required)
            </label>
            <input
              id="flag-confirm-reason"
              className="field-input"
              style={{ width: '100%' }}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
              placeholder="Explain why this step is being contained"
            />
          </div>
        )}
      </ConfirmDialog>
    </>
  );
}
