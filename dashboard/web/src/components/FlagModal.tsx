import { useEffect, useRef, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { PreviewResult, StepSummary } from '../api/types';
import { useApp } from '../context/AppContext';
import { formatRelative } from '../utils/format';
import { kindLabel, plural, stepName, turnLabel } from '../utils/labels';
import { ConfirmDialog, Dialog } from './Dialog';
import { Icon } from './Icon';
import { ImpactDetails, RepairOutcomes } from './ImpactSummary';
import { ErrorBanner } from './Primitives';
import { StepPicker } from './StepPicker';
import { useToast } from './Toast';

/**
 * Flag a bad step:
 * 1. Pick the step (skipped when opened from a step).
 * 2. See what it affected (POST /api/preview, read-only, I12).
 * 3. Give a reason and contain (POST /api/incidents; the proxy stamps flagged_by).
 * "Contain without preview" covers a slow or failed preview and always asks for confirmation.
 */
export function FlagModal() {
  const { flagModalOpen, flagModalStepId, closeFlagModal, triggerRefresh } = useApp();
  const { push } = useToast();
  const navigate = useNavigate();

  const [stepId, setStepId] = useState('');
  const [step, setStep] = useState<StepSummary | null>(null);
  const [reason, setReason] = useState('');
  const [preview, setPreview] = useState<PreviewResult | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const latest = useRef('');

  const selectStep = (id: string) => {
    const target = id.trim();
    latest.current = target;
    setStepId(target);
    setStep(null);
    setPreview(null);
    setPreviewError(null);
    setPreviewLoading(Boolean(target));
    if (!target) return;
    // Ignore answers for a step the operator has already moved away from.
    const current = () => latest.current === target;
    api
      .getStep(target)
      .then((d) => current() && setStep(d.step))
      .catch(() => {});
    api
      .previewStep(target)
      .then((p) => current() && setPreview(p))
      .catch((err) => current() && setPreviewError(err instanceof ApiError ? err.message : String(err)))
      .finally(() => current() && setPreviewLoading(false));
  };

  useEffect(() => {
    if (!flagModalOpen) {
      latest.current = '';
      return;
    }
    setReason('');
    setConfirmOpen(false);
    selectStep(flagModalStepId ?? '');
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [flagModalOpen, flagModalStepId]);

  const handleContain = async () => {
    if (!stepId || !reason.trim()) return;
    setSubmitting(true);
    try {
      const inc = await api.createIncident({ step_id: stepId, reason: reason.trim() });
      push({
        kind: 'success',
        title: inc.phase === 'CONTAINED' ? 'Contained' : 'Containing now',
        description: `${plural(inc.steps, 'step')} quarantined. Next, repair the affected rows.`,
      });
      setConfirmOpen(false);
      closeFlagModal();
      triggerRefresh();
      navigate(`/incidents/${encodeURIComponent(inc.incident_id)}`);
    } catch (err) {
      push({
        kind: 'error',
        title: 'Could not contain this step',
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setSubmitting(false);
    }
  };

  const hasReason = reason.trim().length > 0;
  const cancelledHandoffs =
    preview?.handoffs.filter((h) => h.current_status === 'QUEUED' && h.planned_outcome !== 'QUEUED').length ?? 0;

  const reasonField = (id: string) => (
    <div>
      <label className="field-label" htmlFor={id}>
        What went wrong? <span className="muted">(required, shown on the incident)</span>
      </label>
      <input
        id={id}
        data-testid="flag-reason-input"
        className="field-input"
        style={{ width: '100%' }}
        placeholder="e.g. Agent upgraded the customer based on an unverified email"
        value={reason}
        onChange={(e) => setReason(e.target.value)}
      />
    </div>
  );

  return (
    <>
      <Dialog
        open={flagModalOpen}
        onClose={submitting ? () => {} : closeFlagModal}
        title={stepId ? 'What this step affected' : 'Which step went wrong?'}
        wide
        testId="flag-modal"
        footer={
          <>
            {stepId && !preview && (
              <button
                type="button"
                className="btn btn--text"
                style={{ color: 'var(--md-error)', marginRight: 'auto' }}
                disabled={submitting}
                data-testid="flag-immediate-btn"
                onClick={() => setConfirmOpen(true)}
              >
                <Icon name="bolt" size="sm" />
                Contain without preview
              </button>
            )}
            <button type="button" className="btn btn--text" onClick={closeFlagModal} disabled={submitting}>
              Cancel
            </button>
            {stepId && (
              <button
                type="button"
                className="btn btn--danger"
                disabled={!preview || !hasReason || submitting}
                title={preview && !hasReason ? 'Say what went wrong first' : undefined}
                data-testid="flag-contain-btn"
                onClick={() => setConfirmOpen(true)}
              >
                <Icon name="shield" size="sm" />
                Contain
              </button>
            )}
          </>
        }
      >
        {!stepId ? (
          <>
            <p style={{ marginTop: 0 }}>
              A step is one saved turn by an agent or a person. Pick the one that made the mistake to see
              everything it affected. Nothing changes yet.
            </p>
            <StepPicker onPick={selectStep} />
          </>
        ) : (
          <div className="stack-col" style={{ gap: 16 }}>
            <div className="picked-step">
              <div style={{ minWidth: 0 }}>
                <div className="picker-title">{step ? stepName(step) : 'Step'}</div>
                <div className="muted picker-sub">
                  {step
                    ? [kindLabel(step.kind), turnLabel(step), formatRelative(step.commit_ts)].filter(Boolean).join(' · ')
                    : stepId}
                </div>
              </div>
              <button
                type="button"
                className="btn btn--sm btn--text"
                onClick={() => selectStep('')}
                disabled={submitting}
                data-testid="flag-change-step"
              >
                Change step
              </button>
            </div>

            {step?.status === 'QUARANTINED' && step.incident_id && (
              <div className="alert-panel alert-panel--warning note">
                This step is already quarantined.{' '}
                <Link to={`/incidents/${encodeURIComponent(step.incident_id)}`} onClick={closeFlagModal}>
                  Open its incident
                </Link>
              </div>
            )}

            {previewLoading && <p className="muted" style={{ margin: 0 }}>Finding everything that depended on this step…</p>}
            {previewError && <ErrorBanner message={previewError} onRetry={() => selectStep(stepId)} />}

            {preview && (
              <div data-testid="flag-preview-results" className="stack-col" style={{ gap: 14 }}>
                <div className="impact-card">
                  <h3>If you contain it now</h3>
                  <p>
                    <strong>{plural(preview.steps.length, 'step')}</strong> and{' '}
                    <strong>{plural(preview.rows.length, 'row')}</strong> are quarantined, so agents can’t build on
                    them
                    {cancelledHandoffs > 0 && (
                      <>
                        , and <strong>{plural(cancelledHandoffs, 'waiting handoff')}</strong>{' '}
                        {cancelledHandoffs === 1 ? 'is' : 'are'} cancelled
                      </>
                    )}
                    . No data is repaired yet.
                  </p>
                </div>
                <div className="impact-card">
                  <h3>When you repair it later</h3>
                  <RepairOutcomes preview={preview} />
                </div>
                <ImpactDetails preview={preview} />
              </div>
            )}

            {preview && reasonField('flag-reason')}
          </div>
        )}
      </Dialog>

      <ConfirmDialog
        open={confirmOpen}
        onClose={() => setConfirmOpen(false)}
        onConfirm={() => void handleContain()}
        title={preview ? 'Contain this step?' : 'Contain without seeing the impact?'}
        confirmLabel="Contain"
        destructive
        busy={submitting}
        confirmDisabled={!hasReason}
        testId="flag-confirm-dialog"
        description={
          preview
            ? `Quarantines ${plural(preview.steps.length, 'step')} and ${plural(preview.rows.length, 'row')}. They stay quarantined until you repair the incident.`
            : 'Quarantines this step and everything that depended on it right away. Use this when waiting would spread the damage.'
        }
      >
        {!preview && reasonField('flag-confirm-reason')}
      </ConfirmDialog>
    </>
  );
}
