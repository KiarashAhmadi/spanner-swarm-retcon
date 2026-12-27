import { useState } from 'react';
import { api, ApiError } from '../api/client';
import type { ActionRecord, ApprovalDecision } from '../api/types';
import { formatPrettyJson, formatTimestamp, shortId } from '../utils/format';
import { ConfirmDialog } from './Dialog';
import { useToast } from './Toast';

export interface PendingActionApproval {
  action: ActionRecord;
  decision: ApprovalDecision;
}

export function ActionApprovalDialog({
  pending,
  onClose,
  onCompleted,
}: {
  pending: PendingActionApproval | null;
  onClose: () => void;
  onCompleted: (updated: ActionRecord) => void;
}) {
  const { push } = useToast();
  const [busy, setBusy] = useState(false);

  const handleConfirm = async () => {
    if (!pending) return;
    setBusy(true);
    try {
      const updated = await api.decideActionApproval(pending.action.action_id, {
        decision: pending.decision,
      });
      push({
        kind: 'success',
        title: pending.decision === 'approve' ? 'Action approved' : 'Action rejected',
        description:
          pending.decision === 'approve'
            ? `${pending.action.action_type} (${shortId(pending.action.action_id)}) approved${updated.approved_by ? ` by ${updated.approved_by}` : ''} and enqueued for dispatch.`
            : `${pending.action.action_type} (${shortId(pending.action.action_id)}) rejected and cancelled.`,
      });
      onCompleted(updated);
      onClose();
    } catch (err) {
      push({
        kind: 'error',
        title: `Failed to ${pending.decision} action`,
        description: err instanceof ApiError ? err.message : String(err),
      });
    } finally {
      setBusy(false);
    }
  };

  const isApprove = pending?.decision === 'approve';

  return (
    <ConfirmDialog
      open={Boolean(pending)}
      onClose={busy ? () => {} : onClose}
      onConfirm={() => void handleConfirm()}
      title={isApprove ? 'Approve gated action?' : 'Reject gated action?'}
      confirmLabel={isApprove ? 'Approve action' : 'Reject action'}
      destructive={!isApprove}
      busy={busy}
      testId="action-approval-dialog"
      description={
        pending
          ? isApprove
            ? `Marks ${pending.action.action_type} (${shortId(pending.action.action_id)}) APPROVED and enqueues it for dispatch once its hold window elapses. Your verified operator email is stamped as decided_by by the proxy.`
            : `Rejects ${pending.action.action_type} (${shortId(pending.action.action_id)}) and sets its status to CANCELLED so it will never leave escrow. Your verified operator email is stamped as decided_by by the proxy.`
          : ''
      }
    >
      {pending && (
        <div className="stack-col" style={{ marginTop: 10, gap: 10 }}>
          <div className="meta-grid" style={{ gap: 10 }}>
            <div>
              <div className="meta-item-label">Action ID</div>
              <div className="meta-item-value mono">{pending.action.action_id}</div>
            </div>
            <div>
              <div className="meta-item-label">Action type</div>
              <div className="meta-item-value mono">{pending.action.action_type}</div>
            </div>
            <div>
              <div className="meta-item-label">Step ID</div>
              <div className="meta-item-value mono">{shortId(pending.action.step_id)}</div>
            </div>
            <div>
              <div className="meta-item-label">Hold until</div>
              <div className="meta-item-value mono">{formatTimestamp(pending.action.hold_until)}</div>
            </div>
          </div>
          {pending.action.payload !== undefined && (
            <div>
              <div className="meta-item-label">Payload</div>
              <pre className="code-block" style={{ maxHeight: 160 }}>
                {formatPrettyJson(pending.action.payload)}
              </pre>
            </div>
          )}
        </div>
      )}
    </ConfirmDialog>
  );
}
