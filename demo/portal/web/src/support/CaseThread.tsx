import { useState } from 'react';
import { ConfirmDialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import {
  dashboardIncidentUrl,
  dashboardStepUrl,
  formatRoleLabel,
  formatShortTime,
  formatUtc,
  portalApi,
} from './api';
import type { CaseDetail, DraftNote, PortalMe, WorkItemRecord } from './types';

interface CaseThreadProps {
  detail: CaseDetail;
  me: PortalMe | null;
  draft: DraftNote;
  onDraftChange: (next: DraftNote) => void;
  onMutated: (toastTitle?: string) => void;
  onError: (msg: string) => void;
  onBackMobile?: () => void;
  onToggleInspector?: () => void;
  inspectorButtonLabel?: string;
}

function formatFact(fact: string | Record<string, unknown>): string {
  if (typeof fact === 'string') return fact;
  if (typeof fact.label === 'string' && typeof fact.value === 'string') return `${fact.label}: ${fact.value}`;
  if (typeof fact.label === 'string') return fact.label;
  if (typeof fact.text === 'string') return fact.text;
  return JSON.stringify(fact);
}

function activeWorkBanner(
  controlState: string | undefined,
  workItems: WorkItemRecord[],
  incidentUrl: string | null,
): { icon: string; tone: 'primary' | 'warning' | 'error'; text: string; link?: string | null } | null {
  const cs = (controlState ?? '').toUpperCase();
  const active = workItems.find((w) => ['CLAIMED', 'COMMITTING', 'PAUSED', 'QUEUED'].includes(w.status.toUpperCase()));

  if (cs === 'QUARANTINED' || workItems.some((w) => w.status.toUpperCase() === 'QUARANTINED')) {
    return {
      icon: 'gpp_maybe',
      tone: 'error',
      text: 'Blocked by Retcon containment. Review or recover the incident before continuing.',
      link: incidentUrl,
    };
  }
  if (cs === 'TAKING_OVER') {
    return {
      icon: 'hourglass_top',
      tone: 'warning',
      text: 'Taking over… waiting for the in-flight agent turn to finish cleanly.',
    };
  }
  if (active) {
    const status = active.status.toUpperCase();
    const role = formatRoleLabel(active.role);
    if (status === 'PAUSED') {
      return {
        icon: 'pause_circle',
        tone: 'warning',
        text: `${role} · ${active.agent_id} is paused before commit — awaiting supervisor release.`,
      };
    }
    const stageVerb =
      (active.stage ?? '').toLowerCase() === 'thinking'
        ? 'is thinking…'
        : (active.stage ?? '').toLowerCase() === 'committing'
          ? 'is committing…'
          : status === 'QUEUED'
            ? 'is queued'
            : 'is reviewing this case…';
    return {
      icon: 'smart_toy',
      tone: 'primary',
      text: `${role} · ${active.agent_id} ${stageVerb}`,
    };
  }
  return null;
}

export function CaseThread({
  detail,
  me,
  draft,
  onDraftChange,
  onMutated,
  onError,
  onBackMobile,
  onToggleInspector,
  inspectorButtonLabel = 'Order details',
}: CaseThreadProps) {
  const [busyAction, setBusyAction] = useState<'takeover' | 'release' | 'note' | 'resolve' | null>(null);
  const [resolveOpen, setResolveOpen] = useState(false);
  const [resolutionText, setResolutionText] = useState('');

  const c = detail.case;
  const control = detail.control;
  const version = control?.version ?? c.version ?? 0;
  const controlState = (control?.control_state ?? c.control_state ?? '').toUpperCase();
  const assignedHuman = control?.assigned_human ?? c.assigned_human;
  const isHumanOwned = controlState === 'HUMAN_OWNED' || (c.owner_kind ?? '').toUpperCase() === 'HUMAN';
  const isTakingOver = controlState === 'TAKING_OVER';
  const isResolved = c.status.toUpperCase() === 'RESOLVED' || controlState === 'RESOLVED';

  const isQuarantined = Boolean(c.quarantined || detail.quarantine?.quarantined);
  const incidentId =
    c.incident_id ??
    detail.quarantine?.incident_id ??
    detail.quarantine?.incidents?.[0]?.incident_id;
  const latestStepId =
    c.step_id ??
    detail.quarantine?.incidents?.[0]?.flagged_step_id ??
    [...detail.work_items].reverse().find((w) => w.step_id)?.step_id ??
    [...detail.messages].reverse().find((m) => m.step_id)?.step_id;

  const dashUrl = me?.dashboard_url ?? '';
  const dbId = me?.database_id ?? 'support-portal';
  const incidentLink = dashboardIncidentUrl(dashUrl, dbId, incidentId);
  const retconLink = incidentLink ?? dashboardStepUrl(dashUrl, dbId, latestStepId);

  const banner = activeWorkBanner(controlState, detail.work_items, incidentLink);

  const ownerLabel = assignedHuman
    ? me && assignedHuman.toLowerCase() === me.email.toLowerCase()
      ? 'Owned by you'
      : `Human · ${assignedHuman.split('@')[0]}`
    : (c.owner_kind ?? '').toUpperCase() === 'AGENT' && c.owner_id
      ? `AI · ${c.owner_id}`
      : 'Unassigned';

  const handleTakeOver = async () => {
    setBusyAction('takeover');
    try {
      await portalApi.takeOverCase(c.ticket_id, version);
      onMutated('Case taken over');
    } catch (err: unknown) {
      onError(err instanceof Error ? err.message : 'Unable to take over case');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRelease = async () => {
    setBusyAction('release');
    try {
      await portalApi.releaseCase(c.ticket_id, version, false);
      onMutated('Case handed back');
    } catch (err: unknown) {
      onError(err instanceof Error ? err.message : 'Unable to hand back case');
    } finally {
      setBusyAction(null);
    }
  };

  const handleSendNote = async () => {
    const trimmed = draft.body.trim();
    if (!trimmed || busyAction) return;
    setBusyAction('note');
    try {
      await portalApi.addNote(c.ticket_id, {
        body: trimmed,
        visibility: draft.visibility,
        version,
      });
      onDraftChange({ ...draft, body: '' });
      onMutated(draft.visibility === 'internal' ? 'Internal note added' : 'Reply posted');
    } catch (err: unknown) {
      onError(err instanceof Error ? err.message : 'Unable to post note');
    } finally {
      setBusyAction(null);
    }
  };

  const handleResolve = async () => {
    setBusyAction('resolve');
    try {
      await portalApi.resolveCase(c.ticket_id, {
        resolution: resolutionText.trim() || 'Resolved by support staff.',
        version,
      });
      setResolutionText('');
      setResolveOpen(false);
      onMutated('Case resolved');
    } catch (err: unknown) {
      onError(err instanceof Error ? err.message : 'Unable to resolve case');
    } finally {
      setBusyAction(null);
    }
  };

  const customerDisplay = isQuarantined
    ? 'Restricted customer'
    : detail.customer?.name ?? c.customer_name ?? 'Customer';
  const tierDisplay = isQuarantined
    ? null
    : (detail.customer?.tier ?? c.customer_tier ?? '').toUpperCase() === 'VIP'
      ? 'VIP'
      : 'Standard';

  return (
    <section className="sp-thread" aria-label="Case conversation" data-testid="case-thread">
      {/* Header */}
      <header className="sp-thread-head">
        <div className="sp-thread-head-top">
          {onBackMobile && (
            <button type="button" className="btn btn--sm btn--subtle sp-btn-back-mobile" onClick={onBackMobile}>
              <Icon name="arrow_back" size="sm" />
              Inbox
            </button>
          )}
          <div className="sp-thread-identity">
            <span className="sp-thread-customer">{customerDisplay}</span>
            {isQuarantined ? (
              <span className="badge badge--error badge--dot">Restricted</span>
            ) : tierDisplay === 'VIP' ? (
              <span className="badge badge--warning">VIP</span>
            ) : null}
            <span className="mono sp-micro sp-muted">{c.ticket_id}</span>
          </div>
          {onToggleInspector && (
            <button type="button" className="btn btn--sm btn--outlined sp-btn-inspector-toggle" onClick={onToggleInspector}>
              <Icon name="receipt_long" size="sm" />
              {inspectorButtonLabel}
            </button>
          )}
        </div>

        <h2 className="sp-thread-subject" data-testid="thread-subject">
          {isQuarantined ? 'Restricted — under Retcon investigation' : c.subject}
        </h2>

        <div className="sp-thread-badges">
          <span className={`badge ${isResolved ? 'badge--success' : 'badge--secondary'}`}>
            {c.status.replace(/_/g, ' ').toLowerCase().replace(/^\w/, (ch) => ch.toUpperCase())}
          </span>
          {c.priority && (
            <span className={`badge ${c.priority.toUpperCase() === 'HIGH' || c.priority.toUpperCase() === 'URGENT' ? 'badge--error' : 'badge--neutral'}`}>
              {c.priority.toLowerCase().replace(/^\w/, (ch) => ch.toUpperCase())} priority
            </span>
          )}
          <span className="badge badge--neutral">{ownerLabel}</span>
          {incidentId && <span className="badge badge--error">Incident {incidentId.slice(0, 8)}</span>}
        </div>
      </header>

      {/* Case-level quarantine placeholder */}
      {isQuarantined && (
        <div className="sp-quarantine-banner" role="alert" data-testid="case-quarantine-banner">
          <Icon name="gpp_maybe" filled />
          <div className="sp-quarantine-text">
            <strong>Restricted — under Retcon investigation</strong>
            <span>Potentially poisoned case content is hidden until containment resolves.</span>
          </div>
          {incidentLink && (
            <a className="btn btn--sm btn--outlined" href={incidentLink} target="_blank" rel="noreferrer">
              Open in Retcon
              <Icon name="open_in_new" size="sm" />
            </a>
          )}
        </div>
      )}

      {/* Active work banner */}
      {banner && (
        <div className={`sp-work-banner sp-work-banner--${banner.tone}`} role="status">
          <Icon name={banner.icon} size="sm" filled={banner.tone !== 'primary'} />
          <span>{banner.text}</span>
          {banner.link && (
            <a className="sp-inline-link" href={banner.link} target="_blank" rel="noreferrer">
              Open in Retcon
            </a>
          )}
        </div>
      )}

      {/* Messages */}
      <div className="sp-messages" data-testid="thread-messages">
        {detail.messages.length === 0 ? (
          <div className="sp-empty-inline">
            <Icon name="chat_bubble_outline" />
            <span>No messages recorded yet.</span>
          </div>
        ) : (
          detail.messages.map((msg) => {
            const kind = (msg.author_kind ?? '').toUpperCase();
            const isInternal = (msg.visibility ?? '').toLowerCase() === 'internal';
            const msgIncUrl = dashboardIncidentUrl(dashUrl, dbId, msg.incident_id ?? incidentId);
            const msgStepUrl = dashboardStepUrl(dashUrl, dbId, msg.step_id);

            if (msg.quarantined) {
              return (
                <article
                  key={msg.message_id}
                  className="sp-msg sp-msg--quarantined"
                  data-testid={`msg-quarantined-${msg.message_id}`}
                >
                  <div className="sp-msg-q-inner">
                    <Icon name="shield" filled />
                    <div style={{ flex: 1 }}>
                      <div style={{ fontWeight: 500 }}>Restricted — under Retcon investigation</div>
                      <div className="sp-micro sp-muted">This message is quarantined and hidden from the support desk.</div>
                    </div>
                    {(msg.incident_id ?? incidentId) && (
                      <span className="badge badge--error">Incident</span>
                    )}
                    {(msgIncUrl ?? msgStepUrl) && (
                      <a
                        className="btn btn--sm btn--outlined"
                        href={(msgIncUrl ?? msgStepUrl)!}
                        target="_blank"
                        rel="noreferrer"
                      >
                        Open in Retcon
                      </a>
                    )}
                  </div>
                </article>
              );
            }

            const roleLabel =
              kind === 'CUSTOMER'
                ? 'Customer'
                : kind === 'AGENT'
                  ? 'AI assistant'
                  : kind === 'HUMAN'
                    ? 'Support staff'
                    : 'System';

            const author = msg.author_name || msg.author_id || roleLabel;
            const iconName =
              kind === 'CUSTOMER' ? 'person' : kind === 'AGENT' ? 'smart_toy' : kind === 'HUMAN' ? 'support_agent' : 'info';

            return (
              <article
                key={msg.message_id}
                className={`sp-msg sp-msg--${kind.toLowerCase()} ${isInternal ? 'sp-msg--internal' : ''}`}
                data-testid={`msg-${msg.message_id}`}
              >
                <div className="sp-msg-head">
                  <span className={`sp-avatar sp-avatar--${kind.toLowerCase()}`} aria-hidden="true">
                    <Icon name={iconName} size="sm" />
                  </span>
                  <span className="sp-msg-author">{author}</span>
                  <span className="badge badge--neutral">{roleLabel}</span>
                  {isInternal && <span className="badge badge--warning">Internal note</span>}
                  <span className="sp-msg-time sp-micro sp-muted tabular" title={formatUtc(msg.created_at)}>
                    {formatShortTime(msg.created_at)}
                  </span>
                </div>

                <div className="sp-msg-body">{msg.body}</div>

                {msg.cited_facts && msg.cited_facts.length > 0 && (
                  <div className="sp-fact-chips" aria-label="Cited facts">
                    {msg.cited_facts.map((fact, idx) => (
                      <span key={idx} className="sp-fact-chip">
                        <Icon name="verified" size="sm" />
                        <span>{formatFact(fact)}</span>
                      </span>
                    ))}
                  </div>
                )}

                {msgStepUrl && kind === 'AGENT' && (
                  <div className="sp-msg-foot">
                    <a className="sp-inline-link sp-micro" href={msgStepUrl} target="_blank" rel="noreferrer">
                      Open in Retcon
                      <Icon name="open_in_new" size="sm" />
                    </a>
                  </div>
                )}
              </article>
            );
          })
        )}
      </div>

      {/* Sticky action bar & composer */}
      <footer className="sp-composer">
        <div className="sp-action-row">
          <div className="sp-action-group">
            {isHumanOwned ? (
              <button
                type="button"
                className="btn btn--sm btn--outlined"
                disabled={busyAction !== null || isResolved}
                onClick={() => void handleRelease()}
                data-testid="btn-hand-back"
              >
                <Icon name="undo" size="sm" />
                {busyAction === 'release' ? 'Handing back…' : 'Hand back'}
              </button>
            ) : (
              <button
                type="button"
                className="btn btn--sm btn--tonal"
                disabled={busyAction !== null || isTakingOver || isResolved}
                onClick={() => void handleTakeOver()}
                data-testid="btn-take-over"
              >
                <Icon name="front_hand" size="sm" />
                {isTakingOver ? 'Taking over…' : busyAction === 'takeover' ? 'Taking over…' : 'Take over'}
              </button>
            )}
            <button
              type="button"
              className="btn btn--sm btn--outlined"
              disabled={busyAction !== null || isResolved}
              onClick={() => setResolveOpen(true)}
              data-testid="btn-resolve-case"
            >
              <Icon name="check_circle" size="sm" />
              Resolve case
            </button>
          </div>

          {retconLink && (
            <a
              className="btn btn--sm btn--text"
              href={retconLink}
              target="_blank"
              rel="noreferrer"
              data-testid="btn-open-retcon"
            >
              Open in Retcon
              <Icon name="open_in_new" size="sm" />
            </a>
          )}
        </div>

        <div className="sp-composer-box">
          <div className="sp-composer-mode" role="radiogroup" aria-label="Message visibility">
            <button
              type="button"
              role="radio"
              aria-checked={draft.visibility === 'thread'}
              className={`sp-seg-btn ${draft.visibility === 'thread' ? 'is-active' : ''}`}
              onClick={() => onDraftChange({ ...draft, visibility: 'thread' })}
            >
              Reply to thread
            </button>
            <button
              type="button"
              role="radio"
              aria-checked={draft.visibility === 'internal'}
              className={`sp-seg-btn ${draft.visibility === 'internal' ? 'is-active' : ''}`}
              onClick={() => onDraftChange({ ...draft, visibility: 'internal' })}
            >
              Internal note
            </button>
          </div>

          <textarea
            className="sp-composer-input"
            rows={2}
            placeholder={
              draft.visibility === 'internal'
                ? 'Write an internal note for support staff…'
                : 'Write a reply to this case…'
            }
            value={draft.body}
            onChange={(e) => onDraftChange({ ...draft, body: e.target.value })}
            onKeyDown={(e) => {
              if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
                e.preventDefault();
                void handleSendNote();
              }
            }}
            disabled={busyAction !== null}
            data-testid="note-composer-input"
          />

          <div className="sp-composer-foot">
            <span className="sp-micro sp-muted">Ctrl+Enter to send</span>
            <button
              type="button"
              className="btn btn--sm btn--filled"
              disabled={!draft.body.trim() || busyAction !== null}
              onClick={() => void handleSendNote()}
              data-testid="btn-add-note"
            >
              <Icon name="send" size="sm" />
              {busyAction === 'note' ? 'Posting…' : 'Add note'}
            </button>
          </div>
        </div>
      </footer>

      <ConfirmDialog
        open={resolveOpen}
        onClose={() => setResolveOpen(false)}
        onConfirm={() => void handleResolve()}
        title="Resolve case"
        description="Mark this ticket resolved and record an optional closing summary."
        confirmLabel="Resolve case"
        busy={busyAction === 'resolve'}
        testId="resolve-case-dialog"
      >
        <label className="sp-field">
          <span className="sp-field-label">Resolution summary</span>
          <textarea
            className="sp-textarea"
            rows={3}
            placeholder="e.g. Verified replacement shipment and issued partial refund."
            value={resolutionText}
            onChange={(e) => setResolutionText(e.target.value)}
          />
        </label>
      </ConfirmDialog>
    </section>
  );
}
