import { useMemo, useState } from 'react';
import { Icon } from '../components/Icon';
import { TravellingLensTabs } from '../glass/TravellingLensTabs';
import { formatCurrency, formatShortTime } from './api';
import { CaseThread } from './CaseThread';
import { OrderInspector } from './OrderInspector';
import { ProductArt } from './ProductArt';
import type {
  CaseDetail,
  CaseSummary,
  DeskOverview,
  DraftNote,
  PortalMe,
  QueueFilter,
} from './types';

interface InboxProps {
  me: PortalMe | null;
  overview: DeskOverview | null;
  cases: CaseSummary[];
  loadingCases: boolean;
  queue: QueueFilter;
  onQueueChange: (q: QueueFilter) => void;
  includeArchived: boolean;
  onIncludeArchivedChange: (v: boolean) => void;
  selectedCaseId: string | null;
  onSelectCase: (ticketId: string) => void;
  detail: CaseDetail | null;
  loadingDetail: boolean;
  drafts: Record<string, DraftNote>;
  onDraftChange: (ticketId: string, next: DraftNote) => void;
  nowMs: number;
  onMutated: (toastTitle?: string) => void;
  onError: (msg: string) => void;
  onNewCase: () => void;
}

const EMPTY_DRAFT: DraftNote = { body: '', visibility: 'thread' };

export function Inbox({
  me,
  overview,
  cases,
  loadingCases,
  queue,
  onQueueChange,
  includeArchived,
  onIncludeArchivedChange,
  selectedCaseId,
  onSelectCase,
  detail,
  loadingDetail,
  drafts,
  onDraftChange,
  nowMs,
  onMutated,
  onError,
  onNewCase,
}: InboxProps) {
  const [mobilePane, setMobilePane] = useState<'list' | 'thread'>('list');
  const [inspectorOpen, setInspectorOpen] = useState(false);

  const tabOptions = useMemo(
    () => [
      { value: 'all' as const, label: 'All', testId: 'queue-tab-all' },
      { value: 'needs-human' as const, label: 'Needs me', badge: overview?.counts?.needs_human, testId: 'queue-tab-needs-human' },
      { value: 'mine' as const, label: 'Mine', testId: 'queue-tab-mine' },
      { value: 'vip' as const, label: 'VIP', testId: 'queue-tab-vip' },
      { value: 'resolved' as const, label: 'Resolved', testId: 'queue-tab-resolved' },
    ],
    [overview?.counts?.needs_human],
  );

  const handleSelect = (ticketId: string) => {
    onSelectCase(ticketId);
    setMobilePane('thread');
  };

  const currentDraft = selectedCaseId ? (drafts[selectedCaseId] ?? EMPTY_DRAFT) : EMPTY_DRAFT;

  return (
    <div className={`sp-inbox-shell mobile-${mobilePane}`} data-testid="inbox-view">
      {/* Toolbar with TravellingLensTabs (Signature motion #1) */}
      <div className="sp-inbox-toolbar">
        <div className="sp-inbox-tabs-scroll">
          <TravellingLensTabs
            ariaLabel="Inbox queues"
            testId="inbox-queue-tabs"
            size="compact"
            value={queue}
            onChange={onQueueChange}
            options={tabOptions}
          />
        </div>
        <div className="sp-inbox-toolbar-right">
          <label className="sp-check-label">
            <input
              type="checkbox"
              checked={includeArchived}
              onChange={(e) => onIncludeArchivedChange(e.target.checked)}
              data-testid="toggle-archived"
            />
            <span>Include archived</span>
          </label>
          <span className="sp-micro sp-muted tabular" data-testid="inbox-count">
            {cases.length} {cases.length === 1 ? 'case' : 'cases'}
          </span>
        </div>
      </div>

      {/* Three-pane workspace (tonal, independent scrolls) */}
      <div className="sp-inbox-panes">
        {/* Pane 1: Case list */}
        <div className="sp-case-list" role="listbox" aria-label="Support cases" data-testid="case-list">
          {loadingCases && cases.length === 0 ? (
            <div className="sp-list-empty">
              <span className="sp-muted">Loading cases…</span>
            </div>
          ) : cases.length === 0 ? (
            <div className="sp-list-empty">
              <Icon name="inbox" size="lg" />
              <div style={{ fontWeight: 500 }}>No cases in this queue</div>
              <div className="sp-small sp-muted">Switch queues or open a new synthetic case.</div>
              <button type="button" className="btn btn--sm btn--tonal" onClick={onNewCase}>
                <Icon name="add" size="sm" />
                New case
              </button>
            </div>
          ) : (
            cases.map((item) => {
              const selected = item.ticket_id === selectedCaseId;
              const isVip = !item.quarantined && (item.customer_tier ?? '').toUpperCase() === 'VIP';
              const isAiActive =
                Boolean(item.active_work_id) &&
                ['CLAIMED', 'COMMITTING', 'AI_ACTIVE'].includes((item.control_state ?? '').toUpperCase());
              const needsHuman = item.queue === 'needs-human' || item.queue === 'needs_human';
              const hasDraft = Boolean(drafts[item.ticket_id]?.body.trim());

              return (
                <button
                  key={item.ticket_id}
                  type="button"
                  role="option"
                  aria-selected={selected}
                  className={`sp-case-row ${selected ? 'is-selected' : ''} ${item.quarantined ? 'is-quarantined' : ''}`}
                  onClick={() => handleSelect(item.ticket_id)}
                  data-testid={`case-row-${item.ticket_id}`}
                >
                  {item.primary_image_slug && !item.quarantined ? (
                    <ProductArt slug={item.primary_image_slug} size={36} />
                  ) : (
                    <span className={`sp-row-avatar ${item.quarantined ? 'is-error' : ''}`} aria-hidden="true">
                      <Icon name={item.quarantined ? 'gpp_maybe' : 'person'} size="sm" />
                    </span>
                  )}
                  <div className="sp-case-row-body">
                    <div className="sp-case-row-top">
                      <span className="sp-case-customer">
                        {item.quarantined ? 'Restricted case' : (item.customer_name ?? item.customer_id ?? 'Customer')}
                      </span>
                      <span className="sp-micro sp-muted tabular">{formatShortTime(item.updated_at)}</span>
                    </div>
                    <div className="sp-case-subject">
                      {item.quarantined ? 'Restricted — under Retcon investigation' : item.subject}
                    </div>
                    <div className="sp-case-meta">
                      {item.quarantined && <span className="badge badge--error badge--dot">Quarantined</span>}
                      {isVip && <span className="badge badge--warning">VIP</span>}
                      {!item.quarantined && needsHuman && (
                        <span className="badge badge--primary">Needs me</span>
                      )}
                      {isAiActive && !item.quarantined && (
                        <span className="badge badge--secondary badge--dot">AI working</span>
                      )}
                      {item.status.toUpperCase() === 'RESOLVED' && (
                        <span className="badge badge--success">Resolved</span>
                      )}
                      {item.archived && <span className="badge badge--neutral">Archived</span>}
                      {!item.quarantined && typeof item.order_amount_cents === 'number' && (
                        <span className="sp-micro sp-muted tabular" style={{ marginLeft: 'auto' }}>
                          {formatCurrency(item.order_amount_cents, item.order_currency)}
                        </span>
                      )}
                      {hasDraft && <span className="badge badge--warning">Draft</span>}
                    </div>
                  </div>
                </button>
              );
            })
          )}
        </div>

        {/* Pane 2: Case thread */}
        <div className="sp-thread-col">
          {!selectedCaseId ? (
            <div className="sp-list-empty" style={{ height: '100%' }}>
              <Icon name="forum" size="lg" />
              <div style={{ fontWeight: 500 }}>Select a case</div>
              <div className="sp-small sp-muted">Choose a conversation from the inbox to inspect its thread and order.</div>
            </div>
          ) : loadingDetail && (!detail || detail.case.ticket_id !== selectedCaseId) ? (
            <div className="sp-list-empty" style={{ height: '100%' }}>
              <span className="sp-muted">Loading conversation…</span>
            </div>
          ) : detail ? (
            <CaseThread
              detail={detail}
              me={me}
              draft={currentDraft}
              onDraftChange={(next) => onDraftChange(selectedCaseId, next)}
              onMutated={onMutated}
              onError={onError}
              onBackMobile={() => setMobilePane('list')}
              onToggleInspector={() => setInspectorOpen((v) => !v)}
              inspectorButtonLabel={inspectorOpen ? 'Hide order' : 'Order details'}
            />
          ) : (
            <div className="sp-list-empty" style={{ height: '100%' }}>
              <span className="sp-muted">Unable to display this case.</span>
            </div>
          )}
        </div>

        {/* Pane 3: Order inspector (always shown on wide desktop, drawer on medium/mobile) */}
        <div className={`sp-inspector-col ${inspectorOpen ? 'is-open' : ''}`}>
          {detail ? (
            <OrderInspector
              detail={detail}
              dashboardUrl={me?.dashboard_url ?? ''}
              databaseId={me?.database_id ?? 'support-portal'}
              nowMs={nowMs}
              onSelectCase={(id) => {
                handleSelect(id);
                setInspectorOpen(false);
              }}
              onCloseMobile={inspectorOpen ? () => setInspectorOpen(false) : undefined}
            />
          ) : (
            <div className="sp-inspector sp-inspector--empty">
              <span className="sp-small sp-muted">Order and refund details appear here.</span>
            </div>
          )}
        </div>
      </div>

      {inspectorOpen && (
        <div
          className="sp-inspector-scrim"
          role="presentation"
          onClick={() => setInspectorOpen(false)}
        />
      )}
    </div>
  );
}
