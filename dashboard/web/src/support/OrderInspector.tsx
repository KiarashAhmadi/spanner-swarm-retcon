import { Icon } from '../components/Icon';
import {
  dashboardIncidentUrl,
  dashboardStepUrl,
  formatCountdown,
  formatCurrency,
  formatRoleLabel,
  formatShortTime,
  formatUtc,
} from './api';
import { ProductArt } from './ProductArt';
import type { CaseDetail, RefundRecord } from './types';

interface OrderInspectorProps {
  detail: CaseDetail;
  dashboardUrl: string;
  databaseId: string;
  nowMs: number;
  onSelectCase: (ticketId: string) => void;
  onCloseMobile?: () => void;
}

function refundStatusMeta(r: RefundRecord, nowMs: number): {
  label: string;
  tone: 'neutral' | 'primary' | 'secondary' | 'success' | 'warning' | 'error';
  countdown?: string;
} {
  const actionStatus = (r.action_status ?? r.status ?? '').toUpperCase();
  const compStatus = (r.compensation_status ?? '').toUpperCase();
  const hasCompReceipt = r.receipts?.some((rc) => rc.kind === 'compensation' && rc.delivery_count > 0);

  if (r.compensation_sent_at || hasCompReceipt || compStatus === 'SENT' || compStatus === 'DELIVERED') {
    return { label: 'Compensation delivered', tone: 'secondary' };
  }
  if (compStatus === 'REQUIRED' || compStatus === 'PENDING') {
    return { label: 'Compensation required', tone: 'error' };
  }
  switch (actionStatus) {
    case 'COMPENSATION_DELIVERED':
      return { label: 'Compensation delivered', tone: 'secondary' };
    case 'COMPENSATION_REQUIRED':
      return { label: 'Compensation required', tone: 'error' };
    case 'CANCELLED':
      return { label: 'Cancelled', tone: 'neutral' };
    case 'SENT':
      return { label: 'Sent', tone: 'success' };
    case 'PENDING':
    case 'HELD': {
      if (r.hold_until && Date.parse(r.hold_until) > nowMs) {
        return { label: 'Held', tone: 'warning', countdown: formatCountdown(r.hold_until, nowMs) };
      }
      return { label: 'Held', tone: 'warning' };
    }
    case 'SENDING':
      return { label: 'Sending', tone: 'warning' };
    default:
      return { label: 'Requested', tone: 'primary' };
  }
}

function workTone(status: string): 'neutral' | 'primary' | 'secondary' | 'success' | 'warning' | 'error' {
  switch (status.toUpperCase()) {
    case 'COMPLETED':
      return 'success';
    case 'CLAIMED':
    case 'COMMITTING':
    case 'RUNNING':
      return 'primary';
    case 'QUEUED':
      return 'secondary';
    case 'PAUSED':
    case 'THROTTLED':
      return 'warning';
    case 'QUARANTINED':
    case 'FAILED':
      return 'error';
    default:
      return 'neutral';
  }
}

export function OrderInspector({
  detail,
  dashboardUrl,
  databaseId,
  nowMs,
  onSelectCase,
  onCloseMobile,
}: OrderInspectorProps) {
  const { customer, order, items, shipment_events, refunds, related_cases, work_items } = detail;
  const isQuarantined = Boolean(detail.case.quarantined || detail.quarantine?.quarantined || customer?.quarantined);
  const incidentId = detail.case.incident_id ?? detail.quarantine?.incident_id ?? customer?.incident_id;
  const incUrl = dashboardIncidentUrl(dashboardUrl, databaseId, incidentId);
  const currency = order?.currency ?? 'USD';

  return (
    <aside className="sp-inspector" aria-label="Order and customer details" data-testid="order-inspector">
      {onCloseMobile && (
        <div className="sp-inspector-mobile-head">
          <span className="sp-section-title">Order details</span>
          <button type="button" className="btn btn--icon btn--sm btn--subtle" onClick={onCloseMobile} aria-label="Close inspector">
            <Icon name="close" size="sm" />
          </button>
        </div>
      )}

      {/* Customer profile */}
      <section className="sp-insp-card">
        <div className="sp-insp-head">
          <h3 className="sp-section-title">Customer</h3>
          {isQuarantined ? (
            <span className="badge badge--error badge--dot">Restricted</span>
          ) : (
            <span className={`badge ${(customer?.tier ?? '').toUpperCase() === 'VIP' ? 'badge--warning' : 'badge--neutral'}`}>
              {customer?.tier ? (customer.tier.toUpperCase() === 'VIP' ? 'VIP' : 'Standard') : 'Standard'}
            </span>
          )}
        </div>
        {isQuarantined ? (
          <p className="sp-muted sp-small">
            Profile attributes are masked while Retcon investigates this case.
            {incUrl && (
              <>
                {' '}
                <a href={incUrl} target="_blank" rel="noreferrer">
                  Open incident
                </a>
              </>
            )}
          </p>
        ) : (
          <>
            <div className="sp-insp-primary">{customer?.name ?? detail.case.customer_name ?? 'Unknown customer'}</div>
            {customer?.email && <div className="sp-muted sp-small">{customer.email}</div>}
            {customer?.customer_id && <div className="mono sp-micro sp-muted">{customer.customer_id}</div>}
            {customer?.notes && <p className="sp-insp-note">{customer.notes}</p>}
          </>
        )}
      </section>

      {/* Order summary */}
      {order ? (
        <section className="sp-insp-card">
          <div className="sp-insp-head">
            <h3 className="sp-section-title">Order</h3>
            <span className="badge badge--neutral">{order.status.replace(/_/g, ' ').toLowerCase().replace(/^\w/, (c) => c.toUpperCase())}</span>
          </div>
          <div className="sp-order-top">
            <span className="mono sp-small">{order.order_id}</span>
            <strong className="tabular sp-order-total">{formatCurrency(order.amount_cents, currency)}</strong>
          </div>
          <dl className="sp-kv">
            {order.discount_pct ? (
              <>
                <dt>Discount</dt>
                <dd className="tabular">{order.discount_pct}%</dd>
              </>
            ) : null}
            <dt>Ordered</dt>
            <dd title={formatUtc(order.ordered_at)}>{formatShortTime(order.ordered_at)}</dd>
            {order.delivered_at && (
              <>
                <dt>Delivered</dt>
                <dd title={formatUtc(order.delivered_at)}>{formatShortTime(order.delivered_at)}</dd>
              </>
            )}
            {order.carrier && (
              <>
                <dt>Carrier</dt>
                <dd>{order.carrier}</dd>
              </>
            )}
            {order.tracking_number && (
              <>
                <dt>Tracking</dt>
                <dd className="mono sp-micro">{order.tracking_number}</dd>
              </>
            )}
          </dl>
        </section>
      ) : (
        <section className="sp-insp-card">
          <h3 className="sp-section-title">Order</h3>
          <p className="sp-muted sp-small">No order linked to this case.</p>
        </section>
      )}

      {/* Line items */}
      {items.length > 0 && (
        <section className="sp-insp-card">
          <h3 className="sp-section-title">Items ({items.length})</h3>
          <ul className="sp-item-list">
            {items.map((item) => (
              <li key={item.item_id} className="sp-item-row">
                <ProductArt slug={item.image_slug} size={42} label={item.title} />
                <div className="sp-item-meta">
                  <div className="sp-item-title">{item.title}</div>
                  <div className="sp-micro sp-muted">
                    {[item.variant, item.sku].filter(Boolean).join(' · ')}
                  </div>
                </div>
                <div className="sp-item-price tabular">
                  <div>{formatCurrency(item.unit_price_cents * item.quantity, item.currency ?? currency)}</div>
                  <div className="sp-micro sp-muted">Qty {item.quantity}</div>
                </div>
              </li>
            ))}
          </ul>
        </section>
      )}

      {/* Shipment timeline */}
      {shipment_events.length > 0 && (
        <section className="sp-insp-card">
          <h3 className="sp-section-title">Shipment timeline</h3>
          <ol className="sp-timeline">
            {shipment_events.map((ev, idx) => (
              <li key={ev.event_id} className={`sp-tl-item ${idx === shipment_events.length - 1 ? 'is-latest' : ''}`}>
                <span className="sp-tl-dot" aria-hidden="true" />
                <div className="sp-tl-body">
                  <div className="sp-tl-head">
                    <span className="sp-tl-status">
                      {ev.status.replace(/_/g, ' ').toLowerCase().replace(/^\w/, (c) => c.toUpperCase())}
                    </span>
                    <span className="sp-micro sp-muted tabular" title={formatUtc(ev.occurred_at)}>
                      {formatShortTime(ev.occurred_at)}
                    </span>
                  </div>
                  {(ev.location || ev.summary) && (
                    <div className="sp-micro sp-muted">{[ev.location, ev.summary].filter(Boolean).join(' · ')}</div>
                  )}
                </div>
              </li>
            ))}
          </ol>
        </section>
      )}

      {/* Sandbox refunds & receipts */}
      <section className="sp-insp-card" data-testid="inspector-refunds">
        <h3 className="sp-section-title">Sandbox refunds &amp; receipts</h3>
        <p className="sp-escrow-note">
          <Icon name="info" size="sm" />
          <span>Undo cancels held refunds, and does not reverse already-sent money — a compensation is dispatched instead.</span>
        </p>
        {refunds.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No refunds requested on this order.</p>
        ) : (
          <ul className="sp-refund-list">
            {refunds.map((r) => {
              const meta = refundStatusMeta(r, nowMs);
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, r.step_id);
              return (
                <li key={r.refund_id} className="sp-refund-row">
                  <div className="sp-refund-top">
                    <strong className="tabular">{formatCurrency(r.amount_cents, currency)}</strong>
                    <span className={`badge badge--${meta.tone} badge--dot`}>
                      {meta.label}
                      {meta.countdown ? ` · ${meta.countdown}` : ''}
                    </span>
                  </div>
                  <div className="sp-refund-sub mono sp-micro sp-muted">
                    <span>{r.action_id ?? r.refund_id}</span>
                    {typeof r.delivery_count === 'number' && r.delivery_count > 0 && (
                      <span className="tabular">Delivered {r.delivery_count}×</span>
                    )}
                  </div>
                  {stepUrl && (
                    <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                      Open step in Retcon
                      <Icon name="open_in_new" size="sm" />
                    </a>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </section>

      {/* Related cases */}
      {related_cases.length > 0 && (
        <section className="sp-insp-card">
          <h3 className="sp-section-title">Related cases</h3>
          <ul className="sp-related-list">
            {related_cases.map((rc) => (
              <li key={rc.ticket_id}>
                <button
                  type="button"
                  className="sp-related-btn"
                  onClick={() => onSelectCase(rc.ticket_id)}
                >
                  <span className="sp-related-subj">
                    {rc.quarantined ? 'Restricted — under Retcon investigation' : rc.subject}
                  </span>
                  <span className="sp-micro sp-muted mono">{rc.ticket_id}</span>
                </button>
              </li>
            ))}
          </ul>
        </section>
      )}

      {/* Work items trace */}
      <section className="sp-insp-card">
        <h3 className="sp-section-title">Work items ({work_items.length})</h3>
        {work_items.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No automated work items recorded.</p>
        ) : (
          <ul className="sp-work-list">
            {work_items.map((wi) => {
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, wi.step_id);
              return (
                <li key={wi.work_id} className="sp-work-row">
                  <div className="sp-work-top">
                    <span className="sp-small" style={{ fontWeight: 500 }}>{formatRoleLabel(wi.role)}</span>
                    <span className={`badge badge--${workTone(wi.status)}`}>
                      {(wi.stage ?? wi.status).toLowerCase().replace(/_/g, ' ')}
                    </span>
                  </div>
                  <div className="sp-work-sub mono sp-micro sp-muted">
                    <span>{wi.agent_id}</span>
                    {stepUrl && (
                      <a href={stepUrl} target="_blank" rel="noreferrer" className="sp-inline-link">
                        Open in Retcon
                      </a>
                    )}
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </section>
    </aside>
  );
}
