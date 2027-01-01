import { Icon } from '../components/Icon';
import {
  dashboardIncidentUrl,
  dashboardStepUrl,
  formatCurrency,
  formatRoleLabel,
  formatShortTime,
  formatUtc,
} from './api';
import { ProductArt } from './ProductArt';
import type {
  CaseDetail,
  FulfillmentRecord,
  LoyaltyEntry,
  PaymentRecord,
  RefundRecord,
} from './types';

type BadgeTone = 'neutral' | 'primary' | 'secondary' | 'success' | 'warning' | 'error';

interface StatusMeta {
  label: string;
  tone: BadgeTone;
}

interface OrderInspectorProps {
  detail: CaseDetail;
  dashboardUrl: string;
  databaseId: string;
  onSelectCase: (ticketId: string) => void;
  onCloseMobile?: () => void;
}

function refundStatusMeta(r: RefundRecord): StatusMeta {
  if (r.quarantined) {
    return { label: 'Under review (quarantined)', tone: 'error' };
  }
  switch ((r.status ?? '').toUpperCase()) {
    case 'APPROVED':
      return { label: 'Recorded (approved)', tone: 'success' };
    case 'PENDING_REVIEW':
    case 'PENDING':
    case 'REVIEW':
      return { label: 'Pending review', tone: 'warning' };
    case 'CANCELLED':
    case 'CANCELED':
      return { label: 'Cancelled', tone: 'neutral' };
    case 'DENIED':
      return { label: 'Denied', tone: 'error' };
    case 'REJECTED':
      return { label: 'Rejected', tone: 'error' };
    case 'FAILED':
      return { label: 'Failed', tone: 'error' };
    case 'REQUESTED':
      return { label: 'Requested', tone: 'primary' };
    default:
      return { label: 'Recorded', tone: 'neutral' };
  }
}

function titleizeEnum(raw: string | null | undefined, fallback: string): string {
  const s = (raw ?? '').trim();
  if (!s) return fallback;
  return s.replace(/_/g, ' ').toLowerCase().replace(/^\w/, (c) => c.toUpperCase());
}

function formatPaymentKind(kind: string | null): string {
  switch ((kind ?? '').toUpperCase()) {
    case 'CHARGE':
      return 'Charge';
    case 'AUTH_HOLD':
      return 'Auth hold';
    default:
      return titleizeEnum(kind, 'Payment');
  }
}

function paymentStatusMeta(p: PaymentRecord): StatusMeta {
  if (p.quarantined) {
    return { label: 'Under review (quarantined)', tone: 'error' };
  }
  switch ((p.status ?? '').toUpperCase()) {
    case 'CAPTURED':
      return { label: 'CAPTURED', tone: 'success' };
    case 'PENDING':
      return { label: 'PENDING', tone: 'warning' };
    case 'VOIDED':
      return { label: 'VOIDED', tone: 'neutral' };
    default:
      return { label: (p.status ?? '').toUpperCase() || 'RECORDED', tone: 'neutral' };
  }
}

function formatFulfillmentKind(kind: string | null): string {
  switch ((kind ?? '').toUpperCase()) {
    case 'REPLACEMENT':
      return 'Replacement';
    case 'RETURN_LABEL':
      return 'Return label';
    case 'EXCHANGE':
      return 'Exchange';
    default:
      return titleizeEnum(kind, 'Fulfillment');
  }
}

function fulfillmentStatusMeta(f: FulfillmentRecord): StatusMeta {
  if (f.quarantined) {
    return { label: 'Under review (quarantined)', tone: 'error' };
  }
  switch ((f.status ?? '').toUpperCase()) {
    case 'CREATED':
      return { label: 'Created', tone: 'primary' };
    case 'SHIPPED':
    case 'DELIVERED':
    case 'COMPLETED':
      return { label: titleizeEnum(f.status, 'Completed'), tone: 'success' };
    case 'CANCELLED':
    case 'CANCELED':
      return { label: 'Cancelled', tone: 'neutral' };
    case 'FAILED':
      return { label: 'Failed', tone: 'error' };
    default:
      return { label: titleizeEnum(f.status, 'Recorded'), tone: 'neutral' };
  }
}

function loyaltyKindMeta(entry: LoyaltyEntry): StatusMeta {
  if (entry.quarantined) {
    return { label: 'Under review (quarantined)', tone: 'error' };
  }
  switch ((entry.kind ?? '').toUpperCase()) {
    case 'EARN':
      return { label: 'Earn', tone: 'success' };
    case 'ADJUST':
      return { label: 'Adjust', tone: 'secondary' };
    default:
      return { label: titleizeEnum(entry.kind, 'Entry'), tone: 'neutral' };
  }
}

function formatSignedPoints(points: number): string {
  const sign = points > 0 ? '+' : '';
  return `${sign}${points.toLocaleString('en-US')} pts`;
}

function workTone(status: string): BadgeTone {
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
  onSelectCase,
  onCloseMobile,
}: OrderInspectorProps) {
  const { customer, order, items, shipment_events, refunds, related_cases, work_items } = detail;
  const payments = detail.payments ?? [];
  const fulfillments = detail.fulfillments ?? [];
  const loyaltyEntries = detail.loyalty_entries ?? [];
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
                  {item.packed_quantity != null && item.packed_quantity < item.quantity && (
                    <div className="sp-item-tags">
                      <span
                        className="badge badge--warning"
                        data-testid={`item-packing-badge-${item.item_id}`}
                      >
                        {item.packed_quantity > 0
                          ? `Packed ${item.packed_quantity}/${item.quantity}`
                          : 'Not packed'}
                      </span>
                    </div>
                  )}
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

      {/* Refund records */}
      <section className="sp-insp-card" data-testid="inspector-refunds">
        <h3 className="sp-section-title">Refund records</h3>
        <p className="sp-muted sp-micro" style={{ margin: 0, lineHeight: 1.38 }}>
          Tracked refund decisions in Spanner. Retcon repairs database records; external payments are handled separately.
        </p>
        {refunds.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No refund records on this order.</p>
        ) : (
          <ul className="sp-refund-list">
            {refunds.map((r) => {
              const meta = refundStatusMeta(r);
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, r.step_id);
              const refundIncUrl = dashboardIncidentUrl(dashboardUrl, databaseId, r.incident_id);
              return (
                <li
                  key={r.refund_id}
                  className="sp-refund-row"
                  data-testid={r.quarantined ? `refund-quarantined-${r.refund_id}` : `refund-row-${r.refund_id}`}
                >
                  <div className="sp-refund-top">
                    {r.quarantined ? (
                      <span className="sp-small sp-muted">Restricted refund record</span>
                    ) : (
                      <strong className="tabular">{formatCurrency(r.amount_cents, currency)}</strong>
                    )}
                    <span className={`badge badge--${meta.tone} badge--dot`}>{meta.label}</span>
                  </div>
                  <div className="sp-refund-sub mono sp-micro sp-muted">
                    <span>{r.refund_id}</span>
                  </div>
                  {r.quarantined ? (
                    refundIncUrl && (
                      <a className="sp-inline-link sp-micro" href={refundIncUrl} target="_blank" rel="noreferrer">
                        Open incident
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  ) : (
                    stepUrl && (
                      <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                        Open step in Retcon
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </section>

      {/* Payments */}
      <section className="sp-insp-card" data-testid="inspector-payments">
        <h3 className="sp-section-title">Payments</h3>
        {payments.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No payment records on this order.</p>
        ) : (
          <ul className="sp-refund-list">
            {payments.map((p) => {
              const meta = paymentStatusMeta(p);
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, p.step_id);
              const paymentIncUrl = dashboardIncidentUrl(dashboardUrl, databaseId, p.incident_id);
              return (
                <li
                  key={p.payment_id}
                  className="sp-refund-row"
                  data-testid={p.quarantined ? `payment-quarantined-${p.payment_id}` : `payment-row-${p.payment_id}`}
                >
                  <div className="sp-refund-top">
                    {p.quarantined ? (
                      <span className="sp-small sp-muted">Restricted payment record</span>
                    ) : (
                      <span className="sp-record-lead">
                        <strong className="tabular">{formatCurrency(p.amount_cents, p.currency ?? currency)}</strong>
                        <span className="sp-micro sp-muted">{formatPaymentKind(p.kind)}</span>
                      </span>
                    )}
                    <span className={`badge badge--${meta.tone} badge--dot`}>{meta.label}</span>
                  </div>
                  <div className="sp-refund-sub mono sp-micro sp-muted">
                    <span>{p.payment_id}</span>
                    {!p.quarantined && p.created_at && (
                      <span className="tabular" title={formatUtc(p.created_at)}>
                        {formatShortTime(p.created_at)}
                      </span>
                    )}
                  </div>
                  {p.quarantined ? (
                    paymentIncUrl && (
                      <a className="sp-inline-link sp-micro" href={paymentIncUrl} target="_blank" rel="noreferrer">
                        Open incident
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  ) : (
                    stepUrl && (
                      <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                        Open step in Retcon
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </section>

      {/* Fulfillments */}
      <section className="sp-insp-card" data-testid="inspector-fulfillments">
        <h3 className="sp-section-title">Fulfillments</h3>
        {fulfillments.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No fulfillment records on this order.</p>
        ) : (
          <ul className="sp-refund-list">
            {fulfillments.map((f) => {
              const meta = fulfillmentStatusMeta(f);
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, f.step_id);
              const fulfillmentIncUrl = dashboardIncidentUrl(dashboardUrl, databaseId, f.incident_id);
              const detailText = [f.variant, f.sku].filter(Boolean).join(' · ');
              return (
                <li
                  key={f.fulfillment_id}
                  className="sp-refund-row"
                  data-testid={
                    f.quarantined ? `fulfillment-quarantined-${f.fulfillment_id}` : `fulfillment-row-${f.fulfillment_id}`
                  }
                >
                  <div className="sp-refund-top">
                    {f.quarantined ? (
                      <span className="sp-small sp-muted">Restricted fulfillment record</span>
                    ) : (
                      <strong className="sp-small">{formatFulfillmentKind(f.kind)}</strong>
                    )}
                    <span className={`badge badge--${meta.tone} badge--dot`}>{meta.label}</span>
                  </div>
                  {!f.quarantined && detailText && (
                    <div className="sp-micro sp-muted">{detailText}</div>
                  )}
                  <div className="sp-refund-sub mono sp-micro sp-muted">
                    <span>{f.fulfillment_id}</span>
                    {!f.quarantined && f.created_at && (
                      <span className="tabular" title={formatUtc(f.created_at)}>
                        {formatShortTime(f.created_at)}
                      </span>
                    )}
                  </div>
                  {f.quarantined ? (
                    fulfillmentIncUrl && (
                      <a className="sp-inline-link sp-micro" href={fulfillmentIncUrl} target="_blank" rel="noreferrer">
                        Open incident
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  ) : (
                    stepUrl && (
                      <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                        Open step in Retcon
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </section>

      {/* Loyalty ledger */}
      <section className="sp-insp-card" data-testid="inspector-loyalty">
        <h3 className="sp-section-title">Loyalty ledger</h3>
        {loyaltyEntries.length === 0 ? (
          <p className="sp-muted sp-small" style={{ marginBottom: 0 }}>No loyalty entries for this customer.</p>
        ) : (
          <ul className="sp-refund-list">
            {loyaltyEntries.map((entry) => {
              const meta = loyaltyKindMeta(entry);
              const stepUrl = dashboardStepUrl(dashboardUrl, databaseId, entry.step_id);
              const loyaltyIncUrl = dashboardIncidentUrl(dashboardUrl, databaseId, entry.incident_id);
              const noteText =
                entry.note && entry.order_id && entry.note.includes(entry.order_id)
                  ? entry.note
                  : [entry.note, entry.order_id].filter(Boolean).join(' · ');
              return (
                <li
                  key={entry.entry_id}
                  className="sp-refund-row"
                  data-testid={
                    entry.quarantined ? `loyalty-quarantined-${entry.entry_id}` : `loyalty-row-${entry.entry_id}`
                  }
                >
                  <div className="sp-refund-top">
                    {entry.quarantined ? (
                      <span className="sp-small sp-muted">Restricted loyalty record</span>
                    ) : (
                      <strong className="tabular">{formatSignedPoints(entry.points)}</strong>
                    )}
                    <span className={`badge badge--${meta.tone}${entry.quarantined ? ' badge--dot' : ''}`}>
                      {meta.label}
                    </span>
                  </div>
                  {!entry.quarantined && noteText && (
                    <div className="sp-micro sp-muted">{noteText}</div>
                  )}
                  <div className="sp-refund-sub mono sp-micro sp-muted">
                    <span>{entry.entry_id}</span>
                    {!entry.quarantined && entry.created_at && (
                      <span className="tabular" title={formatUtc(entry.created_at)}>
                        {formatShortTime(entry.created_at)}
                      </span>
                    )}
                  </div>
                  {entry.quarantined ? (
                    loyaltyIncUrl && (
                      <a className="sp-inline-link sp-micro" href={loyaltyIncUrl} target="_blank" rel="noreferrer">
                        Open incident
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
                  ) : (
                    stepUrl && (
                      <a className="sp-inline-link sp-micro" href={stepUrl} target="_blank" rel="noreferrer">
                        Open step in Retcon
                        <Icon name="open_in_new" size="sm" />
                      </a>
                    )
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
