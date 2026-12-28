import { useEffect, useState } from 'react';
import { Dialog } from '../components/Dialog';
import { Icon } from '../components/Icon';
import { formatCurrency, portalApi } from './api';
import { ISSUE_OPTIONS, type IssueType, type OrderCatalogEntry } from './types';

interface NewCaseDialogProps {
  open: boolean;
  onClose: () => void;
  onCreated: (ticketId: string | null) => void;
}

export function NewCaseDialog({ open, onClose, onCreated }: NewCaseDialogProps) {
  const [orders, setOrders] = useState<OrderCatalogEntry[]>([]);
  const [loadingOrders, setLoadingOrders] = useState(false);
  const [orderId, setOrderId] = useState('');
  const [issue, setIssue] = useState<IssueType>('partial_delivery');
  const [body, setBody] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    setError(null);
    setLoadingOrders(true);
    portalApi
      .listOrders()
      .then((list) => {
        if (cancelled) return;
        setOrders(list);
        if (list.length > 0 && !orderId) {
          setOrderId(list[0]!.order_id);
        } else if (list.length > 0 && !list.some((o) => o.order_id === orderId)) {
          setOrderId(list[0]!.order_id);
        }
      })
      .catch((err: unknown) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : 'Unable to load sample orders');
      })
      .finally(() => {
        if (!cancelled) setLoadingOrders(false);
      });
    return () => {
      cancelled = true;
    };
  }, [open]);

  const handleSubmit = async (e?: React.FormEvent) => {
    e?.preventDefault();
    if (!orderId || submitting) return;
    setSubmitting(true);
    setError(null);
    try {
      const res = await portalApi.createCase({
        order_id: orderId,
        issue,
        body: body.trim() || undefined,
      });
      const createdId = res.case?.ticket_id ?? res.ticket_id ?? null;
      setBody('');
      onCreated(createdId);
      onClose();
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Unable to create case');
    } finally {
      setSubmitting(false);
    }
  };

  const selectedIssue = ISSUE_OPTIONS.find((opt) => opt.value === issue);

  return (
    <Dialog
      open={open}
      onClose={submitting ? () => {} : onClose}
      title="New support case"
      testId="new-case-dialog"
      footer={
        <>
          <button type="button" className="btn btn--text" onClick={onClose} disabled={submitting}>
            Cancel
          </button>
          <button
            type="button"
            className="btn btn--filled"
            disabled={submitting || !orderId || loadingOrders}
            onClick={() => void handleSubmit()}
            data-testid="new-case-submit"
          >
            <Icon name="add" size="sm" />
            {submitting ? 'Creating…' : 'Create case'}
          </button>
        </>
      }
    >
      <form className="sp-form" onSubmit={(e) => void handleSubmit(e)}>
        <p className="sp-muted" style={{ marginTop: 0 }}>
          Open a synthetic customer inquiry against a sample Solstice Supply order. Triage starts automatically if intake is enabled.
        </p>

        {error && (
          <div className="sp-alert sp-alert--error" role="alert">
            <Icon name="error" size="sm" filled />
            <span>{error}</span>
          </div>
        )}

        <label className="sp-field">
          <span className="sp-field-label">Sample order</span>
          <select
            className="sp-select"
            value={orderId}
            onChange={(e) => setOrderId(e.target.value)}
            disabled={loadingOrders || submitting || orders.length === 0}
            data-testid="new-case-order"
          >
            {loadingOrders && <option value="">Loading orders…</option>}
            {!loadingOrders && orders.length === 0 && <option value="">No sample orders available</option>}
            {orders.map((o) => {
              const firstTitle = o.items?.[0]?.title;
              const extra = o.items && o.items.length > 1 ? ` +${o.items.length - 1}` : '';
              return (
                <option key={o.order_id} value={o.order_id}>
                  {o.order_id} · {o.customer_name ?? o.customer_id ?? 'Customer'} ·{' '}
                  {firstTitle ? `${firstTitle}${extra} · ` : ''}
                  {formatCurrency(o.amount_cents, o.currency)}
                </option>
              );
            })}
          </select>
        </label>

        <label className="sp-field">
          <span className="sp-field-label">Issue type</span>
          <select
            className="sp-select"
            value={issue}
            onChange={(e) => setIssue(e.target.value as IssueType)}
            disabled={submitting}
            data-testid="new-case-issue"
          >
            {ISSUE_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
          {selectedIssue && <span className="sp-field-hint">{selectedIssue.hint}</span>}
        </label>

        <label className="sp-field">
          <span className="sp-field-label">Customer message (optional)</span>
          <textarea
            className="sp-textarea"
            rows={4}
            placeholder="Leave blank to use a realistic template for this issue."
            value={body}
            onChange={(e) => setBody(e.target.value)}
            disabled={submitting}
            data-testid="new-case-body"
          />
        </label>
      </form>
    </Dialog>
  );
}
