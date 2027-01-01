import type { PreviewResult } from '../api/types';
import { formatRowKey } from '../utils/format';
import { plural, planLabel } from '../utils/labels';
import { Badge, HandoffBadge, planActionTone } from './Primitives';

/** What repairing would do to each row, in the same order an operator cares about it. */
export function repairOutcomes(p: PreviewResult): Array<{ key: string; count: number; label: string; warn?: boolean }> {
  const s = p.summary;
  const one = (n: number, singular: string, many: string) => (n === 1 ? `row ${singular}` : `rows ${many}`);
  const adjusted = (s.rows_to_reverse ?? 0) + (s.rows_to_reconcile ?? 0);
  const will = (n: number, what: string) => one(n, `will be ${what}`, `will be ${what}`);
  return [
    { key: 'review', count: s.reviews_required, label: one(s.reviews_required, 'needs your decision', 'need your decision'), warn: true },
    { key: 'restore', count: s.rows_to_restore + s.rows_to_merge, label: will(s.rows_to_restore + s.rows_to_merge, 'restored') },
    { key: 'delete', count: s.inserts_to_delete, label: will(s.inserts_to_delete, 'deleted') },
    { key: 'reinsert', count: s.deletes_to_reinsert, label: will(s.deletes_to_reinsert, 'brought back') },
    { key: 'policy', count: adjusted, label: will(adjusted, 'adjusted by policy') },
    { key: 'noop', count: s.noop_rows, label: one(s.noop_rows, 'is already fine', 'are already fine') },
  ].filter((o) => o.count > 0);
}

export function RepairOutcomes({ preview }: { preview: PreviewResult }) {
  const outcomes = repairOutcomes(preview);
  if (outcomes.length === 0) {
    return <p className="muted" style={{ margin: 0 }}>No rows to repair.</p>;
  }
  return (
    <ul className="outcome-list">
      {outcomes.map((o) => (
        <li key={o.key} className={o.warn ? 'warn' : ''}>
          <strong className="tabular">{o.count.toLocaleString('en-US')}</strong>
          <span>{o.label}</span>
        </li>
      ))}
    </ul>
  );
}

/** Collapsed row-by-row and handoff detail behind the summary. */
export function ImpactDetails({ preview }: { preview: PreviewResult }) {
  // Rows that need something come first; "nothing to undo" last.
  const rows = [...preview.rows].sort(
    (a, b) => Number(a.action === 'NOOP') - Number(b.action === 'NOOP') || Number(b.action === 'REVIEW') - Number(a.action === 'REVIEW'),
  );
  return (
    <>
      {rows.length > 0 && (
        <details className="disclosure" data-testid="impact-rows">
          <summary>Show {plural(rows.length, 'affected row')}</summary>
          <div className="table-wrap" style={{ maxHeight: 260, overflowY: 'auto' }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Row</th>
                  <th>When you repair</th>
                  <th>Columns</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => (
                  <tr key={`${r.table}:${r.row_key}`}>
                    <td className="mono" style={{ fontSize: 12.5 }}>
                      {r.table} · {formatRowKey(r.row_key)}
                    </td>
                    <td>
                      <Badge
                        tone={planActionTone(r.action)}
                        title={r.review_reason ? `${r.action}: ${r.review_reason}` : r.action}
                      >
                        {planLabel(r.action)}
                      </Badge>
                    </td>
                    <td className="mono" style={{ fontSize: 12 }}>
                      {(r.conflict_columns?.length ? r.conflict_columns : r.poison_columns)?.join(', ') || '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}
      {preview.handoffs.length > 0 && (
        <details className="disclosure" data-testid="impact-handoffs">
          <summary>Show {plural(preview.handoffs.length, 'handoff')} between agents</summary>
          <div className="table-wrap" style={{ maxHeight: 200, overflowY: 'auto' }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>To agent</th>
                  <th>Now</th>
                  <th>After containing</th>
                </tr>
              </thead>
              <tbody>
                {preview.handoffs.map((h) => (
                  <tr key={h.handoff_id}>
                    <td className="mono">{h.to_agent}</td>
                    <td><HandoffBadge status={h.current_status} /></td>
                    <td><HandoffBadge status={h.planned_outcome} /></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </details>
      )}
    </>
  );
}
