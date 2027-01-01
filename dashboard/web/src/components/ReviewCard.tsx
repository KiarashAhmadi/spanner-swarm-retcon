import { useState } from 'react';
import { Link } from 'react-router-dom';
import type { ReviewChoice, ReviewItem } from '../api/types';
import { formatRelative, formatRowKey, formatTimestamp, tableRowUrl } from '../utils/format';
import { keepOption, plural, restoreOption, reviewReasonText, type ReviewOption } from '../utils/labels';
import { Badge, CellValue } from './Primitives';

type Image = Record<string, unknown> | null | undefined;

const same = (a: unknown, b: unknown) => JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

function allColumns(item: ReviewItem): string[] {
  const set = new Set<string>(item.conflict_columns ?? []);
  for (const img of [item.base_image, item.poison_image, item.current_image]) {
    if (img && typeof img === 'object' && !Array.isArray(img)) Object.keys(img).forEach((k) => set.add(k));
  }
  return Array.from(set).sort();
}

/** One row that needs a decision: what happened, the values that differ, and what each choice does. */
export function ReviewCard({
  item,
  policy,
  onChoose,
}: {
  item: ReviewItem;
  policy?: string;
  onChoose: (choice: ReviewChoice) => void;
}) {
  const [showAll, setShowAll] = useState(false);
  const isOpen = item.status === 'OPEN';
  const conflicts = new Set(item.conflict_columns ?? []);

  // A missing "before" image means the row didn't exist yet, unless its history has expired.
  const versions: Array<{ title: string; image: Image }> = [
    ...(item.base_image != null ? [{ title: 'Before the mistake', image: item.base_image }] : []),
    { title: 'After the mistake', image: item.poison_image },
    // Captured when the review opened, so it is not "current" once a decision has been applied.
    { title: isOpen ? 'Current' : 'At review', image: item.current_image },
  ];

  const cols = allColumns(item);
  const images = versions.flatMap((v) => (v.image != null ? [v.image] : []));
  const differing = cols.filter((c) => conflicts.has(c) || images.some((img) => !same(img[c], images[0]?.[c])));
  const shown = showAll || differing.length === 0 ? cols : differing;
  const hidden = cols.length - differing.length;

  const keep = keepOption(item);
  const restore = restoreOption(item, policy);
  const canApplyPolicy =
    (item.reason === 'POLICY_REVIEW' || item.reason === 'CONSTRAINT_VIOLATION') &&
    (policy === undefined || policy === 'APPEND_REVERSAL' || policy === 'DELTA_RECONCILE');

  const choice = (opt: ReviewOption, value: ReviewChoice, testId: string) => (
    <div className="choice">
      <button
        type="button"
        className={`btn ${opt.danger ? 'btn--danger-tonal' : 'btn--tonal'}`}
        disabled={Boolean(opt.blocked)}
        onClick={() => onChoose(value)}
        data-testid={testId}
      >
        {opt.label}
      </button>
      <span className="muted">{opt.detail}</span>
    </div>
  );

  return (
    <article className="tonal-card review-card" data-testid={`review-item-${item.table}`} data-status={item.status}>
      <div className="stack-row" style={{ justifyContent: 'space-between' }}>
        <h3 className="review-card-title">
          {item.table}{' '}
          <Link to={tableRowUrl(item.table, item.row_key)} className="mono">{formatRowKey(item.row_key)}</Link>
        </h3>
        <Badge tone={isOpen ? 'warning' : 'success'} title={item.reason}>
          {isOpen ? 'Needs a decision' : 'Decided'}
        </Badge>
      </div>
      {isOpen && <p className="review-reason">{reviewReasonText(item)}</p>}

      {shown.length > 0 && (
        <div className="table-wrap">
          <table className="data-table review-table">
            <thead>
              <tr>
                <th>Column</th>
                {versions.map((v) => (
                  <th key={v.title}>{v.title}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {shown.map((col) => (
                <tr key={col} className={conflicts.has(col) && isOpen ? 'diff-changed' : ''}>
                  <td className="mono">{col}</td>
                  {versions.map((v) => (
                    <td key={v.title}>
                      {v.image == null ? (
                        <span className="muted">Row doesn’t exist</span>
                      ) : (
                        <CellValue value={v.image[col]} maxLen={400} />
                      )}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {differing.length > 0 && hidden > 0 && (
        <button type="button" className="btn btn--sm btn--text" onClick={() => setShowAll((v) => !v)}>
          {showAll ? 'Show only differences' : `Show ${plural(hidden, 'unchanged column')}`}
        </button>
      )}

      {isOpen ? (
        <div className="choices">
          {choice(keep, 'keep_current', 'review-keep-current-btn')}
          {canApplyPolicy &&
            choice(
              {
                label: 'Apply table policy',
                detail:
                  policy === 'APPEND_REVERSAL'
                    ? 'Adds a new row that cancels the mistaken one.'
                    : policy === 'DELTA_RECONCILE'
                      ? 'Subtracts the mistaken amount and keeps later changes.'
                      : 'Undoes the mistake the way this table’s policy describes.',
              },
              'apply_policy',
              'review-apply-policy-btn',
            )}
          {choice(restore, 'restore_base', 'review-restore-base-btn')}
        </div>
      ) : (
        <div className="muted" style={{ fontSize: 13 }}>
          {item.choice === 'keep_current'
            ? 'Kept current values'
            : item.choice === 'apply_policy'
              ? 'Applied table policy'
              : item.base_image == null
                ? 'Deleted the row'
                : 'Restored original values'}{' '}
          · {item.resolved_by ?? 'unknown'}
          {item.resolved_at && <span title={formatTimestamp(item.resolved_at)}> · {formatRelative(item.resolved_at)}</span>}
        </div>
      )}
    </article>
  );
}
