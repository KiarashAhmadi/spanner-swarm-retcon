import React, { useEffect, useId, useState } from 'react';
import { Link } from 'react-router-dom';
import { isVectorSummary, type VectorSummary } from '../api/types';
import { formatCellText, formatVectorPill, shortId } from '../utils/format';
import { handoffLabel, kindLabel, opLabel, phaseLabel, statusLabel } from '../utils/labels';
import { Icon } from './Icon';

export type Tone = 'neutral' | 'primary' | 'secondary' | 'success' | 'warning' | 'error';

export function phaseTone(phase: string): Tone {
  switch (phase) {
    case 'RESOLVED':
      return 'success';
    case 'REVIEW':
    case 'CONTAINING':
    case 'RESOLVING':
      return 'warning';
    case 'FLAGGED':
      return 'error';
    case 'CONTAINED':
      return 'primary';
    default:
      return 'neutral';
  }
}

export function stepStatusTone(status: string): Tone {
  return status === 'QUARANTINED' ? 'error' : 'success';
}

export function handoffStatusTone(status: string): Tone {
  switch (status) {
    case 'CONSUMED':
      return 'success';
    case 'QUEUED':
      return 'secondary';
    case 'CANCELLED':
    case 'CANCEL':
      return 'neutral';
    default:
      return 'neutral';
  }
}

export function planActionTone(action: string): Tone {
  switch (action) {
    case 'REVIEW':
      return 'warning';
    case 'DELETE':
      return 'error';
    case 'RESTORE':
    case 'MERGE':
    case 'REINSERT':
    case 'REVERSE':
      return 'primary';
    case 'RECONCILE':
      return 'secondary';
    default:
      return 'neutral';
  }
}

export function severityTone(severity: string): Tone {
  switch (severity.toUpperCase()) {
    case 'CRITICAL':
    case 'HIGH':
      return 'error';
    case 'MEDIUM':
      return 'warning';
    case 'LOW':
      return 'secondary';
    default:
      return 'neutral';
  }
}

export function Badge({
  tone = 'neutral',
  dot = false,
  children,
  className = '',
  title,
}: {
  tone?: Tone;
  dot?: boolean;
  children: React.ReactNode;
  className?: string;
  title?: string;
}) {
  return (
    <span className={`badge badge--${tone} ${dot ? 'badge--dot' : ''} ${className}`.trim()} title={title}>
      {children}
    </span>
  );
}

/** Enum badges: plain label on screen, raw contract value in the tooltip. */
export function PhaseBadge({ phase }: { phase: string }) {
  return <Badge tone={phaseTone(phase)} dot title={phase}>{phaseLabel(phase)}</Badge>;
}

export function StepStatusBadge({ status }: { status: string }) {
  return <Badge tone={stepStatusTone(status)} dot title={status}>{statusLabel(status)}</Badge>;
}

export function KindBadge({ kind }: { kind: string }) {
  return <Badge tone={kind === 'RETCON' ? 'primary' : 'neutral'} title={kind}>{kindLabel(kind)}</Badge>;
}

export function OpBadge({ op }: { op: string }) {
  return (
    <Badge tone={op === 'DELETE' ? 'error' : op === 'INSERT' ? 'success' : 'primary'} title={op}>
      {opLabel(op)}
    </Badge>
  );
}

export function HandoffBadge({ status }: { status: string }) {
  return <Badge tone={handoffStatusTone(status)} title={status}>{handoffLabel(status)}</Badge>;
}

/**
 * Filter box that applies on Enter, blur, clear or picking a suggestion. The API matches most
 * filters exactly, so applying on every keystroke would flash "no results" while typing.
 */
export function FilterInput({
  value,
  onCommit,
  label,
  placeholder,
  suggestions = [],
  mono = false,
  testId,
}: {
  value: string;
  onCommit: (value: string) => void;
  label: string;
  placeholder: string;
  suggestions?: string[];
  mono?: boolean;
  testId?: string;
}) {
  const [draft, setDraft] = useState(value);
  const listId = useId();
  useEffect(() => setDraft(value), [value]);
  const commit = (next: string) => {
    if (next.trim() !== value) onCommit(next.trim());
  };
  return (
    <>
      <input
        type="search"
        className={`field-input ${mono ? 'mono' : ''}`}
        aria-label={label}
        placeholder={placeholder}
        title={`${label}. Press Enter to apply.`}
        list={suggestions.length > 0 ? listId : undefined}
        value={draft}
        data-testid={testId}
        onChange={(e) => {
          const next = e.target.value;
          setDraft(next);
          if (next === '' || suggestions.includes(next)) commit(next);
        }}
        onKeyDown={(e) => {
          if (e.key === 'Enter') commit(draft);
        }}
        onBlur={() => commit(draft)}
      />
      {suggestions.length > 0 && (
        <datalist id={listId}>
          {suggestions.map((s) => (
            <option key={s} value={s} />
          ))}
        </datalist>
      )}
    </>
  );
}

export function VectorPill({ value }: { value: VectorSummary }) {
  return (
    <span className="vector-pill" title={`Vector (${value.length} × ${value.element_type})`}>
      <Icon name="hub" size="sm" />
      {formatVectorPill(value)}
    </span>
  );
}

export function CellValue({ value, maxLen = 80 }: { value: unknown; maxLen?: number }) {
  if (value === null || value === undefined) {
    return <span className="muted mono">null</span>;
  }
  if (isVectorSummary(value)) {
    return <VectorPill value={value} />;
  }
  if (typeof value === 'boolean') {
    return <span className="mono">{value ? 'true' : 'false'}</span>;
  }
  const text = formatCellText(value, maxLen);
  return <span title={typeof value === 'string' ? value : undefined}>{text}</span>;
}

export function IdChip({
  id,
  to,
  full = false,
  className = '',
}: {
  id: string | null | undefined;
  to?: string;
  full?: boolean;
  className?: string;
}) {
  const [copied, setCopied] = useState(false);
  if (!id) return <span className="muted">—</span>;

  const display = full ? id : shortId(id);

  const onCopy = (e: React.MouseEvent) => {
    e.stopPropagation();
    e.preventDefault();
    navigator.clipboard
      ?.writeText(id)
      .then(() => {
        setCopied(true);
        setTimeout(() => setCopied(false), 1200);
      })
      .catch(() => {});
  };

  return (
    <span className={`id-chip ${className}`.trim()} title={id}>
      {to ? <Link to={to}>{display}</Link> : <span>{display}</span>}
      <button
        type="button"
        className="id-copy-btn"
        onClick={onCopy}
        aria-label={`Copy ${id}`}
        title={copied ? 'Copied' : 'Copy full ID'}
      >
        <Icon name={copied ? 'check' : 'content_copy'} size="sm" />
      </button>
    </span>
  );
}

export function Switch({
  checked,
  onChange,
  label,
  id,
  disabled = false,
  testId,
}: {
  checked: boolean;
  onChange: (checked: boolean) => void;
  label: React.ReactNode;
  id?: string;
  disabled?: boolean;
  testId?: string;
}) {
  return (
    <label className="lg-switch" htmlFor={id} style={{ opacity: disabled ? 0.5 : 1 }}>
      <button
        id={id}
        type="button"
        role="switch"
        aria-checked={checked}
        disabled={disabled}
        data-testid={testId}
        className={`lg-switch-track ${checked ? 'on' : ''}`}
        onClick={() => onChange(!checked)}
      >
        <span className="lg-switch-knob" />
      </button>
      <span>{label}</span>
    </label>
  );
}

export function EmptyState({
  icon,
  title,
  description,
  action,
}: {
  icon: string;
  title: string;
  description?: string;
  action?: React.ReactNode;
}) {
  return (
    <div className="empty-state">
      <div className="empty-state-icon">
        <Icon name={icon} size="lg" />
      </div>
      <div style={{ fontSize: 16, fontWeight: 500, color: 'var(--md-on-surface)' }}>{title}</div>
      {description && <div style={{ maxWidth: '48ch', fontSize: 13.5 }}>{description}</div>}
      {action && <div style={{ marginTop: 8 }}>{action}</div>}
    </div>
  );
}

export function ErrorBanner({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <div className="error-banner" role="alert">
      <div className="stack-row">
        <Icon name="error" filled />
        <span>{message}</span>
      </div>
      {onRetry && (
        <button type="button" className="btn btn--sm btn--tonal" onClick={onRetry}>
          Retry
        </button>
      )}
    </div>
  );
}

export function SkeletonRows({ rows = 5, cols = 4 }: { rows?: number; cols?: number }) {
  return (
    <div className="table-wrap">
      <table className="data-table">
        <tbody>
          {Array.from({ length: rows }).map((_, r) => (
            <tr key={r}>
              {Array.from({ length: cols }).map((__, c) => (
                <td key={c}>
                  <div className="skeleton" style={{ width: `${55 + ((r * 17 + c * 29) % 38)}%` }} />
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function PaginationBar({
  offset,
  count,
  limit: _limit,
  hasMore,
  onPrev,
  onNext,
  loading,
}: {
  offset: number;
  count: number;
  limit: number;
  hasMore: boolean;
  onPrev: () => void;
  onNext: () => void;
  loading?: boolean;
}) {
  const from = count === 0 ? 0 : offset + 1;
  const to = offset + count;
  void _limit;
  return (
    <div className="pagination-bar">
      <span className="tabular">
        {count === 0 ? 'No rows' : `Showing ${from}–${to}${hasMore ? '+' : ''}`}
      </span>
      <div className="stack-row">
        <button
          type="button"
          className="btn btn--sm btn--outlined"
          disabled={loading || offset === 0}
          onClick={onPrev}
        >
          <Icon name="chevron_left" size="sm" />
          Previous
        </button>
        <button
          type="button"
          className="btn btn--sm btn--outlined"
          disabled={loading || !hasMore}
          onClick={onNext}
        >
          Next
          <Icon name="chevron_right" size="sm" />
        </button>
      </div>
    </div>
  );
}
