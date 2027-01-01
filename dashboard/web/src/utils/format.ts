import { isVectorSummary, type VectorSummary } from '../api/types';

export function shortId(id: string | null | undefined, head = 8, tail = 4): string {
  if (!id) return '—';
  if (id.length <= head + tail + 1) return id;
  return `${id.slice(0, head)}…${id.slice(-tail)}`;
}

export function formatTimestamp(ts: string | null | undefined): string {
  if (!ts) return '—';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  return d.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}

export function formatRelative(ts: string | null | undefined): string {
  if (!ts) return '—';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  const diffSec = Math.round((Date.now() - d.getTime()) / 1000);
  if (Math.abs(diffSec) < 5) return 'just now';
  if (diffSec < 0) return `in ${coarseDuration(-diffSec)}`;
  return `${coarseDuration(diffSec)} ago`;
}

/** Largest unit only: "30m ago" reads faster than "30m 38s ago". Exact times are in tooltips. */
function coarseDuration(seconds: number): string {
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h`;
  return `${Math.floor(seconds / 86400)}d`;
}

export function formatNumber(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return '0';
  return n.toLocaleString('en-US');
}

export function formatVectorPill(v: VectorSummary): string {
  return `${v.length}d ${v.element_type.toLowerCase()}`;
}

export function formatCellText(v: unknown, maxLen = 96): string {
  if (v === null || v === undefined) return 'null';
  if (isVectorSummary(v)) return formatVectorPill(v);
  if (typeof v === 'string') return v.length > maxLen ? `${v.slice(0, maxLen)}…` : v;
  if (typeof v === 'number' || typeof v === 'boolean') return String(v);
  try {
    const s = JSON.stringify(v);
    return s.length > maxLen ? `${s.slice(0, maxLen)}…` : s;
  } catch {
    return String(v);
  }
}

export function formatRowKey(rk: string): string {
  try {
    const parsed = JSON.parse(rk);
    if (Array.isArray(parsed)) {
      return parsed.map((p) => String(p)).join(' / ');
    }
  } catch {
    // keep raw
  }
  return rk;
}

export function formatPrettyJson(v: unknown): string {
  if (v === null || v === undefined) return 'null';
  if (typeof v === 'string') {
    try {
      return JSON.stringify(JSON.parse(v), null, 2);
    } catch {
      return v;
    }
  }
  try {
    return JSON.stringify(v, null, 2);
  } catch {
    return String(v);
  }
}

export function isLiveIncidentPhase(phase: string | undefined): boolean {
  return phase === 'FLAGGED' || phase === 'CONTAINING' || phase === 'RESOLVING';
}

export function tableRowUrl(table: string, rowKey?: string): string {
  const sp = new URLSearchParams();
  if (table) sp.set('table', table);
  if (rowKey) sp.set('row', rowKey);
  return `/tables?${sp.toString()}`;
}

export function lineageUrl(stepId: string, direction: 'both' | 'forward' | 'upstream' = 'both'): string {
  const sp = new URLSearchParams({ step: stepId, direction });
  return `/lineage?${sp.toString()}`;
}
