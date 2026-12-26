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
  if (diffSec < 0) return `in ${formatDuration(-diffSec)}`;
  return `${formatDuration(diffSec)} ago`;
}

export function formatDuration(seconds: number): string {
  if (!Number.isFinite(seconds)) return '—';
  if (seconds < 1) return `${Math.round(seconds * 1000)}ms`;
  if (seconds < 60) return `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)}s`;
  const mins = Math.floor(seconds / 60);
  const remSec = Math.round(seconds % 60);
  if (mins < 60) return remSec > 0 ? `${mins}m ${remSec}s` : `${mins}m`;
  const hrs = Math.floor(mins / 60);
  const remMin = mins % 60;
  if (hrs < 24) return remMin > 0 ? `${hrs}h ${remMin}m` : `${hrs}h`;
  const days = Math.floor(hrs / 24);
  return `${days}d ${hrs % 24}h`;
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
