/**
 * Plain-language labels for the coordinator's enums. The raw value stays available as a tooltip
 * (see the badge components in Primitives), so the UI can be matched against docs/contracts.md.
 */
import type { Incident, ReviewItem, StepSummary } from '../api/types';

const PHASE_LABELS: Record<string, string> = {
  FLAGGED: 'Flagged',
  CONTAINING: 'Containing',
  CONTAINED: 'Contained',
  RESOLVING: 'Repairing',
  REVIEW: 'Needs review',
  RESOLVED: 'Resolved',
};

const KIND_LABELS: Record<string, string> = {
  AGENT: 'Agent',
  HUMAN: 'Person',
  IMPORT: 'Import',
  RETCON: 'Retcon',
};

const STATUS_LABELS: Record<string, string> = {
  CLEAN: 'Clean',
  QUARANTINED: 'Quarantined',
};

const OP_LABELS: Record<string, string> = {
  INSERT: 'Added',
  UPDATE: 'Changed',
  DELETE: 'Deleted',
};

const HANDOFF_LABELS: Record<string, string> = {
  QUEUED: 'Waiting',
  CONSUMED: 'Picked up',
  CANCELLED: 'Cancelled',
};

const PLAN_LABELS: Record<string, string> = {
  DELETE: 'Delete row',
  REINSERT: 'Bring row back',
  RESTORE: 'Restore old values',
  MERGE: 'Undo, keep later edits',
  REVERSE: 'Add reversing entry',
  RECONCILE: 'Subtract the change',
  NOOP: 'Nothing to undo',
  REVIEW: 'Needs your decision',
};

const EDGE_LABELS: Record<string, string> = {
  READ: 'read its data',
  TURN: 'next turn',
  HANDOFF: 'handed off',
  ROW_CARRY: 'read a row it had changed',
};

const POLICY_LABELS: Record<string, { label: string; description: string }> = {
  MVCC_RESTORE: {
    label: 'Restore old values',
    description: 'Puts back the values from before the mistake and keeps later edits to other columns.',
  },
  APPEND_REVERSAL: {
    label: 'Add reversing entry',
    description: 'Never edits existing rows. Adds a new row that cancels the mistaken one.',
  },
  DELTA_RECONCILE: {
    label: 'Subtract the change',
    description: 'Subtracts the mistaken amount from the listed columns and keeps later increments.',
  },
  REVIEW_ALWAYS: {
    label: 'Always ask a person',
    description: 'Every affected row waits for a decision in the incident.',
  },
  READ_ONLY_TRACKED: {
    label: 'Never written by Retcon',
    description: 'Retcon tracks this table but does not change it. Affected rows go to a person.',
  },
};

export const phaseLabel = (v: string) => PHASE_LABELS[v] ?? v;
export const kindLabel = (v: string) => KIND_LABELS[v] ?? v;
export const statusLabel = (v: string) => STATUS_LABELS[v] ?? v;
export const opLabel = (v: string) => OP_LABELS[v] ?? v;
export const handoffLabel = (v: string) => HANDOFF_LABELS[v] ?? v;
export const planLabel = (v: string) => PLAN_LABELS[v] ?? v;
export const edgeLabel = (v: string) => EDGE_LABELS[v] ?? v;
export const policyInfo = (v: string) => POLICY_LABELS[v] ?? { label: v, description: '' };

/** "1 row", "7 rows". */
export function plural(n: number, one: string, many = `${one}s`): string {
  return `${n.toLocaleString('en-US')} ${n === 1 ? one : many}`;
}

/** "Notes", "Notes and Tier", "A, B and C". */
export function joinWords(words: string[]): string {
  if (words.length < 2) return words.join('');
  return `${words.slice(0, -1).join(', ')} and ${words[words.length - 1]}`;
}

/** What an operator should do next about an incident, as a short action. */
export function nextAction(inc: Pick<Incident, 'phase' | 'open_reviews'>): string {
  switch (inc.phase) {
    case 'CONTAINED':
      return 'Repair affected rows';
    case 'REVIEW':
      return inc.open_reviews ? `Review ${plural(inc.open_reviews, 'row')}` : 'Review rows';
    case 'RESOLVED':
      return 'View';
    default:
      return 'View progress';
  }
}

/**
 * Name of a step for people. Retcon's own recovery steps have a hashed turn number that means
 * nothing to a reader, so it is only shown for agents, people and imports.
 */
export function stepName(s: Pick<StepSummary, 'agent_id' | 'kind'>): string {
  return s.kind === 'RETCON' ? 'Retcon' : s.agent_id;
}

export function turnLabel(s: Pick<StepSummary, 'turn_seq' | 'kind'>): string | null {
  return s.kind === 'RETCON' ? null : `turn ${s.turn_seq}`;
}

export function reviewReasonText(item: ReviewItem): string {
  const cols = item.conflict_columns?.length ? joinWords(item.conflict_columns) : 'this row';
  switch (item.reason) {
    case 'OVERLAP':
      return `Someone changed ${cols} after the mistake, so Retcon can’t tell which value is right.`;
    case 'EDITED_INSERT':
      return `An affected step created this row, and ${cols} changed afterwards. Keep the row or remove it?`;
    case 'RETENTION_EXPIRED':
      return 'The original values are too old to recover from Spanner history, so they can’t be restored.';
    case 'REFERENTIAL_CONFLICT':
      return 'An affected step created this row, but other rows now point to it. Remove those rows before deleting this one.';
    case 'POLICY_REVIEW':
      return 'This table’s recovery policy asks a person to decide.';
    case 'CONSTRAINT_VIOLATION':
      return 'Undoing the change would break a database constraint, such as a balance going below zero.';
    default:
      return item.reason;
  }
}

export interface ReviewOption {
  label: string;
  detail: string;
  danger?: boolean;
  /** Set when the coordinator would reject this choice. */
  blocked?: string;
}

/**
 * What `restore_base` does to this row. Without a base image the row did not exist before the
 * mistake, so the coordinator deletes it (controlplane/internal/resolve/reviews.go).
 */
export function restoreOption(item: ReviewItem, policy?: string): ReviewOption {
  const blocked =
    item.reason === 'RETENTION_EXPIRED'
      ? 'The original values are no longer in Spanner history.'
      : policy === 'APPEND_REVERSAL' || policy === 'READ_ONLY_TRACKED'
        ? 'This table’s recovery policy doesn’t allow changing existing rows.'
        : undefined;
  if (item.reason !== 'RETENTION_EXPIRED' && item.base_image == null) {
    return {
      label: 'Delete this row',
      detail: blocked ?? 'It didn’t exist before the mistake. Deleting it also discards later edits.',
      danger: true,
      blocked,
    };
  }
  if (item.reason !== 'RETENTION_EXPIRED' && item.current_image == null) {
    return {
      label: 'Bring the row back',
      detail: blocked ?? 'Adds the row again with its values from before the mistake.',
      blocked,
    };
  }
  return {
    label: 'Restore original values',
    detail: blocked ?? 'Goes back to before the mistake. Later edits to this row are lost.',
    danger: true,
    blocked,
  };
}

/** Columns still holding what the mistake wrote, which keeping the current row would leave in place. */
function leftoverColumns(item: ReviewItem): string[] {
  const { base_image: base, poison_image: bad, current_image: now } = item;
  if (!base || !bad || !now) return [];
  const json = (v: unknown) => JSON.stringify(v ?? null);
  return Object.keys(now)
    .filter((c) => c in bad && json(now[c]) === json(bad[c]) && json(now[c]) !== json(base[c]))
    .sort();
}

export function keepOption(item: ReviewItem): ReviewOption {
  if (item.current_image == null && item.reason !== 'RETENTION_EXPIRED') {
    return { label: 'Leave it deleted', detail: 'Nothing changes. The row stays gone.' };
  }
  const leftover = leftoverColumns(item);
  return {
    label: 'Keep current values',
    detail:
      leftover.length > 0
        ? `Nothing changes, so ${joinWords(leftover)} ${leftover.length === 1 ? 'keeps its value' : 'keep their values'} from the mistake. Agents can use the row again.`
        : 'Nothing changes. Agents can use the row again.',
  };
}
