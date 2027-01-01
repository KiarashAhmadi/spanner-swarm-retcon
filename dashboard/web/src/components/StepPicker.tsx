import { useEffect, useState } from 'react';
import { api } from '../api/client';
import type { StepSummary } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatRelative, formatTimestamp, shortId } from '../utils/format';
import { kindLabel, turnLabel } from '../utils/labels';
import { Icon } from './Icon';
import { ErrorBanner, StepStatusBadge } from './Primitives';

const RECENT = 100;
export const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Choose a step by agent or run instead of pasting its ID. Searches the most recent steps first,
 * then asks the coordinator for an exact step, agent or run ID.
 */
export function StepPicker({ onPick, testId }: { onPick: (stepId: string) => void; testId?: string }) {
  const { activeDb } = useApp();
  const [query, setQuery] = useState('');
  const [lookup, setLookup] = useState('');

  const recent = useAsync((sig) => api.listSteps({ limit: RECENT }, sig), [activeDb]);
  // Retcon's own repairs are not something to flag or start from.
  const recentSteps = (recent.data?.steps ?? []).filter((s) => s.kind !== 'RETCON');

  const q = query.trim();
  const needle = q.toLowerCase();
  const local = recentSteps.filter(
    (s) =>
      !needle ||
      s.agent_id.toLowerCase().includes(needle) ||
      s.run_id.toLowerCase().includes(needle) ||
      s.step_id.toLowerCase().startsWith(needle),
  );
  const needsLookup = Boolean(q) && local.length === 0 && !recent.loading;

  useEffect(() => {
    const t = window.setTimeout(() => setLookup(needsLookup ? q : ''), 350);
    return () => window.clearTimeout(t);
  }, [q, needsLookup]);

  const older = useAsync(
    async (sig): Promise<StepSummary[]> => {
      if (UUID_RE.test(lookup)) {
        const res = await api.getStep(lookup, sig).catch((err) => {
          if (err?.status === 404) return null;
          throw err;
        });
        return res ? [res.step] : [];
      }
      const byAgent = await api.listSteps({ agent_id: lookup, limit: 20 }, sig);
      if (byAgent.steps.length > 0) return byAgent.steps;
      return (await api.listSteps({ run_id: lookup, limit: 20 }, sig)).steps;
    },
    [activeDb, lookup],
    { enabled: Boolean(lookup) },
  );

  const steps = local.length > 0 ? local.slice(0, 40) : lookup === q ? (older.data ?? []) : [];
  const searching = recent.loading || (needsLookup && (lookup !== q || older.loading));
  const error = recent.error ?? older.error;

  return (
    <div data-testid={testId ?? 'step-picker'}>
      <input
        type="search"
        className="field-input"
        style={{ width: '100%' }}
        aria-label="Find a step"
        placeholder="Search by agent, run or step ID…"
        value={query}
        data-testid="step-picker-input"
        onChange={(e) => setQuery(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Enter' && steps[0]) onPick(steps[0].step_id);
        }}
      />
      {error && (
        <div style={{ marginTop: 12 }}>
          <ErrorBanner message={error} onRetry={recent.error ? recent.reload : older.reload} />
        </div>
      )}
      <div className="picker-heading">{q ? 'Matching steps' : 'Most recent steps'}</div>
      <div className="picker-list">
        {steps.map((s) => (
          <button
            key={s.step_id}
            type="button"
            className="picker-item"
            data-testid={`step-option-${s.step_id}`}
            onClick={() => onPick(s.step_id)}
          >
            <span style={{ minWidth: 0, flex: 1 }}>
              <span className="picker-title">{s.agent_id}</span>
              <span className="muted picker-sub">
                {[kindLabel(s.kind), turnLabel(s), s.run_id, shortId(s.step_id)].filter(Boolean).join(' · ')}
              </span>
            </span>
            {s.status === 'QUARANTINED' && <StepStatusBadge status={s.status} />}
            <span className="muted tabular" style={{ fontSize: 12.5 }} title={formatTimestamp(s.commit_ts)}>
              {formatRelative(s.commit_ts)}
            </span>
            <Icon name="chevron_right" size="sm" />
          </button>
        ))}
        {steps.length === 0 && !error && (
          <div className="muted" style={{ padding: 16, fontSize: 13.5 }}>
            {searching
              ? 'Searching…'
              : q
                ? 'No step matches. For older steps, enter the full agent, run or step ID.'
                : 'No steps recorded yet. They appear here as agents save work through Retcon.'}
          </div>
        )}
      </div>
    </div>
  );
}
