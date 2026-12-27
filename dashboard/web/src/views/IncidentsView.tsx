import { useSearchParams, useNavigate } from 'react-router-dom';
import { api } from '../api/client';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatNumber, formatRelative, formatTimestamp } from '../utils/format';
import { Icon } from '../components/Icon';
import {
  Badge,
  EmptyState,
  ErrorBanner,
  IdChip,
  PaginationBar,
  phaseTone,
  SkeletonRows,
} from '../components/Primitives';

const PHASES = ['', 'FLAGGED', 'CONTAINING', 'CONTAINED', 'RESOLVING', 'REVIEW', 'RESOLVED'] as const;
const LIMIT = 50;

export function IncidentsView() {
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const { activeDb, pollMs, refreshSeq, openFlagModal } = useApp();

  const phase = params.get('phase') ?? '';
  const offset = Math.max(0, Number(params.get('offset') ?? '0') || 0);

  const { data, loading, error, reload } = useAsync(
    (sig) => api.listIncidents({ phase: phase || undefined, limit: LIMIT, offset }, sig),
    [activeDb, phase, offset],
    { pollMs, refreshKey: refreshSeq },
  );

  const setPhase = (next: string) => {
    const sp = new URLSearchParams();
    if (activeDb) sp.set('db', activeDb);
    if (next) sp.set('phase', next);
    setParams(sp);
  };

  const setOffset = (next: number) => {
    const sp = new URLSearchParams(params);
    if (next > 0) sp.set('offset', String(next));
    else sp.delete('offset');
    setParams(sp);
  };

  return (
    <div data-testid="incidents-view">
      <div className="page-header">
        <div>
          <h1 className="page-title">Incidents & recovery</h1>
          <p className="page-subtitle">
            Track containment sweeps, run surgical MVCC resolution, decide overlapping edits, and replay clean work.
          </p>
        </div>
        <div className="page-actions">
          <button
            type="button"
            className="btn btn--filled"
            onClick={() => openFlagModal()}
            data-testid="incidents-flag-btn"
          >
            <Icon name="shield" size="sm" filled />
            Flag & contain step
          </button>
        </div>
      </div>

      <div className="filter-bar" role="group" aria-label="Filter incidents by phase">
        {PHASES.map((p) => (
          <button
            key={p || 'all'}
            type="button"
            className={`chip ${phase === p ? 'selected' : ''}`}
            aria-pressed={phase === p}
            onClick={() => setPhase(p)}
            data-testid={`phase-chip-${p || 'ALL'}`}
          >
            {phase === p && <Icon name="check" size="sm" />}
            <span>{p || 'All phases'}</span>
          </button>
        ))}
      </div>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {loading && !data ? (
        <SkeletonRows rows={6} cols={7} />
      ) : !data || data.incidents.length === 0 ? (
        <EmptyState
          icon="verified"
          title={phase ? `No incidents in ${phase}` : 'No incidents recorded'}
          description="Flag a poisoned step to preview its causal cone and begin containment."
          action={
            phase ? (
              <button type="button" className="btn btn--outlined" onClick={() => setPhase('')}>
                Clear phase filter
              </button>
            ) : (
              <button type="button" className="btn btn--tonal" onClick={() => openFlagModal()}>
                Flag & contain step
              </button>
            )
          }
        />
      ) : (
        <>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Incident</th>
                  <th>Phase</th>
                  <th>Flagged step</th>
                  <th>Reason</th>
                  <th>Steps</th>
                  <th>Open reviews</th>
                  <th>Flagged by</th>
                  <th>Created</th>
                </tr>
              </thead>
              <tbody>
                {data.incidents.map((inc) => (
                  <tr
                    key={inc.incident_id}
                    className="clickable"
                    onClick={() => navigate(`/incidents/${encodeURIComponent(inc.incident_id)}`)}
                  >
                    <td onClick={(e) => e.stopPropagation()}>
                      <IdChip id={inc.incident_id} to={`/incidents/${encodeURIComponent(inc.incident_id)}`} />
                    </td>
                    <td>
                      <Badge tone={phaseTone(inc.phase)} dot>{inc.phase}</Badge>
                    </td>
                    <td onClick={(e) => e.stopPropagation()}>
                      <IdChip id={inc.flagged_step_id} to={`/steps/${encodeURIComponent(inc.flagged_step_id)}`} />
                    </td>
                    <td className="cell-truncate" title={inc.reason}>
                      {inc.reason || <span className="muted">—</span>}
                    </td>
                    <td className="mono tabular">{formatNumber(inc.steps)}</td>
                    <td className="mono tabular">
                      {(inc.open_reviews ?? 0) > 0 ? (
                        <Badge tone="warning">{inc.open_reviews}</Badge>
                      ) : (
                        <span className="muted">0</span>
                      )}
                    </td>
                    <td className="cell-truncate" style={{ maxWidth: 180 }}>{inc.flagged_by}</td>
                    <td className="mono muted" title={formatTimestamp(inc.created_at)}>
                      {formatRelative(inc.created_at)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <PaginationBar
            offset={offset}
            count={data.incidents.length}
            limit={LIMIT}
            hasMore={data.has_more}
            loading={loading}
            onPrev={() => setOffset(Math.max(0, offset - LIMIT))}
            onNext={() => setOffset(data.next_offset)}
          />
        </>
      )}
    </div>
  );
}
