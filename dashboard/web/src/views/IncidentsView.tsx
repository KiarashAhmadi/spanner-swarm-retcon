import { Link, useSearchParams, useNavigate } from 'react-router-dom';
import { api } from '../api/client';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatRelative, formatTimestamp, shortId } from '../utils/format';
import { nextAction, phaseLabel } from '../utils/labels';
import { Icon } from '../components/Icon';
import { EmptyState, ErrorBanner, PaginationBar, PhaseBadge, SkeletonRows } from '../components/Primitives';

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
          <h1 className="page-title">Incidents</h1>
          <p className="page-subtitle">
            Each incident starts with a bad step and covers everything that depended on it.
          </p>
        </div>
        <div className="page-actions">
          <button
            type="button"
            className="btn btn--filled"
            onClick={() => openFlagModal()}
            data-testid="incidents-flag-btn"
          >
            <Icon name="flag" size="sm" filled />
            Flag a bad step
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
            <span>{p ? phaseLabel(p) : 'All'}</span>
          </button>
        ))}
      </div>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {loading && !data ? (
        <SkeletonRows rows={6} cols={7} />
      ) : !data || data.incidents.length === 0 ? (
        <EmptyState
          icon="verified"
          title={phase ? `No incidents with status “${phaseLabel(phase)}”` : 'No incidents yet'}
          description={phase ? undefined : 'When an agent gets something wrong, flag the step to see what it affected.'}
          action={
            phase ? (
              <button type="button" className="btn btn--outlined" onClick={() => setPhase('')}>
                Show all incidents
              </button>
            ) : (
              <button type="button" className="btn btn--tonal" onClick={() => openFlagModal()}>
                Flag a bad step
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
                  <th>What went wrong</th>
                  <th>Status</th>
                  <th>Flagged by</th>
                  <th>Flagged</th>
                  <th aria-label="Next step" />
                </tr>
              </thead>
              <tbody>
                {data.incidents.map((inc) => {
                  const to = `/incidents/${encodeURIComponent(inc.incident_id)}`;
                  const waiting = inc.phase === 'REVIEW' || inc.phase === 'CONTAINED';
                  return (
                    <tr key={inc.incident_id} className="clickable" onClick={() => navigate(to)}>
                      <td className="cell-truncate" style={{ maxWidth: 420 }} title={inc.reason}>
                        <Link to={to} className="row-title" onClick={(e) => e.stopPropagation()}>
                          {inc.reason || 'No reason given'}
                        </Link>
                        <div className="mono muted" style={{ fontSize: 11.5 }}>{shortId(inc.incident_id)}</div>
                      </td>
                      <td><PhaseBadge phase={inc.phase} /></td>
                      <td className="cell-truncate" style={{ maxWidth: 220 }}>{inc.flagged_by}</td>
                      <td className="muted tabular" title={formatTimestamp(inc.created_at)}>
                        {formatRelative(inc.created_at)}
                      </td>
                      <td style={{ textAlign: 'right' }} onClick={(e) => e.stopPropagation()}>
                        <Link to={to} className={`btn btn--sm ${waiting ? 'btn--tonal' : 'btn--text'}`}>
                          {nextAction(inc)}
                        </Link>
                      </td>
                    </tr>
                  );
                })}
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
