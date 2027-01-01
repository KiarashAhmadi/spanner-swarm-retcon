import { useNavigate, useSearchParams, Link } from 'react-router-dom';
import { api } from '../api/client';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatRelative, formatTimestamp, lineageUrl, shortId } from '../utils/format';
import { stepName, turnLabel } from '../utils/labels';
import { Icon } from '../components/Icon';
import {
  EmptyState,
  ErrorBanner,
  FilterInput,
  IdChip,
  KindBadge,
  PaginationBar,
  SkeletonRows,
  StepStatusBadge,
} from '../components/Primitives';

const LIMIT = 50;

export function StepsView() {
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const { activeDb, pollMs, refreshSeq, openFlagModal } = useApp();

  const agentId = params.get('agent_id') ?? '';
  const runId = params.get('run_id') ?? '';
  const kind = params.get('kind') ?? '';
  const status = params.get('status') ?? '';
  const incidentId = params.get('incident_id') ?? '';
  const offset = Math.max(0, Number(params.get('offset') ?? '0') || 0);

  const { data, loading, error, reload } = useAsync(
    (sig) =>
      api.listSteps(
        {
          agent_id: agentId || undefined,
          run_id: runId || undefined,
          kind: kind || undefined,
          status: status || undefined,
          incident_id: incidentId || undefined,
          limit: LIMIT,
          offset,
        },
        sig,
      ),
    [activeDb, agentId, runId, kind, status, incidentId, offset],
    { pollMs, refreshKey: refreshSeq },
  );

  const updateParam = (key: string, value: string) => {
    const sp = new URLSearchParams(params);
    if (value) sp.set(key, value);
    else sp.delete(key);
    if (key !== 'offset') sp.delete('offset');
    setParams(sp);
  };

  const suggest = (key: 'agent_id' | 'run_id') =>
    Array.from(new Set((data?.steps ?? []).filter((s) => s.kind !== 'RETCON').map((s) => s[key]))).sort();

  const hasFilters = Boolean(agentId || runId || kind || status || incidentId);

  return (
    <div data-testid="steps-view">
      <div className="page-header">
        <div>
          <h1 className="page-title">Steps</h1>
          <p className="page-subtitle">
            Every saved turn by an agent or a person, newest first. Open one to see what it read, changed and passed on.
          </p>
        </div>
      </div>

      <div className="filter-bar">
        <FilterInput
          label="Agent ID (exact)"
          placeholder="Agent"
          value={agentId}
          suggestions={suggest('agent_id')}
          onCommit={(v) => updateParam('agent_id', v)}
          testId="steps-agent-filter"
        />
        <FilterInput
          label="Run ID (exact)"
          placeholder="Run"
          value={runId}
          suggestions={suggest('run_id')}
          onCommit={(v) => updateParam('run_id', v)}
        />
        <select
          className="field-select"
          aria-label="Filter by kind"
          value={kind}
          onChange={(e) => updateParam('kind', e.target.value)}
        >
          <option value="">Done by anyone</option>
          <option value="AGENT">Agents</option>
          <option value="HUMAN">People</option>
          <option value="RETCON">Retcon</option>
          <option value="IMPORT">Imports</option>
        </select>
        <select
          className="field-select"
          aria-label="Filter by status"
          value={status}
          onChange={(e) => updateParam('status', e.target.value)}
        >
          <option value="">Any status</option>
          <option value="CLEAN">Clean</option>
          <option value="QUARANTINED">Quarantined</option>
        </select>
        {incidentId && (
          <button
            type="button"
            className="chip selected"
            onClick={() => updateParam('incident_id', '')}
            aria-label="Remove incident filter"
          >
            Incident {shortId(incidentId)}
            <Icon name="close" size="sm" />
          </button>
        )}
        {hasFilters && (
          <button
            type="button"
            className="btn btn--text btn--sm"
            onClick={() => {
              const sp = new URLSearchParams();
              if (activeDb) sp.set('db', activeDb);
              setParams(sp);
            }}
          >
            Clear filters
          </button>
        )}
      </div>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {loading && !data ? (
        <SkeletonRows rows={8} cols={7} />
      ) : !data || data.steps.length === 0 ? (
        <EmptyState
          icon="history"
          title={hasFilters ? 'No steps match these filters' : 'No steps yet'}
          description={
            hasFilters
              ? 'Agent and run filters need the full ID.'
              : 'Steps appear here as agents save work through Retcon.'
          }
        />
      ) : (
        <>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Who</th>
                  <th>Type</th>
                  <th>Status</th>
                  <th>Run</th>
                  <th>When</th>
                  <th>Step ID</th>
                  <th aria-label="Actions" />
                </tr>
              </thead>
              <tbody>
                {data.steps.map((s) => {
                  const to = `/steps/${encodeURIComponent(s.step_id)}`;
                  return (
                    <tr key={s.step_id} className="clickable" onClick={() => navigate(to)}>
                      <td>
                        <Link to={to} className="row-title" onClick={(e) => e.stopPropagation()}>
                          {stepName(s)}
                        </Link>
                        {turnLabel(s) && <div className="muted" style={{ fontSize: 12 }}>{turnLabel(s)}</div>}
                      </td>
                      <td><KindBadge kind={s.kind} /></td>
                      <td><StepStatusBadge status={s.status} /></td>
                      <td className="cell-truncate" style={{ maxWidth: 220 }} onClick={(e) => e.stopPropagation()}>
                        {/* A recovery step’s run ID is its incident ID. */}
                        {s.kind === 'RETCON' ? (
                          <Link to={`/incidents/${encodeURIComponent(s.run_id)}`}>View incident</Link>
                        ) : (
                          <Link to={`/steps?run_id=${encodeURIComponent(s.run_id)}`} title={`Show all steps in ${s.run_id}`}>
                            {s.run_id}
                          </Link>
                        )}
                      </td>
                      <td className="muted tabular" title={formatTimestamp(s.commit_ts)}>{formatRelative(s.commit_ts)}</td>
                      <td onClick={(e) => e.stopPropagation()}><IdChip id={s.step_id} /></td>
                      <td onClick={(e) => e.stopPropagation()}>
                        <div className="stack-row" style={{ justifyContent: 'flex-end', gap: 2, flexWrap: 'nowrap' }}>
                          <Link
                            to={lineageUrl(s.step_id)}
                            className="btn btn--icon btn--sm btn--subtle"
                            title="See what it's connected to"
                            aria-label="Open in lineage"
                          >
                            <Icon name="account_tree" size="sm" />
                          </Link>
                          {s.kind !== 'RETCON' && (
                            <button
                              type="button"
                              className="btn btn--icon btn--sm btn--subtle"
                              title="Flag this step (previews the impact first)"
                              aria-label="Flag this step"
                              onClick={() => openFlagModal(s.step_id)}
                            >
                              <Icon name="flag" size="sm" />
                            </button>
                          )}
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          <PaginationBar
            offset={offset}
            count={data.steps.length}
            limit={LIMIT}
            hasMore={data.has_more}
            loading={loading}
            onPrev={() => updateParam('offset', String(Math.max(0, offset - LIMIT)))}
            onNext={() => updateParam('offset', String(data.next_offset))}
          />
        </>
      )}
    </div>
  );
}
