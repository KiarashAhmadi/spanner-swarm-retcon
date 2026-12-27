import { useNavigate, useSearchParams, Link } from 'react-router-dom';
import { api } from '../api/client';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import { formatRelative, formatTimestamp, lineageUrl, shortId } from '../utils/format';
import { Icon } from '../components/Icon';
import {
  Badge,
  EmptyState,
  ErrorBanner,
  IdChip,
  PaginationBar,
  SkeletonRows,
  stepStatusTone,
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

  const hasFilters = Boolean(agentId || runId || kind || status || incidentId);

  return (
    <div data-testid="steps-view">
      <div className="page-header">
        <div>
          <h1 className="page-title">Steps & runs explorer</h1>
          <p className="page-subtitle">
            Browse committed agent, human, import, and RETCON turns with snapshot and commit lineage.
          </p>
        </div>
      </div>

      <div className="filter-bar">
        <input
          className="field-input"
          placeholder="Agent ID"
          aria-label="Filter by agent ID"
          value={agentId}
          onChange={(e) => updateParam('agent_id', e.target.value)}
        />
        <input
          className="field-input"
          placeholder="Run ID"
          aria-label="Filter by run ID"
          value={runId}
          onChange={(e) => updateParam('run_id', e.target.value)}
        />
        <select
          className="field-select"
          aria-label="Filter by kind"
          value={kind}
          onChange={(e) => updateParam('kind', e.target.value)}
        >
          <option value="">All kinds</option>
          <option value="AGENT">AGENT</option>
          <option value="HUMAN">HUMAN</option>
          <option value="RETCON">RETCON</option>
          <option value="IMPORT">IMPORT</option>
        </select>
        <select
          className="field-select"
          aria-label="Filter by status"
          value={status}
          onChange={(e) => updateParam('status', e.target.value)}
        >
          <option value="">All statuses</option>
          <option value="CLEAN">CLEAN</option>
          <option value="QUARANTINED">QUARANTINED</option>
        </select>
        <input
          className="field-input mono"
          placeholder="Incident ID"
          aria-label="Filter by incident ID"
          value={incidentId}
          onChange={(e) => updateParam('incident_id', e.target.value)}
        />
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
          title="No matching steps"
          description="Try broadening your filters or check that agent turns have committed to Spanner."
        />
      ) : (
        <>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Step</th>
                  <th>Agent / run</th>
                  <th>Turn</th>
                  <th>Kind</th>
                  <th>Status</th>
                  <th>Incident</th>
                  <th>Committed</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {data.steps.map((s) => (
                  <tr
                    key={s.step_id}
                    className="clickable"
                    onClick={() => navigate(`/steps/${encodeURIComponent(s.step_id)}`)}
                  >
                    <td onClick={(e) => e.stopPropagation()}>
                      <IdChip id={s.step_id} to={`/steps/${encodeURIComponent(s.step_id)}`} />
                    </td>
                    <td>
                      <div style={{ fontWeight: 500 }}>{s.agent_id}</div>
                      <div className="mono muted" style={{ fontSize: 11.5 }}>{shortId(s.run_id, 12, 4)}</div>
                    </td>
                    <td className="mono tabular">#{s.turn_seq}</td>
                    <td><Badge tone={s.kind === 'RETCON' ? 'primary' : 'neutral'}>{s.kind}</Badge></td>
                    <td><Badge tone={stepStatusTone(s.status)} dot>{s.status}</Badge></td>
                    <td onClick={(e) => e.stopPropagation()}>
                      {s.incident_id ? (
                        <IdChip id={s.incident_id} to={`/incidents/${encodeURIComponent(s.incident_id)}`} />
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                    <td className="mono muted" title={formatTimestamp(s.commit_ts)}>
                      {formatRelative(s.commit_ts)}
                    </td>
                    <td onClick={(e) => e.stopPropagation()}>
                      <div className="stack-row" style={{ justifyContent: 'flex-end', gap: 2 }}>
                        <Link
                          to={lineageUrl(s.step_id)}
                          className="btn btn--icon btn--sm btn--subtle"
                          title="Open in lineage"
                          aria-label="Open in lineage"
                        >
                          <Icon name="account_tree" size="sm" />
                        </Link>
                        <button
                          type="button"
                          className="btn btn--icon btn--sm btn--subtle"
                          title="Preview / flag step"
                          aria-label="Preview or flag step"
                          onClick={() => openFlagModal(s.step_id)}
                        >
                          <Icon name="shield" size="sm" />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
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
