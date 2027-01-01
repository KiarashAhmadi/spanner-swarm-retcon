import { Link, useParams } from 'react-router-dom';
import { api } from '../api/client';
import { tableNameOf, type StepDetailResponse } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import {
  formatPrettyJson,
  formatRelative,
  formatRowKey,
  formatTimestamp,
  lineageUrl,
  tableRowUrl,
} from '../utils/format';
import { joinWords, plural, stepName, turnLabel } from '../utils/labels';
import { Icon } from '../components/Icon';
import {
  Badge,
  ErrorBanner,
  HandoffBadge,
  IdChip,
  KindBadge,
  OpBadge,
  SkeletonRows,
  StepStatusBadge,
} from '../components/Primitives';

/** One sentence covering what the step did, so the tables below are detail rather than the story. */
function summary(d: StepDetailResponse): string {
  const received = d.inputs.filter((i) => i.kind === 'HANDOFF').length;
  const read = new Set(d.inputs.filter((i) => i.kind === 'READ').map((i) => `${tableNameOf(i)}:${i.row_key}`)).size;
  const did = [
    received > 0 && `picked up ${plural(received, 'handoff')}`,
    read > 0 && `read ${plural(read, 'row')}`,
    d.writes.length > 0 && `changed ${plural(d.writes.length, 'row')}`,
    d.handoffs.length > 0 && `handed off to ${plural(new Set(d.handoffs.map((h) => h.to_agent)).size, 'agent')}`,
  ].filter((x): x is string => Boolean(x));
  if (did.length === 0) return 'This step recorded no reads, changes or handoffs.';
  const text = joinWords(did);
  return `${text.charAt(0).toUpperCase()}${text.slice(1)}.`;
}

export function StepDetailView() {
  const { id = '' } = useParams();
  const { activeDb, pollMs, refreshSeq, openFlagModal } = useApp();

  const { data, loading, error, reload } = useAsync(
    (sig) => api.getStep(id, sig),
    [activeDb, id],
    { enabled: Boolean(id), pollMs, refreshKey: refreshSeq },
  );

  // Names for the steps on either side, so links read as agents rather than IDs.
  const neighbours = useAsync(
    (sig) => api.getLineage(id, { direction: 'both', max_depth: 1 }, sig),
    [activeDb, id],
    { enabled: Boolean(id) },
  );
  const stepLink = (stepId: string) => {
    const node = neighbours.data?.nodes.find((n) => n.step_id === stepId);
    const to = `/steps/${encodeURIComponent(stepId)}`;
    return node ? <Link to={to} title={stepId}>{stepName(node)}</Link> : <IdChip id={stepId} to={to} />;
  };

  const step = data?.step;
  const quarantined = step?.status === 'QUARANTINED';
  const turnInputs = data?.inputs.filter((i) => i.kind === 'TURN') ?? [];
  const sources = data?.inputs.filter((i) => i.kind !== 'TURN') ?? [];

  return (
    <div data-testid="step-detail-view">
      <div style={{ marginBottom: 12 }}>
        <Link to="/steps" className="btn btn--sm btn--text" style={{ paddingLeft: 0 }}>
          <Icon name="arrow_back" size="sm" />
          All steps
        </Link>
      </div>

      {error && <ErrorBanner message={error} onRetry={reload} />}

      {loading && !data ? (
        <SkeletonRows rows={5} cols={4} />
      ) : !data || !step ? null : (
        <>
          <div className="page-header">
            <div style={{ minWidth: 0 }}>
              <div className="stack-row" style={{ marginBottom: 6 }}>
                <StepStatusBadge status={step.status} />
                <KindBadge kind={step.kind} />
              </div>
              <h1 className="page-title">
                {stepName(step)} {turnLabel(step) && <span className="muted">{turnLabel(step)}</span>}
              </h1>
              <p className="page-subtitle" data-testid="step-summary">
                {summary(data)}{' '}
                <span title={formatTimestamp(step.commit_ts)}>Saved {formatRelative(step.commit_ts)}.</span>
              </p>
            </div>
            <div className="page-actions">
              <Link to={lineageUrl(step.step_id)} className="btn btn--outlined">
                <Icon name="account_tree" size="sm" />
                Open in lineage
              </Link>
              {step.kind === 'RETCON' ? (
                <Link to={`/incidents/${encodeURIComponent(step.run_id)}`} className="btn btn--filled">
                  Open incident
                </Link>
              ) : (
                <>
                  <button
                    type="button"
                    className={`btn ${quarantined ? 'btn--outlined' : 'btn--filled'}`}
                    onClick={() => openFlagModal(step.step_id)}
                    data-testid="step-flag-btn"
                  >
                    <Icon name="flag" size="sm" />
                    {quarantined ? 'See impact' : 'Flag this step'}
                  </button>
                  {quarantined && step.incident_id && (
                    <Link to={`/incidents/${encodeURIComponent(step.incident_id)}`} className="btn btn--filled">
                      <Icon name="shield" size="sm" />
                      Open incident
                    </Link>
                  )}
                </>
              )}
            </div>
          </div>

          <section>
            <h2 className="section-title">Rows it changed</h2>
            {data.writes.length === 0 ? (
              <p className="muted">It didn’t change any rows.</p>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Table</th>
                      <th>Row</th>
                      <th>Change</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.writes.map((w) => {
                      const tbl = tableNameOf(w);
                      return (
                        <tr key={`${tbl}:${w.row_key}`}>
                          <td>{tbl}</td>
                          <td className="mono">
                            <Link to={tableRowUrl(tbl, w.row_key)}>{formatRowKey(w.row_key)}</Link>
                          </td>
                          <td><OpBadge op={w.op} /></td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          <section className="section">
            <h2 className="section-title">What it relied on</h2>
            {sources.length === 0 ? (
              <p className="muted">It didn’t read tracked rows or pick up a handoff.</p>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Input</th>
                      <th>Came from</th>
                    </tr>
                  </thead>
                  <tbody>
                    {sources.map((inp, idx) => {
                      const tbl = tableNameOf(inp);
                      return (
                        <tr key={`${inp.source_step_id}:${inp.kind}:${inp.row_key}:${idx}`}>
                          <td>
                            {inp.kind === 'READ' && tbl ? (
                              <>
                                {tbl}{' '}
                                <Link to={tableRowUrl(tbl, inp.row_key)} className="mono">{formatRowKey(inp.row_key)}</Link>
                              </>
                            ) : (
                              <span title={inp.row_key}>Handoff from another agent</span>
                            )}
                          </td>
                          <td>
                            {inp.source_step_id === 'untracked' ? (
                              <Badge tone="warning" title="Written outside Retcon, so there is no step to trace">
                                Not tracked
                              </Badge>
                            ) : (
                              stepLink(inp.source_step_id)
                            )}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          {data.handoffs.length > 0 && (
            <section className="section">
              <h2 className="section-title">Work it handed off</h2>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>To</th>
                      <th>Status</th>
                      <th>Picked up by</th>
                      <th>Message</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.handoffs.map((h) => (
                      <tr key={h.handoff_id}>
                        <td style={{ verticalAlign: 'top' }} title={h.handoff_id}>{h.to_agent}</td>
                        <td style={{ verticalAlign: 'top' }}><HandoffBadge status={h.status} /></td>
                        <td style={{ verticalAlign: 'top' }}>
                          {h.consumed_by_step_id ? (
                            stepLink(h.consumed_by_step_id)
                          ) : (
                            <span className="muted">—</span>
                          )}
                        </td>
                        <td>
                          {h.payload !== undefined && h.payload !== null ? (
                            <details className="disclosure">
                              <summary>Show message</summary>
                              <pre className="code-block" style={{ maxHeight: 200 }}>{formatPrettyJson(h.payload)}</pre>
                            </details>
                          ) : (
                            <span className="muted">—</span>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          <section className="section tonal-card">
            <details className="disclosure">
              <summary>Technical details</summary>
              <div className="meta-grid">
                <div>
                  <div className="meta-item-label">Step ID</div>
                  <IdChip id={step.step_id} full />
                </div>
                <div>
                  <div className="meta-item-label">Run</div>
                  <IdChip id={step.run_id} full to={`/steps?run_id=${encodeURIComponent(step.run_id)}`} />
                </div>
                <div>
                  <div className="meta-item-label">Previous turn</div>
                  {step.prev_step_id ? (
                    <IdChip id={step.prev_step_id} to={`/steps/${encodeURIComponent(step.prev_step_id)}`} />
                  ) : (
                    <span className="muted">—</span>
                  )}
                </div>
                <div>
                  <div className="meta-item-label">Next turns</div>
                  {data.next_step_ids.length === 0 ? (
                    <span className="muted">—</span>
                  ) : (
                    data.next_step_ids.map((nid) => (
                      <IdChip key={nid} id={nid} to={`/steps/${encodeURIComponent(nid)}`} />
                    ))
                  )}
                </div>
                <div>
                  <div className="meta-item-label">Read data as of</div>
                  <div className="meta-item-value">{formatTimestamp(step.snapshot_ts)}</div>
                </div>
                <div>
                  <div className="meta-item-label">Saved at</div>
                  <div className="meta-item-value">{formatTimestamp(step.commit_ts)}</div>
                </div>
                {step.quarantined_at && (
                  <div>
                    <div className="meta-item-label">Quarantined at</div>
                    <div className="meta-item-value">{formatTimestamp(step.quarantined_at)}</div>
                  </div>
                )}
                {turnInputs.length > 0 && (
                  <div>
                    <div className="meta-item-label">Continued from</div>
                    {turnInputs.map((t) => (
                      <IdChip key={t.source_step_id} id={t.source_step_id} to={`/steps/${encodeURIComponent(t.source_step_id)}`} />
                    ))}
                  </div>
                )}
              </div>
              {data.scopes.length > 0 && (
                <>
                  <div className="meta-item-label" style={{ margin: '18px 0 8px' }}>Queries it ran</div>
                  <div className="table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Table</th>
                          <th>Type</th>
                          <th>Filters</th>
                          <th>Row limit</th>
                        </tr>
                      </thead>
                      <tbody>
                        {data.scopes.map((sc) => (
                          <tr key={sc.scope_seq}>
                            <td>{tableNameOf(sc)}</td>
                            <td className="mono">{sc.kind}</td>
                            <td className="mono" style={{ fontSize: 12 }}>{JSON.stringify(sc.filters)}</td>
                            <td className="tabular">{sc.row_limit ?? '—'}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </>
              )}
            </details>
          </section>
        </>
      )}
    </div>
  );
}
