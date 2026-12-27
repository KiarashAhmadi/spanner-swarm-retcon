import { useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api } from '../api/client';
import { tableNameOf } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import {
  formatPrettyJson,
  formatRowKey,
  formatTimestamp,
  lineageUrl,
  shortId,
  tableRowUrl,
} from '../utils/format';
import {
  ActionApprovalDialog,
  type PendingActionApproval,
} from '../components/ActionApprovalDialog';
import { Icon } from '../components/Icon';
import {
  actionStatusTone,
  approvalStatusTone,
  Badge,
  ErrorBanner,
  handoffStatusTone,
  IdChip,
  SkeletonRows,
  stepStatusTone,
} from '../components/Primitives';

export function StepDetailView() {
  const { id = '' } = useParams();
  const { activeDb, pollMs, refreshSeq, triggerRefresh, openFlagModal } = useApp();
  const [pendingApproval, setPendingApproval] = useState<PendingActionApproval | null>(null);

  const { data, loading, error, reload } = useAsync(
    (sig) => api.getStep(id, sig),
    [activeDb, id],
    { enabled: Boolean(id), pollMs, refreshKey: refreshSeq },
  );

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
      ) : !data ? null : (
        <>
          <div className="page-header">
            <div>
              <div className="stack-row" style={{ marginBottom: 6 }}>
                <Badge tone={stepStatusTone(data.step.status)} dot>{data.step.status}</Badge>
                <Badge tone={data.step.kind === 'RETCON' ? 'primary' : 'neutral'}>{data.step.kind}</Badge>
                {data.step.incident_id && (
                  <Link to={`/incidents/${encodeURIComponent(data.step.incident_id)}`}>
                    <Badge tone="error">Incident {shortId(data.step.incident_id)}</Badge>
                  </Link>
                )}
              </div>
              <h1 className="page-title">
                {data.step.agent_id} <span className="muted">turn #{data.step.turn_seq}</span>
              </h1>
              <p className="page-subtitle mono">{data.step.step_id}</p>
            </div>
            <div className="page-actions">
              <Link to={lineageUrl(data.step.step_id)} className="btn btn--outlined">
                <Icon name="account_tree" size="sm" />
                Open in lineage
              </Link>
              <button
                type="button"
                className="btn btn--filled"
                onClick={() => openFlagModal(data.step.step_id)}
                data-testid="step-flag-btn"
              >
                <Icon name="shield" size="sm" />
                Preview / flag
              </button>
            </div>
          </div>

          <div className="tonal-card">
            <div className="meta-grid">
              <div>
                <div className="meta-item-label">Step ID</div>
                <div className="meta-item-value"><IdChip id={data.step.step_id} full /></div>
              </div>
              <div>
                <div className="meta-item-label">Run ID</div>
                <div className="meta-item-value">
                  <IdChip id={data.step.run_id} to={`/steps?run_id=${encodeURIComponent(data.step.run_id)}`} />
                </div>
              </div>
              <div>
                <div className="meta-item-label">Previous step</div>
                <div className="meta-item-value">
                  {data.step.prev_step_id ? (
                    <IdChip id={data.step.prev_step_id} to={`/steps/${encodeURIComponent(data.step.prev_step_id)}`} />
                  ) : (
                    <span className="muted">—</span>
                  )}
                </div>
              </div>
              <div>
                <div className="meta-item-label">Next steps ({data.next_step_ids.length})</div>
                <div className="meta-item-value stack-row">
                  {data.next_step_ids.length === 0 ? (
                    <span className="muted">—</span>
                  ) : (
                    data.next_step_ids.map((nid) => (
                      <IdChip key={nid} id={nid} to={`/steps/${encodeURIComponent(nid)}`} />
                    ))
                  )}
                </div>
              </div>
              <div>
                <div className="meta-item-label">Snapshot timestamp</div>
                <div className="meta-item-value mono">{formatTimestamp(data.step.snapshot_ts)}</div>
              </div>
              <div>
                <div className="meta-item-label">Commit timestamp</div>
                <div className="meta-item-value mono">{formatTimestamp(data.step.commit_ts)}</div>
              </div>
              {data.step.quarantined_at && (
                <div>
                  <div className="meta-item-label">Quarantined at</div>
                  <div className="meta-item-value mono">{formatTimestamp(data.step.quarantined_at)}</div>
                </div>
              )}
            </div>
          </div>

          {/* RowWrites */}
          <section className="section">
            <h2 className="section-title">
              <Icon name="edit_note" />
              Row writes ({data.writes.length})
            </h2>
            {data.writes.length === 0 ? (
              <p className="muted">No business-table writes recorded.</p>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Table</th>
                      <th>Row key</th>
                      <th>Operation</th>
                      <th>Commit time</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.writes.map((w) => {
                      const tbl = tableNameOf(w);
                      return (
                        <tr key={`${tbl}:${w.row_key}`}>
                          <td className="mono"><Link to={tableRowUrl(tbl)}>{tbl}</Link></td>
                          <td className="mono"><Link to={tableRowUrl(tbl, w.row_key)}>{formatRowKey(w.row_key)}</Link></td>
                          <td>
                            <Badge tone={w.op === 'DELETE' ? 'error' : w.op === 'INSERT' ? 'success' : 'primary'}>
                              {w.op}
                            </Badge>
                          </td>
                          <td className="mono muted">{formatTimestamp(w.commit_ts)}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          {/* Inputs */}
          <section className="section">
            <h2 className="section-title">
              <Icon name="input" />
              Inputs ({data.inputs.length})
            </h2>
            {data.inputs.length === 0 ? (
              <p className="muted">No causal inputs recorded.</p>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Kind</th>
                      <th>Source step</th>
                      <th>Table / row key</th>
                      <th>Snapshot time</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.inputs.map((inp, idx) => {
                      const tbl = tableNameOf(inp);
                      return (
                        <tr key={`${inp.source_step_id}:${inp.kind}:${inp.row_key}:${idx}`}>
                          <td><Badge tone={inp.kind === 'HANDOFF' ? 'secondary' : 'neutral'}>{inp.kind}</Badge></td>
                          <td>
                            {inp.source_step_id === 'untracked' ? (
                              <Badge tone="warning">untracked</Badge>
                            ) : (
                              <IdChip id={inp.source_step_id} to={`/steps/${encodeURIComponent(inp.source_step_id)}`} />
                            )}
                          </td>
                          <td className="mono">
                            {inp.kind === 'READ' && tbl ? (
                              <Link to={tableRowUrl(tbl, inp.row_key)}>
                                {tbl} · {formatRowKey(inp.row_key)}
                              </Link>
                            ) : (
                              formatRowKey(inp.row_key)
                            )}
                          </td>
                          <td className="mono muted">{formatTimestamp(inp.snapshot_ts)}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          {/* Scopes */}
          <section className="section">
            <h2 className="section-title">
              <Icon name="filter_alt" />
              Query scopes ({data.scopes.length})
            </h2>
            {data.scopes.length === 0 ? (
              <p className="muted">No query scopes recorded.</p>
            ) : (
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>#</th>
                      <th>Table</th>
                      <th>Kind</th>
                      <th>Filters</th>
                      <th>Limit</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.scopes.map((sc) => (
                      <tr key={sc.scope_seq}>
                        <td className="mono">{sc.scope_seq}</td>
                        <td className="mono">{tableNameOf(sc)}</td>
                        <td><Badge>{sc.kind}</Badge></td>
                        <td className="mono" style={{ fontSize: 12 }}>
                          <code>{JSON.stringify(sc.filters)}</code>
                        </td>
                        <td className="mono">{sc.row_limit ?? '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>

          {/* Handoffs & Actions */}
          <div className="card-grid card-grid--2 section">
            <div>
              <h2 className="section-title">
                <Icon name="send" />
                Outgoing handoffs ({data.handoffs.length})
              </h2>
              {data.handoffs.length === 0 ? (
                <p className="muted">No outgoing handoffs.</p>
              ) : (
                <div className="stack-col">
                  {data.handoffs.map((h) => (
                    <div key={h.handoff_id} className="tonal-card" style={{ padding: 14 }}>
                      <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 8 }}>
                        <span className="mono" style={{ fontWeight: 500 }}>→ {h.to_agent}</span>
                        <Badge tone={handoffStatusTone(h.status)}>{h.status}</Badge>
                      </div>
                      <div className="meta-grid" style={{ gap: 8, marginBottom: 8 }}>
                        <div>
                          <div className="meta-item-label">Handoff ID</div>
                          <IdChip id={h.handoff_id} />
                        </div>
                        {h.consumed_by_step_id && (
                          <div>
                            <div className="meta-item-label">Consumed by</div>
                            <IdChip id={h.consumed_by_step_id} to={`/steps/${encodeURIComponent(h.consumed_by_step_id)}`} />
                          </div>
                        )}
                      </div>
                      {h.payload !== undefined && (
                        <pre className="code-block" style={{ maxHeight: 120 }}>{formatPrettyJson(h.payload)}</pre>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>

            <div>
              <h2 className="section-title">
                <Icon name="bolt" />
                Escrowed actions ({data.actions.length})
              </h2>
              {data.actions.length === 0 ? (
                <p className="muted">No actions created by this step.</p>
              ) : (
                <div className="stack-col">
                  {data.actions.map((a) => (
                    <div key={a.action_id} className="tonal-card" style={{ padding: 14 }}>
                      <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 8 }}>
                        <span className="mono" style={{ fontWeight: 500 }}>{a.action_type}</span>
                        <div className="stack-row">
                          <Badge tone={actionStatusTone(a.status)}>{a.status}</Badge>
                          {a.approval_status && (
                            <Badge tone={approvalStatusTone(a.approval_status)}>
                              {a.approval_status}
                            </Badge>
                          )}
                        </div>
                      </div>
                      <div className="meta-grid" style={{ gap: 8, marginBottom: 8 }}>
                        <div>
                          <div className="meta-item-label">Action ID</div>
                          <IdChip id={a.action_id} />
                        </div>
                        <div>
                          <div className="meta-item-label">Hold until</div>
                          <span className="mono" style={{ fontSize: 12 }}>{formatTimestamp(a.hold_until)}</span>
                        </div>
                        {a.approved_by && (
                          <div>
                            <div className="meta-item-label">Decided by</div>
                            <span style={{ fontSize: 12.5 }}>{a.approved_by}</span>
                          </div>
                        )}
                      </div>
                      {a.approval_status === 'REQUIRED' && a.status === 'PENDING' && (
                        <div className="stack-row" style={{ marginBottom: 8 }}>
                          <button
                            type="button"
                            className="btn btn--sm btn--filled"
                            onClick={() => setPendingApproval({ action: a, decision: 'approve' })}
                          >
                            <Icon name="check" size="sm" />
                            Approve
                          </button>
                          <button
                            type="button"
                            className="btn btn--sm btn--danger-tonal"
                            onClick={() => setPendingApproval({ action: a, decision: 'reject' })}
                          >
                            <Icon name="close" size="sm" />
                            Reject
                          </button>
                        </div>
                      )}
                      {a.payload !== undefined && (
                        <pre className="code-block" style={{ maxHeight: 120 }}>{formatPrettyJson(a.payload)}</pre>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>

          <ActionApprovalDialog
            pending={pendingApproval}
            onClose={() => setPendingApproval(null)}
            onCompleted={() => triggerRefresh()}
          />
        </>
      )}
    </div>
  );
}
