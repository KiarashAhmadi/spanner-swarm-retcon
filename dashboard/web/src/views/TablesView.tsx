import { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import type { RowDiffResponse, TableRow } from '../api/types';
import { useApp } from '../context/AppContext';
import { useAsync } from '../hooks/useAsync';
import {
  formatRowKey,
  formatTimestamp,
  lineageUrl,
} from '../utils/format';
import { Drawer } from '../components/Drawer';
import { Icon } from '../components/Icon';
import {
  Badge,
  CellValue,
  EmptyState,
  ErrorBanner,
  IdChip,
  PaginationBar,
  policyTone,
  SkeletonRows,
  stepStatusTone,
} from '../components/Primitives';

const LIMIT = 50;

export function TablesView() {
  const [params, setParams] = useSearchParams();
  const { activeDb, pollMs, refreshSeq, openFlagModal } = useApp();

  const tablesState = useAsync((sig) => api.listTables(sig), [activeDb], { refreshKey: refreshSeq });
  const tables = tablesState.data?.tables ?? [];

  const tableParam = params.get('table') ?? '';
  const selectedTableObj =
    (tableParam ? tables.find((t) => t.name === tableParam) : undefined) ?? tables[0];
  const selectedTable = selectedTableObj?.name ?? '';
  const pk = params.get('pk') ?? '';
  const stepId = params.get('step_id') ?? '';
  const quarantinedOnly = params.get('quarantined') === 'true';
  const offset = Math.max(0, Number(params.get('offset') ?? '0') || 0);
  const inspectedRowKey = params.get('row') ?? '';

  const rowsState = useAsync(
    (sig) =>
      api.listTableRows(
        selectedTable,
        {
          pk: pk || undefined,
          step_id: stepId || undefined,
          quarantined: quarantinedOnly ? true : '',
          limit: LIMIT,
          offset,
        },
        sig,
      ),
    [activeDb, selectedTable, pk, stepId, quarantinedOnly, offset],
    { enabled: Boolean(selectedTable), pollMs, refreshKey: refreshSeq },
  );

  const historyState = useAsync(
    (sig) => api.getRowHistory(selectedTable, inspectedRowKey, sig),
    [activeDb, selectedTable, inspectedRowKey],
    { enabled: Boolean(selectedTable && inspectedRowKey), refreshKey: refreshSeq },
  );

  const [diffs, setDiffs] = useState<Record<string, { loading: boolean; data?: RowDiffResponse; error?: string }>>({});

  useEffect(() => {
    setDiffs({});
  }, [activeDb, selectedTable, inspectedRowKey]);

  const loadDiff = async (commitTs: string) => {
    if (!selectedTable || !inspectedRowKey) return;
    setDiffs((prev) => ({ ...prev, [commitTs]: { loading: true } }));
    try {
      const data = await api.getRowDiff(selectedTable, inspectedRowKey, commitTs);
      setDiffs((prev) => ({ ...prev, [commitTs]: { loading: false, data } }));
    } catch (err) {
      setDiffs((prev) => ({
        ...prev,
        [commitTs]: { loading: false, error: err instanceof ApiError ? err.message : String(err) },
      }));
    }
  };

  const updateParam = (key: string, value: string | boolean | null) => {
    const sp = new URLSearchParams(params);
    if (value === null || value === '' || value === false) sp.delete(key);
    else sp.set(key, String(value));
    if (key !== 'offset' && key !== 'row') sp.delete('offset');
    if (key === 'table') {
      sp.delete('row');
      sp.delete('pk');
      sp.delete('step_id');
    }
    setParams(sp);
  };

  const inspectedRow: TableRow | undefined = rowsState.data?.rows.find((r) => r.row_key === inspectedRowKey);
  const columns = rowsState.data?.columns ?? [];
  const hasFilters = Boolean(pk || stepId || quarantinedOnly);

  return (
    <div data-testid="tables-view">
      <div className="page-header">
        <div>
          <h1 className="page-title">Business tables</h1>
          <p className="page-subtitle">
            Read-only dynamic table browser with quarantine intervals, write history, and on-demand MVCC before/after diffs.
          </p>
        </div>
      </div>

      {tablesState.error && <ErrorBanner message={tablesState.error} onRetry={tablesState.reload} />}

      {/* Table selector chips */}
      <div className="filter-bar" role="group" aria-label="Select business table">
        {tables.map((t) => (
          <button
            key={t.name}
            type="button"
            className={`chip mono ${selectedTable === t.name ? 'selected' : ''}`}
            aria-pressed={selectedTable === t.name}
            onClick={() => updateParam('table', t.name)}
            data-testid={`table-chip-${t.name}`}
          >
            <Icon name="table_chart" size="sm" filled={selectedTable === t.name} />
            <span>{t.name}</span>
          </button>
        ))}
        {tables.length === 0 && !tablesState.loading && (
          <span className="muted">No business tables discovered in Spanner catalog.</span>
        )}
      </div>

      {selectedTableObj && (selectedTableObj.policy || selectedTableObj.tracking_mode) && (
        <div className="stack-row" style={{ marginBottom: 12 }}>
          {selectedTableObj.tracking_mode && (
            <Badge tone="neutral">tracking: {selectedTableObj.tracking_mode}</Badge>
          )}
          {selectedTableObj.policy && (
            <Badge tone={policyTone(selectedTableObj.policy)}>policy: {selectedTableObj.policy}</Badge>
          )}
        </div>
      )}

      {selectedTable && (
        <>
          <div className="filter-bar">
            <input
              className="field-input mono"
              placeholder="Primary key / RowKey"
              aria-label="Filter by primary key"
              value={pk}
              onChange={(e) => updateParam('pk', e.target.value)}
            />
            <input
              className="field-input mono"
              placeholder="RetconStepId"
              aria-label="Filter by step ID"
              value={stepId}
              onChange={(e) => updateParam('step_id', e.target.value)}
            />
            <button
              type="button"
              className={`chip ${quarantinedOnly ? 'selected' : ''}`}
              aria-pressed={quarantinedOnly}
              onClick={() => updateParam('quarantined', !quarantinedOnly)}
              data-testid="tables-quarantined-chip"
            >
              {quarantinedOnly && <Icon name="check" size="sm" />}
              <span>Quarantined only</span>
            </button>
            {hasFilters && (
              <button
                type="button"
                className="btn btn--text btn--sm"
                onClick={() => {
                  const sp = new URLSearchParams();
                  if (activeDb) sp.set('db', activeDb);
                  sp.set('table', selectedTable);
                  setParams(sp);
                }}
              >
                Clear filters
              </button>
            )}
          </div>

          {rowsState.error && <ErrorBanner message={rowsState.error} onRetry={rowsState.reload} />}

          {rowsState.loading && !rowsState.data ? (
            <SkeletonRows rows={6} cols={5} />
          ) : !rowsState.data || rowsState.data.rows.length === 0 ? (
            <EmptyState
              icon="table_chart"
              title={`No matching rows in ${selectedTable}`}
              description="Try clearing filters or selecting another table."
            />
          ) : (
            <>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>State</th>
                      {columns.map((c) => (
                        <th key={c.name} className="mono" title={`${c.type}${c.nullable ? ' (nullable)' : ''}`}>
                          {c.name}
                        </th>
                      ))}
                      <th>Last step</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rowsState.data.rows.map((row) => (
                      <tr
                        key={row.row_key}
                        className={`clickable ${row.row_key === inspectedRowKey ? 'selected-row' : ''}`}
                        onClick={() => updateParam('row', row.row_key)}
                        data-testid={`table-row-${row.row_key}`}
                      >
                        <td>
                          {row.quarantined ? (
                            <Badge tone="error" dot>Quarantined</Badge>
                          ) : (
                            <Badge tone="success" dot>Clean</Badge>
                          )}
                        </td>
                        {columns.map((c) => (
                          <td key={c.name} className="cell-truncate">
                            <CellValue value={row.values[c.name]} maxLen={72} />
                          </td>
                        ))}
                        <td onClick={(e) => e.stopPropagation()}>
                          {row.retcon_step_id ? (
                            <IdChip id={row.retcon_step_id} to={`/steps/${encodeURIComponent(row.retcon_step_id)}`} />
                          ) : (
                            <span className="muted">—</span>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <PaginationBar
                offset={offset}
                count={rowsState.data.rows.length}
                limit={LIMIT}
                hasMore={rowsState.data.has_more}
                loading={rowsState.loading}
                onPrev={() => updateParam('offset', String(Math.max(0, offset - LIMIT)))}
                onNext={() => updateParam('offset', String(rowsState.data!.next_offset))}
              />
            </>
          )}
        </>
      )}

      {/* Tonal Row Inspector Drawer */}
      <Drawer
        open={Boolean(selectedTable && inspectedRowKey)}
        onClose={() => updateParam('row', null)}
        title={<span className="mono">{selectedTable}</span>}
        subtitle={<span className="mono">{formatRowKey(inspectedRowKey)}</span>}
        testId="table-row-drawer"
      >
        <div className="stack-col">
          {/* Quick links */}
          {(() => {
            const latestStepId = inspectedRow?.retcon_step_id || historyState.data?.writes[0]?.step_id;
            return (
              <div className="stack-row">
                {latestStepId && (
                  <>
                    <Link to={lineageUrl(latestStepId, 'upstream')} className="btn btn--sm btn--tonal">
                      <Icon name="account_tree" size="sm" />
                      Trace upstream
                    </Link>
                    <Link to={`/steps/${encodeURIComponent(latestStepId)}`} className="btn btn--sm btn--outlined">
                      <Icon name="history" size="sm" />
                      Inspect step
                    </Link>
                    <button
                      type="button"
                      className="btn btn--sm btn--danger-tonal"
                      onClick={() => openFlagModal(latestStepId)}
                    >
                      <Icon name="shield" size="sm" />
                      Preview / flag
                    </button>
                  </>
                )}
              </div>
            );
          })()}

          {/* Full column values (when row is loaded in current page) */}
          {inspectedRow && (
            <div>
              <div className="section-title" style={{ fontSize: 14 }}>
                Current values
                {inspectedRow.quarantined && <Badge tone="error">QUARANTINED</Badge>}
              </div>
              <div className="table-wrap">
                <table className="data-table">
                  <tbody>
                    {columns.map((c) => (
                      <tr key={c.name}>
                        <th style={{ width: '36%' }} className="mono">{c.name}</th>
                        <td className="mono" style={{ fontSize: 12.5, wordBreak: 'break-word' }}>
                          <CellValue value={inspectedRow.values[c.name]} maxLen={600} />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {historyState.error && <ErrorBanner message={historyState.error} onRetry={historyState.reload} />}

          {/* Quarantine intervals */}
          <div>
            <div className="section-title" style={{ fontSize: 14 }}>
              Quarantine intervals ({historyState.data?.quarantine_intervals.length ?? 0})
            </div>
            {historyState.loading && !historyState.data ? (
              <div className="skeleton" style={{ height: 48 }} />
            ) : !historyState.data || historyState.data.quarantine_intervals.length === 0 ? (
              <p className="muted" style={{ margin: 0, fontSize: 13 }}>Never quarantined.</p>
            ) : (
              <div className="stack-col" style={{ gap: 8 }}>
                {historyState.data.quarantine_intervals.map((qi) => (
                  <div key={`${qi.incident_id}:${qi.poison_ts}`} className="tonal-card" style={{ padding: 12 }}>
                    <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 6 }}>
                      <IdChip id={qi.incident_id} to={`/incidents/${encodeURIComponent(qi.incident_id)}`} />
                      <Badge tone={qi.restored_ts ? 'success' : 'error'}>
                        {qi.restored_ts ? 'Restored' : 'Active'}
                      </Badge>
                    </div>
                    <div className="mono muted" style={{ fontSize: 11.5 }}>
                      [{formatTimestamp(qi.poison_ts)}, {qi.restored_ts ? formatTimestamp(qi.restored_ts) : '∞'})
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>

          {/* RowWrites history + on-demand MVCC diff */}
          <div>
            <div className="section-title" style={{ fontSize: 14 }}>
              Write history ({historyState.data?.writes.length ?? 0})
            </div>
            {historyState.loading && !historyState.data ? (
              <div className="skeleton" style={{ height: 64 }} />
            ) : !historyState.data || historyState.data.writes.length === 0 ? (
              <p className="muted" style={{ margin: 0, fontSize: 13 }}>No write history recorded.</p>
            ) : (
              <div className="stack-col" style={{ gap: 10 }}>
                {historyState.data.writes.map((w) => {
                  const diffState = diffs[w.commit_ts];
                  return (
                    <div key={`${w.step_id}:${w.commit_ts}`} className="tonal-card" style={{ padding: 14 }}>
                      <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 6 }}>
                        <div className="stack-row">
                          <Badge tone={w.op === 'DELETE' ? 'error' : w.op === 'INSERT' ? 'success' : 'primary'}>
                            {w.op}
                          </Badge>
                          <Badge tone={stepStatusTone(w.status)}>{w.status}</Badge>
                          <span style={{ fontWeight: 500, fontSize: 13 }}>{w.agent_id}</span>
                        </div>
                        <button
                          type="button"
                          className="btn btn--sm btn--outlined"
                          disabled={diffState?.loading}
                          onClick={() => void loadDiff(w.commit_ts)}
                          data-testid={`load-diff-${w.commit_ts}`}
                        >
                          <Icon name="difference" size="sm" />
                          {diffState?.loading ? 'Loading…' : diffState?.data ? 'Reload diff' : 'Load MVCC diff'}
                        </button>
                      </div>
                      <div className="stack-row" style={{ fontSize: 12, justifyContent: 'space-between' }}>
                        <IdChip id={w.step_id} to={`/steps/${encodeURIComponent(w.step_id)}`} />
                        <span className="mono muted">{formatTimestamp(w.commit_ts)}</span>
                      </div>

                      {diffState?.error && (
                        <div className="error-banner" style={{ marginTop: 10, marginBottom: 0, padding: '8px 12px', fontSize: 12.5 }}>
                          {diffState.error}
                        </div>
                      )}

                      {diffState?.data && (
                        <div style={{ marginTop: 10 }}>
                          {diffState.data.retention_expired ? (
                            <div className="alert-panel alert-panel--warning" style={{ padding: '8px 12px', margin: 0, fontSize: 12.5 }}>
                              <Icon name="schedule" size="sm" /> MVCC version retention expired for this timestamp.
                            </div>
                          ) : (
                            <div className="table-wrap">
                              <table className="data-table" style={{ fontSize: 12 }}>
                                <thead>
                                  <tr>
                                    <th>Column</th>
                                    <th>Before (−1µs)</th>
                                    <th>After</th>
                                  </tr>
                                </thead>
                                <tbody>
                                  {(() => {
                                    const keys = Array.from(
                                      new Set([
                                        ...Object.keys(diffState.data.before ?? {}),
                                        ...Object.keys(diffState.data.after ?? {}),
                                        ...(diffState.data.changed_columns ?? []),
                                      ]),
                                    ).sort();
                                    const changed = new Set(diffState.data.changed_columns ?? []);
                                    if (keys.length === 0) {
                                      return (
                                        <tr>
                                          <td colSpan={3} className="muted">No columns returned.</td>
                                        </tr>
                                      );
                                    }
                                    return keys.map((k) => (
                                      <tr key={k} className={changed.has(k) ? 'diff-changed' : ''}>
                                        <td className="mono">{k}</td>
                                        <td className="mono">
                                          {diffState.data!.before == null ? (
                                            <span className="muted">(absent)</span>
                                          ) : (
                                            <CellValue value={diffState.data!.before[k]} maxLen={120} />
                                          )}
                                        </td>
                                        <td className="mono">
                                          {diffState.data!.after == null ? (
                                            <span className="muted">(absent)</span>
                                          ) : (
                                            <CellValue value={diffState.data!.after[k]} maxLen={120} />
                                          )}
                                        </td>
                                      </tr>
                                    ));
                                  })()}
                                </tbody>
                              </table>
                            </div>
                          )}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      </Drawer>
    </div>
  );
}
