import { useState } from 'react';
import { Link, useLocation, useSearchParams } from 'react-router-dom';
import { api } from '../api/client';
import { useApp } from '../context/AppContext';
import { TravellingLensTabs } from '../glass/TravellingLensTabs';
import { useAsync } from '../hooks/useAsync';
import {
  formatPrettyJson,
  formatRelative,
  formatRowKey,
  formatTimestamp,
  tableRowUrl,
} from '../utils/format';
import { Icon } from '../components/Icon';
import {
  Badge,
  EmptyState,
  ErrorBanner,
  IdChip,
  PaginationBar,
  policyTone,
  severityTone,
  SkeletonRows,
} from '../components/Primitives';

type GovernanceTab = 'alerts' | 'policies';

const LIMIT = 50;
const ALERT_KINDS = ['', 'QUARANTINED_ROW_MUTATED_EXTERNALLY', 'GUARD_BREACH'] as const;

function defaultTabForPath(pathname: string): GovernanceTab {
  if (pathname.startsWith('/policies')) return 'policies';
  return 'alerts';
}

export function GovernanceView() {
  const { pathname } = useLocation();
  const [params, setParams] = useSearchParams();
  const { activeDb, pollMs, refreshSeq } = useApp();

  const tabParam = params.get('tab');
  const activeTab: GovernanceTab =
    tabParam === 'alerts' || tabParam === 'policies'
      ? tabParam
      : defaultTabForPath(pathname);

  const alertKind = params.get('kind') ?? '';
  const offset = Math.max(0, Number(params.get('offset') ?? '0') || 0);

  const [expandedAlertIds, setExpandedAlertIds] = useState<Record<string, boolean>>({});

  const alertsState = useAsync(
    (sig) =>
      api.listAlerts(
        {
          kind: alertKind || undefined,
          limit: LIMIT,
          offset,
        },
        sig,
      ),
    [activeDb, alertKind, offset],
    { enabled: activeTab === 'alerts', pollMs, refreshKey: refreshSeq },
  );

  const policiesState = useAsync(
    (sig) => api.listPolicies(sig),
    [activeDb],
    { enabled: activeTab === 'policies', pollMs, refreshKey: refreshSeq },
  );

  const updateParam = (key: string, value: string | null) => {
    const sp = new URLSearchParams(params);
    if (value === null) sp.delete(key);
    else sp.set(key, value);
    if (key !== 'offset') sp.delete('offset');
    setParams(sp);
  };

  const switchTab = (next: GovernanceTab) => {
    const sp = new URLSearchParams();
    if (activeDb) sp.set('db', activeDb);
    sp.set('tab', next);
    setParams(sp);
  };

  return (
    <div data-testid="governance-view">
      <div className="page-header">
        <div>
          <h1 className="page-title">Policies &amp; alerts</h1>
          <p className="page-subtitle">
            Inspect read-only guard and quarantine alerts and review per-table recovery policies
            {activeDb ? (
              <>
                {' '}
                for <span className="mono">{activeDb}</span>.
              </>
            ) : (
              '.'
            )}
          </p>
        </div>
        <TravellingLensTabs<GovernanceTab>
          ariaLabel="Governance sections"
          size="compact"
          testId="governance-tabs"
          value={activeTab}
          onChange={switchTab}
          options={[
            {
              value: 'alerts',
              label: 'Alerts',
              icon: 'notifications_active',
              testId: 'gov-tab-alerts',
            },
            {
              value: 'policies',
              label: 'Policies',
              icon: 'policy',
              testId: 'gov-tab-policies',
            },
          ]}
        />
      </div>

      {/* Read-only Alerts tab */}
      {activeTab === 'alerts' && (
        <section data-testid="governance-alerts-section">
          <div className="filter-bar" role="group" aria-label="Filter alerts by kind">
            {ALERT_KINDS.map((k) => (
              <button
                key={k || 'ALL'}
                type="button"
                className={`chip ${alertKind === k ? 'selected' : ''}`}
                aria-pressed={alertKind === k}
                onClick={() => updateParam('kind', k || null)}
                data-testid={`alert-kind-chip-${k || 'ALL'}`}
              >
                {alertKind === k && <Icon name="check" size="sm" />}
                <span>{k || 'All alert kinds'}</span>
              </button>
            ))}
          </div>

          {alertsState.error && <ErrorBanner message={alertsState.error} onRetry={alertsState.reload} />}

          {alertsState.loading && !alertsState.data ? (
            <SkeletonRows rows={5} cols={7} />
          ) : !alertsState.data || alertsState.data.alerts.length === 0 ? (
            <div className="tonal-card">
              <EmptyState
                icon="notifications_off"
                title="No alerts recorded"
                description="External writes to quarantined rows and guard-rule preview breaches appear here."
              />
            </div>
          ) : (
            <>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Severity</th>
                      <th>Kind</th>
                      <th>Target</th>
                      <th>Source / tag</th>
                      <th>Step / incident</th>
                      <th>Created</th>
                      <th>Detail</th>
                    </tr>
                  </thead>
                  <tbody>
                    {alertsState.data.alerts.map((al) => {
                      const expanded = Boolean(expandedAlertIds[al.alert_id]);
                      return (
                        <tr key={al.alert_id} data-testid={`alert-row-${al.alert_id}`}>
                          <td>
                            <Badge tone={severityTone(al.severity)} dot>{al.severity}</Badge>
                          </td>
                          <td className="mono" style={{ fontSize: 12.5 }}>{al.kind}</td>
                          <td className="mono" style={{ fontSize: 12.5 }}>
                            {al.table ? (
                              al.row_key ? (
                                <Link to={tableRowUrl(al.table, al.row_key)}>
                                  {al.table} · {formatRowKey(al.row_key)}
                                </Link>
                              ) : (
                                <Link to={tableRowUrl(al.table)}>{al.table}</Link>
                              )
                            ) : (
                              <span className="muted">—</span>
                            )}
                          </td>
                          <td>
                            <div className="stack-col" style={{ gap: 4 }}>
                              {al.source && <span className="mono" style={{ fontSize: 12 }}>{al.source}</span>}
                              {al.transaction_tag && (
                                <Badge tone="secondary">tag: {al.transaction_tag}</Badge>
                              )}
                              {!al.source && !al.transaction_tag && <span className="muted">—</span>}
                            </div>
                          </td>
                          <td>
                            <div className="stack-col" style={{ gap: 4 }}>
                              {al.step_id && (
                                <IdChip id={al.step_id} to={`/steps/${encodeURIComponent(al.step_id)}`} />
                              )}
                              {al.incident_id && (
                                <IdChip
                                  id={al.incident_id}
                                  to={`/incidents/${encodeURIComponent(al.incident_id)}`}
                                />
                              )}
                              {!al.step_id && !al.incident_id && <span className="muted">—</span>}
                            </div>
                          </td>
                          <td className="mono muted" title={formatTimestamp(al.created_at)}>
                            <div>{formatRelative(al.created_at)}</div>
                            {al.notified_at && (
                              <div style={{ fontSize: 11 }}>notified {formatRelative(al.notified_at)}</div>
                            )}
                          </td>
                          <td>
                            {al.detail !== undefined && al.detail !== null ? (
                              <div className="stack-col" style={{ gap: 4 }}>
                                <button
                                  type="button"
                                  className="btn btn--text btn--sm detail-toggle"
                                  onClick={() =>
                                    setExpandedAlertIds((prev) => ({
                                      ...prev,
                                      [al.alert_id]: !prev[al.alert_id],
                                    }))
                                  }
                                >
                                  <Icon name={expanded ? 'expand_less' : 'info'} size="sm" />
                                  {expanded ? 'Hide' : 'Inspect'}
                                </button>
                                {expanded && (
                                  <pre className="code-block" style={{ maxHeight: 150, maxWidth: 320 }}>
                                    {formatPrettyJson(al.detail)}
                                  </pre>
                                )}
                              </div>
                            ) : (
                              <span className="muted">—</span>
                            )}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
              <PaginationBar
                offset={offset}
                count={alertsState.data.alerts.length}
                limit={LIMIT}
                hasMore={alertsState.data.has_more}
                loading={alertsState.loading}
                onPrev={() => updateParam('offset', String(Math.max(0, offset - LIMIT)))}
                onNext={() => updateParam('offset', String(alertsState.data!.next_offset))}
              />
            </>
          )}
        </section>
      )}

      {/* Read-only Policies tab */}
      {activeTab === 'policies' && (
        <section data-testid="governance-policies-section">
          {policiesState.error && <ErrorBanner message={policiesState.error} onRetry={policiesState.reload} />}

          {policiesState.loading && !policiesState.data ? (
            <SkeletonRows rows={4} cols={4} />
          ) : !policiesState.data || policiesState.data.policies.length === 0 ? (
            <div className="tonal-card">
              <EmptyState
                icon="policy"
                title="No custom table policies configured"
                description="Tables without an explicit row in retcon.TablePolicies default to MVCC_RESTORE. Configure domain policies via retcon.yaml and retcon apply."
              />
            </div>
          ) : (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Table</th>
                    <th>Recovery policy</th>
                    <th>Delta columns</th>
                    <th>Reversal config</th>
                  </tr>
                </thead>
                <tbody>
                  {policiesState.data.policies.map((p) => (
                    <tr key={p.table} data-testid={`policy-row-${p.table}`}>
                      <td className="mono" style={{ fontWeight: 500 }}>
                        <Link to={tableRowUrl(p.table)}>{p.table}</Link>
                      </td>
                      <td>
                        <Badge tone={policyTone(p.policy)}>{p.policy}</Badge>
                      </td>
                      <td>
                        {p.delta_columns && p.delta_columns.length > 0 ? (
                          <div className="stack-row" style={{ gap: 6 }}>
                            {p.delta_columns.map((col) => (
                              <Badge key={col} tone="secondary" className="mono">
                                {col}
                              </Badge>
                            ))}
                          </div>
                        ) : (
                          <span className="muted">—</span>
                        )}
                      </td>
                      <td>
                        {p.reversal_config && Object.keys(p.reversal_config).length > 0 ? (
                          <pre className="code-block" style={{ maxHeight: 140, maxWidth: 420 }}>
                            {formatPrettyJson(p.reversal_config)}
                          </pre>
                        ) : (
                          <span className="muted">—</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}
    </div>
  );
}
