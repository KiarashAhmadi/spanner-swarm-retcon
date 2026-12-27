import { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import dagre from '@dagrejs/dagre';
import {
  Background,
  Controls,
  Handle,
  MarkerType,
  MiniMap,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { api } from '../api/client';
import {
  tableNameOf,
  type ActionRecord,
  type HandoffRecord,
  type LineageDirection,
  type LineageNode,
  type LineageResponse,
  type LineageRow,
} from '../api/types';
import { useApp } from '../context/AppContext';
import { TravellingLensTabs } from '../glass/TravellingLensTabs';
import { useAsync } from '../hooks/useAsync';
import {
  formatPrettyJson,
  formatRowKey,
  formatTimestamp,
  shortId,
  tableRowUrl,
} from '../utils/format';
import { Icon } from '../components/Icon';
import {
  actionStatusTone,
  Badge,
  EmptyState,
  ErrorBanner,
  handoffStatusTone,
  IdChip,
  stepStatusTone,
} from '../components/Primitives';

type SelectedEntity =
  | { kind: 'step'; data: LineageNode }
  | { kind: 'row'; data: LineageRow }
  | { kind: 'handoff'; data: HandoffRecord }
  | { kind: 'action'; data: ActionRecord };

interface StepNodeData extends Record<string, unknown> {
  step: LineageNode;
  isRoot: boolean;
}

interface AuxNodeData extends Record<string, unknown> {
  entityKind: 'row' | 'handoff' | 'action';
  title: string;
  subtitle: string;
  badge: string;
  quarantined?: boolean;
  entity: SelectedEntity;
}

function StepFlowNode({ data, selected }: NodeProps<Node<StepNodeData>>) {
  const { step, isRoot } = data;
  const cls = [
    'rf-step-node',
    step.status === 'QUARANTINED' ? 'quarantined' : '',
    isRoot ? 'root' : '',
    selected ? 'selected' : '',
  ]
    .filter(Boolean)
    .join(' ');

  return (
    <div className={cls} data-testid={`lineage-node-${step.step_id}`}>
      <Handle type="target" position={Position.Left} style={{ background: 'var(--md-outline)' }} />
      <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 4 }}>
        <strong style={{ fontSize: 12.5, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {step.agent_id}
        </strong>
        <Badge tone={stepStatusTone(step.status)}>{isRoot ? 'ROOT' : step.status}</Badge>
      </div>
      <div className="mono muted" style={{ fontSize: 11 }}>
        {shortId(step.step_id)} · #{step.turn_seq} · {step.kind}
      </div>
      <div className="muted" style={{ fontSize: 10.5, marginTop: 3 }}>
        depth {step.depth > 0 ? `+${step.depth}` : step.depth} · {step.relation}
      </div>
      <Handle type="source" position={Position.Right} style={{ background: 'var(--md-outline)' }} />
    </div>
  );
}

function AuxFlowNode({ data, selected }: NodeProps<Node<AuxNodeData>>) {
  const icon = data.entityKind === 'row' ? 'table_rows' : data.entityKind === 'handoff' ? 'send' : 'bolt';
  return (
    <div className={`rf-aux-node ${data.quarantined ? 'quarantined' : ''} ${selected ? 'selected' : ''}`}>
      <Handle type="target" position={Position.Left} style={{ background: 'var(--md-outline)' }} />
      <div className="stack-row" style={{ justifyContent: 'space-between', gap: 6 }}>
        <span className="stack-row" style={{ gap: 4, minWidth: 0 }}>
          <Icon name={icon} size="sm" />
          <strong className="mono" style={{ fontSize: 11, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {data.title}
          </strong>
        </span>
        <Badge tone={data.quarantined ? 'error' : 'neutral'}>{data.badge}</Badge>
      </div>
      <div className="mono muted" style={{ fontSize: 10.5, marginTop: 3, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
        {data.subtitle}
      </div>
      <Handle type="source" position={Position.Right} style={{ background: 'var(--md-outline)' }} />
    </div>
  );
}

const NODE_TYPES = { stepNode: StepFlowNode, auxNode: AuxFlowNode };

function edgeStyleFor(kind: string, theme: 'dark' | 'light'): { stroke: string; strokeDasharray?: string; label: string } {
  const dark = theme === 'dark';
  switch (kind) {
    case 'READ':
      return { stroke: dark ? '#7fcfff' : '#00639b', label: 'READ' };
    case 'TURN':
      return { stroke: dark ? '#8e918f' : '#5f6368', label: 'TURN' };
    case 'HANDOFF':
      return { stroke: dark ? '#a8c7fa' : '#0b57d0', strokeDasharray: '6 3', label: 'HANDOFF' };
    case 'ROW_CARRY':
      return { stroke: dark ? '#fdd663' : '#9c5d00', strokeDasharray: '3 3', label: 'ROW_CARRY' };
    default:
      return { stroke: dark ? '#8e918f' : '#5f6368', label: kind };
  }
}

function buildLayout(
  graph: LineageResponse,
  showRows: boolean,
  showHandoffs: boolean,
  showActions: boolean,
  theme: 'dark' | 'light',
): { nodes: Node[]; edges: Edge[] } {
  const g = new dagre.graphlib.Graph();
  g.setDefaultEdgeLabel(() => ({}));
  g.setGraph({ rankdir: 'LR', nodesep: 38, ranksep: 92, marginx: 24, marginy: 24 });

  const nodes: Node[] = [];
  const edges: Edge[] = [];

  for (const s of graph.nodes) {
    const id = `step:${s.step_id}`;
    g.setNode(id, { width: 230, height: 82 });
    nodes.push({
      id,
      type: 'stepNode',
      position: { x: 0, y: 0 },
      data: { step: s, isRoot: s.step_id === graph.root_step_id },
    });
  }

  for (const e of graph.edges) {
    const src = `step:${e.source}`;
    const dst = `step:${e.target}`;
    if (!g.hasNode(src) || !g.hasNode(dst)) continue;
    g.setEdge(src, dst);
    const st = edgeStyleFor(e.kind, theme);
    edges.push({
      id: `edge:${e.id}`,
      source: src,
      target: dst,
      label: st.label,
      style: { stroke: st.stroke, strokeWidth: e.kind === 'ROW_CARRY' ? 2 : 1.6, strokeDasharray: st.strokeDasharray },
      labelStyle: { fill: st.stroke, fontSize: 10, fontFamily: 'var(--font-mono)', fontWeight: 500 },
      labelBgStyle: { fill: 'var(--md-surface-container-lowest)', fillOpacity: 0.85 },
      markerEnd: { type: MarkerType.ArrowClosed, color: st.stroke, width: 16, height: 16 },
      animated: e.kind === 'ROW_CARRY',
    });
  }

  if (showRows) {
    graph.rows.forEach((r, idx) => {
      const id = `row:${idx}:${tableNameOf(r)}:${r.row_key}`;
      const src = `step:${r.writer_step_id}`;
      if (!g.hasNode(src)) return;
      g.setNode(id, { width: 200, height: 58 });
      g.setEdge(src, id);
      nodes.push({
        id,
        type: 'auxNode',
        position: { x: 0, y: 0 },
        data: {
          entityKind: 'row',
          title: tableNameOf(r),
          subtitle: formatRowKey(r.row_key),
          badge: r.op,
          quarantined: r.quarantined,
          entity: { kind: 'row', data: r },
        },
      });
      edges.push({
        id: `re:${id}`,
        source: src,
        target: id,
        style: { stroke: r.quarantined ? '#f2b8b5' : '#6dd58c', strokeDasharray: '4 4', strokeWidth: 1.2 },
      });
    });
  }

  if (showHandoffs) {
    graph.handoffs.forEach((h) => {
      const id = `handoff:${h.handoff_id}`;
      const src = `step:${h.step_id}`;
      if (!g.hasNode(src)) return;
      g.setNode(id, { width: 200, height: 58 });
      g.setEdge(src, id);
      nodes.push({
        id,
        type: 'auxNode',
        position: { x: 0, y: 0 },
        data: {
          entityKind: 'handoff',
          title: `→ ${h.to_agent}`,
          subtitle: shortId(h.handoff_id),
          badge: h.status,
          quarantined: h.status === 'CANCELLED',
          entity: { kind: 'handoff', data: h },
        },
      });
      edges.push({
        id: `he:${id}`,
        source: src,
        target: id,
        style: { stroke: '#a8c7fa', strokeDasharray: '4 4', strokeWidth: 1.2 },
      });
    });
  }

  if (showActions) {
    graph.actions.forEach((a) => {
      const id = `action:${a.action_id}`;
      const src = `step:${a.step_id}`;
      if (!g.hasNode(src)) return;
      g.setNode(id, { width: 200, height: 58 });
      g.setEdge(src, id);
      nodes.push({
        id,
        type: 'auxNode',
        position: { x: 0, y: 0 },
        data: {
          entityKind: 'action',
          title: a.action_type,
          subtitle: shortId(a.action_id),
          badge: a.status,
          quarantined: a.status === 'COMPENSATION_REQUIRED',
          entity: { kind: 'action', data: a },
        },
      });
      edges.push({
        id: `ae:${id}`,
        source: src,
        target: id,
        style: { stroke: '#fdd663', strokeDasharray: '4 4', strokeWidth: 1.2 },
      });
    });
  }

  dagre.layout(g);

  for (const n of nodes) {
    const pos = g.node(n.id);
    if (pos) {
      n.position = { x: pos.x - pos.width / 2, y: pos.y - pos.height / 2 };
    }
  }

  return { nodes, edges };
}

function LineageInner() {
  const [params, setParams] = useSearchParams();
  const { activeDb, theme, refreshSeq, openFlagModal } = useApp();
  const rf = useReactFlow();

  const stepParam = params.get('step') ?? '';
  const dirParam = (params.get('direction') as LineageDirection | null) ?? 'both';
  const direction: LineageDirection =
    dirParam === 'forward' || dirParam === 'upstream' || dirParam === 'both' ? dirParam : 'both';
  const rawDepth = params.get('max_depth');
  const parsedDepth = rawDepth === null || rawDepth === '' ? 10 : Number(rawDepth);
  const maxDepth = Math.min(25, Math.max(0, Number.isFinite(parsedDepth) ? parsedDepth : 10));

  const [inputStep, setInputStep] = useState(stepParam);
  const [showRows, setShowRows] = useState(false);
  const [showHandoffs, setShowHandoffs] = useState(false);
  const [showActions, setShowActions] = useState(false);
  const [selected, setSelected] = useState<SelectedEntity | null>(null);

  useEffect(() => {
    setInputStep(stepParam);
  }, [stepParam]);

  useEffect(() => {
    setSelected(null);
  }, [activeDb]);

  const { data, loading, error, reload } = useAsync(
    (sig) => api.getLineage(stepParam, { direction, max_depth: maxDepth, max_nodes: 200 }, sig),
    [activeDb, stepParam, direction, maxDepth],
    { enabled: Boolean(stepParam.trim()), refreshKey: refreshSeq },
  );

  // Recent steps quick picker when no step is entered yet
  const recentSteps = useAsync(
    (sig) => api.listSteps({ limit: 8 }, sig),
    [activeDb],
    { enabled: !stepParam.trim(), refreshKey: refreshSeq },
  );

  const layout = useMemo(() => {
    if (!data) return { nodes: [], edges: [] };
    return buildLayout(data, showRows, showHandoffs, showActions, theme);
  }, [data, showRows, showHandoffs, showActions, theme]);

  const hasSelected = Boolean(selected);

  useEffect(() => {
    if (layout.nodes.length > 0) {
      let inner: number | undefined;
      const outer = window.setTimeout(() => {
        inner = window.requestAnimationFrame(() => {
          void rf.fitView({ padding: 0.16, duration: 220 });
        });
      }, 60);
      return () => {
        window.clearTimeout(outer);
        if (inner !== undefined) window.cancelAnimationFrame(inner);
      };
    }
  }, [layout.nodes.length, stepParam, direction, maxDepth, hasSelected, showRows, showHandoffs, showActions, rf]);

  const updateParams = (patch: Record<string, string | number>) => {
    const sp = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v === '') sp.delete(k);
      else sp.set(k, String(v));
    }
    setParams(sp);
  };

  const onNodeClick = useCallback((_: React.MouseEvent, node: Node) => {
    if (node.type === 'stepNode') {
      setSelected({ kind: 'step', data: (node.data as StepNodeData).step });
    } else if (node.type === 'auxNode') {
      setSelected((node.data as AuxNodeData).entity);
    }
  }, []);

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100%' }} data-testid="lineage-view">
      <div className="lineage-toolbar">
        <form
          className="stack-row"
          onSubmit={(e) => {
            e.preventDefault();
            if (inputStep.trim()) updateParams({ step: inputStep.trim() });
          }}
        >
          <input
            className="field-input mono"
            style={{ width: 240 }}
            placeholder="Enter step ID…"
            aria-label="Root step ID"
            data-testid="lineage-step-input"
            value={inputStep}
            onChange={(e) => setInputStep(e.target.value)}
          />
          <button type="submit" className="btn btn--sm btn--filled" data-testid="lineage-load-btn">
            <Icon name="search" size="sm" />
            Trace
          </button>
        </form>

        <TravellingLensTabs
          ariaLabel="Lineage direction"
          testId="lineage-direction-tabs"
          size="compact"
          value={direction}
          onChange={(d) => updateParams({ direction: d })}
          options={[
            { value: 'both', label: 'Both' },
            { value: 'forward', label: 'Forward' },
            { value: 'upstream', label: 'Upstream' },
          ]}
        />

        <label className="stack-row" style={{ gap: 6, fontSize: 13 }}>
          <span className="muted">Depth</span>
          <select
            className="field-select"
            style={{ height: 32, minWidth: 68, padding: '0 8px' }}
            value={maxDepth}
            onChange={(e) => updateParams({ max_depth: Number(e.target.value) })}
            aria-label="Maximum traversal depth"
          >
            {[0, 2, 5, 10, 15, 25].map((d) => (
              <option key={d} value={d}>{d}</option>
            ))}
          </select>
        </label>

        <div className="stack-row" style={{ gap: 6 }} role="group" aria-label="Expand entities onto graph">
          <button
            type="button"
            className={`chip ${showRows ? 'selected' : ''}`}
            aria-pressed={showRows}
            onClick={() => setShowRows((v) => !v)}
          >
            Rows ({data?.rows.length ?? 0})
          </button>
          <button
            type="button"
            className={`chip ${showHandoffs ? 'selected' : ''}`}
            aria-pressed={showHandoffs}
            onClick={() => setShowHandoffs((v) => !v)}
          >
            Handoffs ({data?.handoffs.length ?? 0})
          </button>
          <button
            type="button"
            className={`chip ${showActions ? 'selected' : ''}`}
            aria-pressed={showActions}
            onClick={() => setShowActions((v) => !v)}
          >
            Actions ({data?.actions.length ?? 0})
          </button>
        </div>

        {stepParam && (
          <button
            type="button"
            className="btn btn--sm btn--danger-tonal"
            onClick={() => openFlagModal(stepParam)}
          >
            <Icon name="shield" size="sm" />
            Preview / flag root
          </button>
        )}
      </div>

      {data?.truncated && (
        <div
          className="alert-panel alert-panel--warning"
          style={{ margin: 0, borderRadius: 0, padding: '8px 20px', fontSize: 13 }}
          role="status"
          data-testid="lineage-truncated-banner"
        >
          <Icon name="warning" size="sm" /> Graph truncated at {data.nodes.length} nodes (depth cap {maxDepth}).
          Narrow direction or inspect a downstream step to continue tracing.
        </div>
      )}

      {error && (
        <div style={{ padding: 16 }}>
          <ErrorBanner message={error} onRetry={reload} />
        </div>
      )}

      <div className="lineage-layout">
        <div className="lineage-canvas">
          {!stepParam.trim() ? (
            <div style={{ padding: 32, maxWidth: 680, margin: '40px auto' }}>
              <EmptyState
                icon="account_tree"
                title="Explore causal lineage"
                description="Enter any step ID above, or pick a recent step below to render its upstream and downstream causal cone."
              />
              {recentSteps.data && recentSteps.data.steps.length > 0 && (
                <div className="tonal-card" style={{ marginTop: 12 }}>
                  <div className="section-title" style={{ fontSize: 14 }}>Recent steps</div>
                  <div className="stack-row" style={{ flexWrap: 'wrap', gap: 8 }}>
                    {recentSteps.data.steps.map((s) => (
                      <button
                        key={s.step_id}
                        type="button"
                        className="chip"
                        onClick={() => updateParams({ step: s.step_id })}
                      >
                        <span style={{ fontWeight: 500 }}>{s.agent_id}</span>
                        <span className="mono muted">{shortId(s.step_id)}</span>
                        {s.status === 'QUARANTINED' && <Badge tone="error">Q</Badge>}
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>
          ) : loading && !data ? (
            <div className="empty-state" style={{ height: '100%', justifyContent: 'center' }}>
              <div className="muted">Traversing causal graph…</div>
            </div>
          ) : (
            <ReactFlow
              nodes={layout.nodes}
              edges={layout.edges}
              nodeTypes={NODE_TYPES}
              onNodeClick={onNodeClick}
              onPaneClick={() => setSelected(null)}
              fitView
              minZoom={0.2}
              maxZoom={1.8}
              proOptions={{ hideAttribution: true }}
            >
              <Background gap={24} size={1} color="rgba(168, 199, 250, 0.14)" />
              <Controls showInteractive={false} />
              <MiniMap
                bgColor={theme === 'dark' ? '#131820' : '#f3f6fc'}
                maskColor={theme === 'dark' ? 'rgba(8, 11, 16, 0.72)' : 'rgba(220, 230, 245, 0.65)'}
                nodeColor={(n) => {
                  if (n.type === 'stepNode') {
                    const d = n.data as StepNodeData;
                    if (d.isRoot) return '#a8c7fa';
                    return d.step.status === 'QUARANTINED' ? '#f2b8b5' : '#6dd58c';
                  }
                  return '#8e918f';
                }}
              />
            </ReactFlow>
          )}
        </div>

        {selected && (
          <aside className="lineage-inspector" data-testid="lineage-inspector">
            <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 14 }}>
              <strong style={{ fontSize: 15 }}>
                {selected.kind.charAt(0).toUpperCase() + selected.kind.slice(1)} details
              </strong>
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={() => setSelected(null)}
                aria-label="Close inspector"
              >
                <Icon name="close" size="sm" />
              </button>
            </div>

            {selected.kind === 'step' && (
              <div className="stack-col">
                <div className="stack-row">
                  <Badge tone={stepStatusTone(selected.data.status)} dot>{selected.data.status}</Badge>
                  <Badge>{selected.data.kind}</Badge>
                  <Badge tone="secondary">{selected.data.relation}</Badge>
                </div>
                <div>
                  <div className="meta-item-label">Step ID</div>
                  <IdChip id={selected.data.step_id} full />
                </div>
                <div>
                  <div className="meta-item-label">Agent / run</div>
                  <div>{selected.data.agent_id} · turn #{selected.data.turn_seq}</div>
                  <div className="mono muted" style={{ fontSize: 12 }}>{selected.data.run_id}</div>
                </div>
                <div>
                  <div className="meta-item-label">Committed</div>
                  <div className="mono">{formatTimestamp(selected.data.commit_ts)}</div>
                </div>
                {selected.data.incident_id && (
                  <div>
                    <div className="meta-item-label">Incident</div>
                    <IdChip
                      id={selected.data.incident_id}
                      to={`/incidents/${encodeURIComponent(selected.data.incident_id)}`}
                    />
                  </div>
                )}
                <div className="stack-col" style={{ gap: 8, marginTop: 8 }}>
                  <Link to={`/steps/${encodeURIComponent(selected.data.step_id)}`} className="btn btn--sm btn--tonal">
                    <Icon name="history" size="sm" />
                    Inspect step
                  </Link>
                  <button
                    type="button"
                    className="btn btn--sm btn--outlined"
                    onClick={() => updateParams({ step: selected.data.step_id })}
                  >
                    <Icon name="center_focus_strong" size="sm" />
                    Re-root graph here
                  </button>
                  <button
                    type="button"
                    className="btn btn--sm btn--danger-tonal"
                    onClick={() => openFlagModal(selected.data.step_id)}
                  >
                    <Icon name="shield" size="sm" />
                    Preview / flag step
                  </button>
                </div>
              </div>
            )}

            {selected.kind === 'row' && (
              <div className="stack-col">
                <div className="stack-row">
                  <Badge tone={selected.data.quarantined ? 'error' : 'success'}>
                    {selected.data.quarantined ? 'QUARANTINED' : 'CLEAN'}
                  </Badge>
                  <Badge>{selected.data.op}</Badge>
                </div>
                <div>
                  <div className="meta-item-label">Table</div>
                  <div className="mono">{tableNameOf(selected.data)}</div>
                </div>
                <div>
                  <div className="meta-item-label">Row key</div>
                  <div className="mono">{formatRowKey(selected.data.row_key)}</div>
                </div>
                <div>
                  <div className="meta-item-label">Writer step</div>
                  <IdChip id={selected.data.writer_step_id} to={`/steps/${encodeURIComponent(selected.data.writer_step_id)}`} />
                </div>
                <div>
                  <div className="meta-item-label">Commit timestamp</div>
                  <div className="mono">{formatTimestamp(selected.data.commit_ts)}</div>
                </div>
                <Link
                  to={tableRowUrl(tableNameOf(selected.data), selected.data.row_key)}
                  className="btn btn--sm btn--tonal"
                >
                  <Icon name="table_chart" size="sm" />
                  Open row history
                </Link>
              </div>
            )}

            {selected.kind === 'handoff' && (
              <div className="stack-col">
                <Badge tone={handoffStatusTone(selected.data.status)}>{selected.data.status}</Badge>
                <div>
                  <div className="meta-item-label">Handoff ID</div>
                  <IdChip id={selected.data.handoff_id} full />
                </div>
                <div>
                  <div className="meta-item-label">To agent</div>
                  <div className="mono">{selected.data.to_agent}</div>
                </div>
                <div>
                  <div className="meta-item-label">Sender step</div>
                  <IdChip id={selected.data.step_id} to={`/steps/${encodeURIComponent(selected.data.step_id)}`} />
                </div>
                {selected.data.consumed_by_step_id && (
                  <div>
                    <div className="meta-item-label">Consumed by</div>
                    <IdChip id={selected.data.consumed_by_step_id} to={`/steps/${encodeURIComponent(selected.data.consumed_by_step_id)}`} />
                  </div>
                )}
                {selected.data.payload !== undefined && (
                  <pre className="code-block">{formatPrettyJson(selected.data.payload)}</pre>
                )}
              </div>
            )}

            {selected.kind === 'action' && (
              <div className="stack-col">
                <Badge tone={actionStatusTone(selected.data.status)}>{selected.data.status}</Badge>
                <div>
                  <div className="meta-item-label">Action type</div>
                  <div className="mono">{selected.data.action_type}</div>
                </div>
                <div>
                  <div className="meta-item-label">Action ID</div>
                  <IdChip id={selected.data.action_id} full />
                </div>
                <div>
                  <div className="meta-item-label">Step</div>
                  <IdChip id={selected.data.step_id} to={`/steps/${encodeURIComponent(selected.data.step_id)}`} />
                </div>
                <div>
                  <div className="meta-item-label">Hold until</div>
                  <div className="mono">{formatTimestamp(selected.data.hold_until)}</div>
                </div>
                {selected.data.payload !== undefined && (
                  <pre className="code-block">{formatPrettyJson(selected.data.payload)}</pre>
                )}
              </div>
            )}
          </aside>
        )}
      </div>
    </div>
  );
}

export function LineageView() {
  return (
    <ReactFlowProvider>
      <LineageInner />
    </ReactFlowProvider>
  );
}
