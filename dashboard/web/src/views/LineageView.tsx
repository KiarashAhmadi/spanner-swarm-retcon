import { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import dagre from '@dagrejs/dagre';
import {
  Background,
  Controls,
  Handle,
  MarkerType,
  MiniMap,
  Panel,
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
import { edgeLabel, handoffLabel, kindLabel, opLabel, plural, stepName } from '../utils/labels';
import { Dialog } from '../components/Dialog';
import { ErrorBanner, HandoffBadge, IdChip, KindBadge, OpBadge, StepStatusBadge } from '../components/Primitives';
import { StepPicker } from '../components/StepPicker';

type SelectedEntity =
  | { kind: 'step'; data: LineageNode }
  | { kind: 'row'; data: LineageRow }
  | { kind: 'handoff'; data: HandoffRecord };

interface StepNodeData extends Record<string, unknown> {
  step: LineageNode;
  isRoot: boolean;
}

interface AuxNodeData extends Record<string, unknown> {
  entityKind: 'row' | 'handoff';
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

  const quarantined = step.status === 'QUARANTINED';
  return (
    <div className={cls} data-testid={`lineage-node-${step.step_id}`} title={`${stepName(step)}\n${step.step_id}`}>
      <Handle type="target" position={Position.Left} style={{ background: 'var(--md-outline)' }} />
      <div className="rf-title">{stepName(step)}</div>
      <div className="rf-sub">
        {quarantined && <Icon name="lock" size="sm" />}
        <span>{[isRoot ? 'Selected step' : kindLabel(step.kind), quarantined && 'quarantined'].filter(Boolean).join(' · ')}</span>
      </div>
      <Handle type="source" position={Position.Right} style={{ background: 'var(--md-outline)' }} />
    </div>
  );
}

function AuxFlowNode({ data, selected }: NodeProps<Node<AuxNodeData>>) {
  const icon = data.entityKind === 'row' ? 'table_rows' : 'send';
  return (
    <div className={`rf-aux-node ${data.quarantined ? 'quarantined' : ''} ${selected ? 'selected' : ''}`}>
      <Handle type="target" position={Position.Left} style={{ background: 'var(--md-outline)' }} />
      <div className="rf-title" style={{ fontSize: 13 }}>{data.title}</div>
      <div className="rf-sub">
        <Icon name={icon} size="sm" />
        <span>{data.badge} · {data.subtitle}</span>
      </div>
      <Handle type="source" position={Position.Right} style={{ background: 'var(--md-outline)' }} />
    </div>
  );
}

const EDGE_ORDER = ['READ', 'HANDOFF', 'TURN', 'ROW_CARRY'] as const;

const NODE_TYPES = { stepNode: StepFlowNode, auxNode: AuxFlowNode };

const STEP_SIZE = { width: 220, height: 50 };
const AUX_SIZE = { width: 210, height: 48 };

function edgeStyleFor(kind: string, theme: 'dark' | 'light'): { stroke: string; strokeDasharray?: string } {
  const dark = theme === 'dark';
  switch (kind) {
    case 'READ':
      return { stroke: dark ? '#7fcfff' : '#00639b' };
    case 'HANDOFF':
      return { stroke: dark ? '#c9b8ff' : '#6555eb', strokeDasharray: '7 4' };
    case 'ROW_CARRY':
      return { stroke: dark ? '#fdd663' : '#9c5d00', strokeDasharray: '2 4' };
    default:
      return { stroke: dark ? '#8e918f' : '#5f6368' };
  }
}

function buildLayout(
  graph: LineageResponse,
  showRows: boolean,
  showHandoffs: boolean,
  theme: 'dark' | 'light',
): { nodes: Node[]; edges: Edge[] } {
  const g = new dagre.graphlib.Graph();
  g.setDefaultEdgeLabel(() => ({}));
  g.setGraph({ rankdir: 'LR', nodesep: 12, ranksep: 96, marginx: 24, marginy: 24 });

  const nodes: Node[] = [];
  const edges: Edge[] = [];

  for (const s of graph.nodes) {
    const id = `step:${s.step_id}`;
    g.setNode(id, { ...STEP_SIZE });
    nodes.push({
      id,
      type: 'stepNode',
      position: { x: 0, y: 0 },
      ...STEP_SIZE,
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
      style: { stroke: st.stroke, strokeWidth: 1.8, strokeDasharray: st.strokeDasharray },
      markerEnd: { type: MarkerType.ArrowClosed, color: st.stroke, width: 16, height: 16 },
    });
  }

  if (showRows) {
    graph.rows.forEach((r, idx) => {
      const id = `row:${idx}:${tableNameOf(r)}:${r.row_key}`;
      const src = `step:${r.writer_step_id}`;
      if (!g.hasNode(src)) return;
      g.setNode(id, { ...AUX_SIZE });
      g.setEdge(src, id);
      nodes.push({
        id,
        type: 'auxNode',
        position: { x: 0, y: 0 },
        ...AUX_SIZE,
        data: {
          entityKind: 'row',
          title: tableNameOf(r),
          subtitle: formatRowKey(r.row_key),
          badge: opLabel(r.op),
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
      g.setNode(id, { ...AUX_SIZE });
      g.setEdge(src, id);
      nodes.push({
        id,
        type: 'auxNode',
        position: { x: 0, y: 0 },
        ...AUX_SIZE,
        data: {
          entityKind: 'handoff',
          title: `To ${h.to_agent}`,
          subtitle: 'handoff',
          badge: handoffLabel(h.status),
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

  const [pickerOpen, setPickerOpen] = useState(false);
  const [showRows, setShowRows] = useState(false);
  const [showHandoffs, setShowHandoffs] = useState(false);
  const [selected, setSelected] = useState<SelectedEntity | null>(null);

  useEffect(() => {
    setSelected(null);
  }, [activeDb, stepParam]);

  const { data, loading, error, reload } = useAsync(
    (sig) => api.getLineage(stepParam, { direction, max_depth: maxDepth, max_nodes: 200 }, sig),
    [activeDb, stepParam, direction, maxDepth],
    { enabled: Boolean(stepParam.trim()), refreshKey: refreshSeq },
  );

  const root = data?.nodes.find((n) => n.step_id === data.root_step_id);
  const affected = data?.nodes.filter((n) => n.relation === 'downstream').length ?? 0;
  const ledTo = data?.nodes.filter((n) => n.relation === 'upstream').length ?? 0;
  const edgeKinds = EDGE_ORDER.filter((k) => data?.edges.some((e) => e.kind === k));

  const layout = useMemo(() => {
    if (!data) return { nodes: [], edges: [] };
    return buildLayout(data, showRows, showHandoffs, theme);
  }, [data, showRows, showHandoffs, theme]);

  const hasSelected = Boolean(selected);

  useEffect(() => {
    if (layout.nodes.length > 0) {
      let inner: number | undefined;
      const outer = window.setTimeout(() => {
        inner = window.requestAnimationFrame(() => {
          void rf.fitView({ padding: 0.06, maxZoom: 1.15, duration: 220 });
        });
      }, 60);
      return () => {
        window.clearTimeout(outer);
        if (inner !== undefined) window.cancelAnimationFrame(inner);
      };
    }
  }, [layout.nodes.length, stepParam, direction, maxDepth, hasSelected, showRows, showHandoffs, rf]);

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
      {stepParam.trim() && (
      <div className="lineage-toolbar">
        <button
          type="button"
          className="btn btn--sm btn--tonal lineage-root-btn"
          onClick={() => setPickerOpen(true)}
          title="Choose another step"
          data-testid="lineage-change-step"
        >
          <span className="lineage-root-name">{root ? stepName(root) : shortId(stepParam)}</span>
          <Icon name="expand_more" size="sm" />
        </button>

        <TravellingLensTabs
          ariaLabel="Lineage direction"
          testId="lineage-direction-tabs"
          size="compact"
          value={direction}
          onChange={(d) => updateParams({ direction: d })}
          options={[
            { value: 'both', label: 'Everything' },
            { value: 'forward', label: 'What it affected' },
            { value: 'upstream', label: 'What led to it' },
          ]}
        />

        <label className="stack-row" style={{ gap: 6, fontSize: 13 }}>
          <span className="muted">Steps away</span>
          <select
            className="field-select"
            style={{ height: 32, minWidth: 68, padding: '0 8px' }}
            value={maxDepth}
            onChange={(e) => updateParams({ max_depth: Number(e.target.value) })}
            aria-label="How many steps away to show"
          >
            {[0, 2, 5, 10, 15, 25].map((d) => (
              <option key={d} value={d}>{d}</option>
            ))}
          </select>
        </label>

        <div className="stack-row" style={{ gap: 6 }} role="group" aria-label="Also show">
          <button
            type="button"
            className={`chip ${showRows ? 'selected' : ''}`}
            aria-pressed={showRows}
            onClick={() => setShowRows((v) => !v)}
          >
            Show rows ({data?.rows.length ?? 0})
          </button>
          <button
            type="button"
            className={`chip ${showHandoffs ? 'selected' : ''}`}
            aria-pressed={showHandoffs}
            onClick={() => setShowHandoffs((v) => !v)}
          >
            Show handoffs ({data?.handoffs.length ?? 0})
          </button>
        </div>

        {root && root.kind !== 'RETCON' && (
          <button
            type="button"
            className="btn btn--sm btn--danger-tonal"
            onClick={() => openFlagModal(stepParam)}
          >
            <Icon name="flag" size="sm" />
            Flag this step
          </button>
        )}
      </div>
      )}

      {data?.truncated && (
        <div
          className="alert-panel alert-panel--warning"
          style={{ margin: 0, borderRadius: 0, padding: '8px 20px', fontSize: 13 }}
          role="status"
          data-testid="lineage-truncated-banner"
        >
          <Icon name="warning" size="sm" /> Showing the first {data.nodes.length} steps. Choose one direction, or
          select a step and center on it to see more.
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
            <div className="lineage-start">
              <h1 className="page-title">Follow a step’s connections</h1>
              <p className="page-subtitle" style={{ marginBottom: 20 }}>
                Pick a step to see what led to it and everything that built on it.
              </p>
              <StepPicker onPick={(step) => updateParams({ step })} />
            </div>
          ) : loading && !data ? (
            <div className="empty-state" style={{ height: '100%', justifyContent: 'center' }}>
              <div className="muted">Following connections…</div>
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
              {layout.nodes.length > 30 && <MiniMap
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
              />}
              <Panel position="top-left" className="lineage-legend">
                <div data-testid="lineage-summary">
                  {[
                    direction !== 'upstream' && `${plural(affected, 'step')} affected`,
                    direction !== 'forward' && `${plural(ledTo, 'step')} led to it`,
                  ].filter(Boolean).join(' · ')}
                </div>
                {edgeKinds.map((k) => {
                  const st = edgeStyleFor(k, theme);
                  return (
                    <div key={k} className="legend-item" title={k}>
                      <svg width="26" height="8" aria-hidden="true">
                        <line x1="0" y1="4" x2="26" y2="4" stroke={st.stroke} strokeWidth="2" strokeDasharray={st.strokeDasharray} />
                      </svg>
                      {edgeLabel(k)}
                    </div>
                  );
                })}
              </Panel>
            </ReactFlow>
          )}
        </div>

        {selected && (
          <aside className="lineage-inspector" data-testid="lineage-inspector">
            <div className="stack-row" style={{ justifyContent: 'space-between', marginBottom: 14 }}>
              <strong style={{ fontSize: 15 }}>
                {selected.kind === 'step' ? stepName(selected.data) : selected.kind === 'row' ? 'Row' : 'Handoff'}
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
                  <StepStatusBadge status={selected.data.status} />
                  <KindBadge kind={selected.data.kind} />
                </div>
                <div>
                  <div className="meta-item-label">Saved</div>
                  <div>{formatTimestamp(selected.data.commit_ts)}</div>
                </div>
                <div>
                  <div className="meta-item-label">Run</div>
                  <div className="mono" style={{ fontSize: 12.5, wordBreak: 'break-all' }}>{selected.data.run_id}</div>
                </div>
                <div>
                  <div className="meta-item-label">Step ID</div>
                  <IdChip id={selected.data.step_id} />
                </div>
                {selected.data.incident_id && (
                  <Link to={`/incidents/${encodeURIComponent(selected.data.incident_id)}`}>Open its incident</Link>
                )}
                <div className="stack-col" style={{ gap: 8, marginTop: 8 }}>
                  <Link to={`/steps/${encodeURIComponent(selected.data.step_id)}`} className="btn btn--sm btn--tonal">
                    <Icon name="history" size="sm" />
                    See what it did
                  </Link>
                  <button
                    type="button"
                    className="btn btn--sm btn--outlined"
                    onClick={() => updateParams({ step: selected.data.step_id })}
                  >
                    <Icon name="center_focus_strong" size="sm" />
                    Center on this step
                  </button>
                  <button
                    type="button"
                    className="btn btn--sm btn--danger-tonal"
                    onClick={() => openFlagModal(selected.data.step_id)}
                  >
                    <Icon name="flag" size="sm" />
                    Flag this step
                  </button>
                </div>
              </div>
            )}

            {selected.kind === 'row' && (
              <div className="stack-col">
                <div className="stack-row">
                  <OpBadge op={selected.data.op} />
                  {selected.data.quarantined && <StepStatusBadge status="QUARANTINED" />}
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
                  <div className="meta-item-label">Changed by</div>
                  <IdChip id={selected.data.writer_step_id} to={`/steps/${encodeURIComponent(selected.data.writer_step_id)}`} />
                </div>
                <div>
                  <div className="meta-item-label">Changed at</div>
                  <div className="mono">{formatTimestamp(selected.data.commit_ts)}</div>
                </div>
                <Link
                  to={tableRowUrl(tableNameOf(selected.data), selected.data.row_key)}
                  className="btn btn--sm btn--tonal"
                >
                  <Icon name="table_chart" size="sm" />
                  Open row
                </Link>
              </div>
            )}

            {selected.kind === 'handoff' && (
              <div className="stack-col">
                <div><HandoffBadge status={selected.data.status} /></div>
                <div>
                  <div className="meta-item-label">Handoff ID</div>
                  <IdChip id={selected.data.handoff_id} />
                </div>
                <div>
                  <div className="meta-item-label">To</div>
                  <div className="mono">{selected.data.to_agent}</div>
                </div>
                <div>
                  <div className="meta-item-label">Sent by</div>
                  <IdChip id={selected.data.step_id} to={`/steps/${encodeURIComponent(selected.data.step_id)}`} />
                </div>
                {selected.data.consumed_by_step_id && (
                  <div>
                    <div className="meta-item-label">Picked up by</div>
                    <IdChip id={selected.data.consumed_by_step_id} to={`/steps/${encodeURIComponent(selected.data.consumed_by_step_id)}`} />
                  </div>
                )}
                {selected.data.payload !== undefined && (
                  <pre className="code-block">{formatPrettyJson(selected.data.payload)}</pre>
                )}
              </div>
            )}
          </aside>
        )}
      </div>

      <Dialog open={pickerOpen} onClose={() => setPickerOpen(false)} title="Choose a step" wide testId="lineage-picker">
        <StepPicker
          onPick={(step) => {
            setPickerOpen(false);
            updateParams({ step });
          }}
        />
      </Dialog>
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
