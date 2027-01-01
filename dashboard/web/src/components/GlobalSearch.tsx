import { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { useNavigate } from 'react-router-dom';
import { api, ApiError } from '../api/client';
import { useApp } from '../context/AppContext';
import { GlassSurface } from '../glass/GlassSurface';
import { useAsync } from '../hooks/useAsync';
import { tableRowUrl } from '../utils/format';
import { phaseLabel, statusLabel, stepName } from '../utils/labels';
import { Icon } from './Icon';
import { UUID_RE } from './StepPicker';

interface Result {
  key: string;
  icon: string;
  title: string;
  sub?: string;
  run: () => void;
}

const notFound = (err: unknown) => {
  if (err instanceof ApiError && err.status === 404) return null;
  throw err;
};

/** Header search. Looks the ID up first, so results are things that exist rather than guesses. */
export function GlobalSearch() {
  const navigate = useNavigate();
  const { activeDb, openFlagModal } = useApp();
  const [query, setQuery] = useState('');
  const [debounced, setDebounced] = useState('');
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(0);
  const wrapRef = useRef<HTMLDivElement | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [rect, setRect] = useState<DOMRect | null>(null);

  const q = query.trim();

  useEffect(() => {
    const t = window.setTimeout(() => setDebounced(q), 250);
    return () => window.clearTimeout(t);
  }, [q]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const typing =
        document.activeElement && ['INPUT', 'TEXTAREA', 'SELECT'].includes(document.activeElement.tagName);
      if (((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') || (e.key === '/' && !typing)) {
        e.preventDefault();
        inputRef.current?.focus();
        setOpen(true);
      } else if (e.key === 'Escape') {
        setOpen(false);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  // The pill animates to its wider size, so follow it instead of measuring once.
  useEffect(() => {
    const el = wrapRef.current;
    if (!open || !el) return;
    const measure = () => setRect(el.getBoundingClientRect());
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    window.addEventListener('resize', measure);
    return () => {
      ro.disconnect();
      window.removeEventListener('resize', measure);
    };
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      const target = e.target as Node;
      if (wrapRef.current?.contains(target)) return;
      if (document.getElementById('global-search-popover')?.contains(target)) return;
      setOpen(false);
    };
    document.addEventListener('mousedown', onDown);
    return () => document.removeEventListener('mousedown', onDown);
  }, [open]);

  const tables = useAsync((sig) => api.listTables(sig), [activeDb], { enabled: open });
  const lookup = useAsync(
    async (sig) => {
      if (UUID_RE.test(debounced)) {
        const [step, incident] = await Promise.all([
          api.getStep(debounced, sig).catch(notFound),
          api.getIncident(debounced, sig).catch(notFound),
        ]);
        return { step: step?.step ?? null, incident, agent: false };
      }
      const byAgent = await api.listSteps({ agent_id: debounced, limit: 1 }, sig);
      return { step: null, incident: null, agent: byAgent.steps.length > 0 };
    },
    [activeDb, debounced],
    { enabled: open && debounced.length >= 2 },
  );

  const go = (to: string) => () => navigate(to);
  const results: Result[] = [];
  const settled = debounced === q && !lookup.loading;

  if (!q) {
    results.push(
      { key: 'flag', icon: 'flag', title: 'Flag a bad step', sub: 'Preview what it affected first', run: () => openFlagModal() },
      { key: 'incidents', icon: 'shield', title: 'Browse incidents', run: go('/incidents') },
      { key: 'steps', icon: 'history', title: 'Browse steps', run: go('/steps') },
    );
  } else {
    const hit = settled ? lookup.data : null;
    if (hit?.incident) {
      const inc = hit.incident;
      results.push({
        key: 'incident',
        icon: 'shield',
        title: inc.reason || 'Incident',
        sub: `Incident · ${phaseLabel(inc.phase)}`,
        run: go(`/incidents/${encodeURIComponent(inc.incident_id)}`),
      });
    }
    if (hit?.step) {
      const s = hit.step;
      results.push(
        {
          key: 'step',
          icon: 'history',
          title: stepName(s),
          sub: `Step · ${statusLabel(s.status)}`,
          run: go(`/steps/${encodeURIComponent(s.step_id)}`),
        },
        {
          key: 'step-flag',
          icon: 'flag',
          title: 'See what this step affected',
          sub: 'Preview only, nothing changes',
          run: () => openFlagModal(s.step_id),
        },
      );
    }
    if (hit?.agent) {
      results.push({
        key: 'agent',
        icon: 'smart_toy',
        title: `Steps by ${debounced}`,
        sub: 'Agent',
        run: go(`/steps?agent_id=${encodeURIComponent(debounced)}`),
      });
    }
    for (const t of (tables.data?.tables ?? []).filter((t) => t.name.toLowerCase().includes(q.toLowerCase())).slice(0, 5)) {
      results.push({ key: `table-${t.name}`, icon: 'table_chart', title: t.name, sub: 'Table', run: go(tableRowUrl(t.name)) });
    }
    if (!UUID_RE.test(q) && !/\s/.test(q)) {
      results.push({
        key: 'run',
        icon: 'route',
        title: `Look for run “${q}”`,
        sub: 'Shows steps with this exact run ID',
        run: go(`/steps?run_id=${encodeURIComponent(q)}`),
      });
    }
  }

  useEffect(() => setActive(0), [q, results.length]);

  const choose = (r: Result) => {
    setOpen(false);
    setQuery('');
    inputRef.current?.blur();
    r.run();
  };

  return (
    <>
      <div ref={wrapRef} className={`search-pill-wrap ${open ? 'expanded' : ''}`}>
        <GlassSurface material="bar" radius="pill" data-testid="global-search-pill" className="search-pill">
          <Icon name="search" size="sm" />
          <input
            ref={inputRef}
            type="search"
            role="combobox"
            aria-label="Search by ID, agent or table"
            aria-expanded={open}
            aria-controls="global-search-popover"
            aria-activedescendant={open && results[active] ? `search-result-${results[active].key}` : undefined}
            data-testid="global-search-input"
            placeholder="Search"
            title="Search by step or incident ID, agent, run or table"
            value={query}
            onFocus={() => setOpen(true)}
            onChange={(e) => {
              setQuery(e.target.value);
              setOpen(true);
            }}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault();
                if (results.length > 0) {
                  setActive((a) => (a + (e.key === 'ArrowDown' ? 1 : -1) + results.length) % results.length);
                }
              } else if (e.key === 'Enter' && results[active] && (!q || settled)) {
                choose(results[active]);
              }
            }}
          />
          {!open && !query && <span className="search-kbd">/</span>}
        </GlassSurface>
      </div>

      {open &&
        rect &&
        createPortal(
          <GlassSurface
            id="global-search-popover"
            material="overlay"
            radius={20}
            isOverlayPortal
            role="listbox"
            className="search-popover"
            style={{ top: rect.bottom + 8, right: Math.max(16, window.innerWidth - rect.right) }}
          >
            {results.map((r, i) => (
              <button
                key={r.key}
                id={`search-result-${r.key}`}
                type="button"
                role="option"
                aria-selected={i === active}
                className={`search-popover-item ${i === active ? 'active' : ''}`}
                onMouseEnter={() => setActive(i)}
                onClick={() => choose(r)}
                data-testid={`search-result-${r.key}`}
              >
                <Icon name={r.icon} size="sm" />
                <span style={{ flex: 1, minWidth: 0 }}>
                  <span className="picker-title">{r.title}</span>
                  {r.sub && <span className="muted picker-sub">{r.sub}</span>}
                </span>
              </button>
            ))}
            {q && !settled && <div className="muted search-note">Searching…</div>}
            {q && settled && lookup.error && <div className="search-note" role="alert">{lookup.error}</div>}
            {q && settled && !lookup.error && results.length === 0 && (
              <div className="muted search-note">No step or incident has this ID in {activeDb ?? 'this database'}.</div>
            )}
          </GlassSurface>,
          document.body,
        )}
    </>
  );
}
