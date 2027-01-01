import React, { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { useApp, type PollIntervalMs } from '../context/AppContext';
import { BackdropArtwork } from '../glass/BackdropArtwork';
import { GlassSurface } from '../glass/GlassSurface';
import { TravellingLensTabs } from '../glass/TravellingLensTabs';
import { api } from '../api/client';
import { useAsync } from '../hooks/useAsync';
import { FlagModal } from './FlagModal';
import { GlobalSearch } from './GlobalSearch';
import { Icon } from './Icon';
import { Badge } from './Primitives';

type NavKey = 'overview' | 'incidents' | 'lineage' | 'steps' | 'tables' | 'governance';

const NAV_ITEMS: Array<{ key: NavKey; label: string; icon: string; path: string }> = [
  { key: 'overview', label: 'Overview', icon: 'dashboard', path: '/' },
  { key: 'incidents', label: 'Incidents', icon: 'shield', path: '/incidents' },
  { key: 'steps', label: 'Steps', icon: 'history', path: '/steps' },
  { key: 'lineage', label: 'Lineage', icon: 'account_tree', path: '/lineage' },
  { key: 'tables', label: 'Tables', icon: 'table_chart', path: '/tables' },
  { key: 'governance', label: 'Alerts', icon: 'notifications_active', path: '/alerts' },
];

const POLL_OPTIONS: Array<{ value: PollIntervalMs; label: string }> = [
  { value: 0, label: 'Off' },
  { value: 5000, label: 'Every 5s' },
  { value: 15000, label: 'Every 15s' },
  { value: 30000, label: 'Every 30s' },
];

function activeNavKey(pathname: string): NavKey {
  if (pathname.startsWith('/incidents')) return 'incidents';
  if (pathname.startsWith('/lineage')) return 'lineage';
  if (pathname.startsWith('/steps')) return 'steps';
  if (pathname.startsWith('/tables')) return 'tables';
  if (
    pathname.startsWith('/governance') ||
    pathname.startsWith('/policies') ||
    pathname.startsWith('/alerts')
  ) {
    return 'governance';
  }
  return 'overview';
}

export function Shell({ children }: { children: React.ReactNode }) {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const {
    theme,
    toggleTheme,
    sweeping,
    me,
    healthy,
    databases,
    activeDb,
    selectDatabase,
    pollMs,
    setPollMs,
    refreshSeq,
    triggerRefresh,
    openFlagModal,
  } = useApp();

  const currentNav = activeNavKey(pathname);
  const [pollOpen, setPollOpen] = useState(false);
  const [dbOpen, setDbOpen] = useState(false);
  const pollBtnRef = useRef<HTMLButtonElement | null>(null);
  const dbBtnRef = useRef<HTMLButtonElement | null>(null);
  const mobileDbBtnRef = useRef<HTMLButtonElement | null>(null);
  const [pollRect, setPollRect] = useState<DOMRect | null>(null);
  const [dbRect, setDbRect] = useState<DOMRect | null>(null);

  // Incidents waiting on a person, shown on the Incidents tab from every page.
  const overview = useAsync((sig) => api.getOverview(sig), [activeDb], {
    enabled: databases.length === 0 || Boolean(activeDb),
    pollMs,
    refreshKey: refreshSeq,
  });
  const phases = overview.data?.incidents_by_phase;
  const waiting = (phases?.REVIEW ?? 0) + (phases?.CONTAINED ?? 0);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      setPollOpen(false);
      setDbOpen(false);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  useEffect(() => {
    if (pollOpen && pollBtnRef.current) {
      setPollRect(pollBtnRef.current.getBoundingClientRect());
    }
  }, [pollOpen]);

  // Close popovers on outside click
  useEffect(() => {
    if (!pollOpen && !dbOpen) return;
    const onDown = (e: MouseEvent) => {
      const target = e.target as Node;
      if (pollOpen && pollBtnRef.current && !pollBtnRef.current.contains(target)) {
        const pop = document.getElementById('poll-menu-popover');
        if (!pop || !pop.contains(target)) setPollOpen(false);
      }
      if (
        dbOpen &&
        (!dbBtnRef.current || !dbBtnRef.current.contains(target)) &&
        (!mobileDbBtnRef.current || !mobileDbBtnRef.current.contains(target))
      ) {
        const pop = document.getElementById('db-selector-popover');
        if (!pop || !pop.contains(target)) setDbOpen(false);
      }
    };
    document.addEventListener('mousedown', onDown);
    return () => document.removeEventListener('mousedown', onDown);
  }, [pollOpen, dbOpen]);

  const toggleDbMenu = (btn: HTMLButtonElement | null) => {
    if (dbOpen) {
      setDbOpen(false);
      return;
    }
    if (btn) setDbRect(btn.getBoundingClientRect());
    setDbOpen(true);
  };

  const isFlush = pathname === '/lineage' || pathname.startsWith('/lens-check');

  return (
    <>
      <BackdropArtwork theme={theme} />
      {sweeping && <div className="theme-sweep" aria-hidden="true" />}

      <div className="app-shell">
        {/* Wide floating header row (no glass container of its own — separate floating islands!) */}
        <header className="top-row" aria-label="Primary navigation">
          <div className="top-row-left">
            <Link to="/" className="brand-link" data-testid="brand-link">
              <span className="brand-mark" aria-hidden="true">
                <Icon name="rebase_edit" size="sm" filled />
              </span>
              <span className="brand-name">Retcon</span>
            </Link>

            {databases.length > 0 && (
              <GlassSurface material="bar" radius="pill" data-testid="db-selector-pill" className="db-selector-pill">
                <button
                  ref={dbBtnRef}
                  type="button"
                  className="db-selector-btn"
                  onClick={() => toggleDbMenu(dbBtnRef.current)}
                  aria-haspopup="menu"
                  aria-expanded={dbOpen}
                  aria-label="Select Spanner database"
                  title={activeDb ? `Database: ${activeDb}` : 'Select database'}
                  data-testid="db-selector-btn"
                >
                  <Icon name="database" size="sm" />
                  <span className="db-selector-label mono">{activeDb ?? databases[0]?.id ?? ''}</span>
                  <Icon name={dbOpen ? 'expand_less' : 'expand_more'} size="sm" />
                </button>
              </GlassSurface>
            )}

            <TravellingLensTabs
              ariaLabel="Console views"
              testId="main-nav-tabs"
              floating
              value={currentNav}
              onChange={(key) => {
                const target = NAV_ITEMS.find((i) => i.key === key);
                if (target) navigate(target.path);
              }}
              options={NAV_ITEMS.map((i) => ({
                value: i.key,
                label: i.label,
                icon: i.icon,
                badge: i.key === 'incidents' ? waiting : undefined,
                testId: `nav-${i.key}`,
              }))}
            />
          </div>

          <div className="top-row-right">
            <GlobalSearch />

            {/* Utility pill cluster (single Bar glass wrapping plain/solid controls — no glass inside glass) */}
            <GlassSurface material="bar" radius="pill" data-testid="utility-bar" className="utility-bar">
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={triggerRefresh}
                aria-label="Refresh data"
                title="Refresh now"
                data-testid="refresh-btn"
              >
                <Icon name="refresh" size="sm" />
              </button>
              <button
                ref={pollBtnRef}
                type="button"
                className="btn btn--sm btn--subtle tabular"
                style={{ padding: '0 8px', fontSize: 12 }}
                onClick={() => setPollOpen((o) => !o)}
                aria-haspopup="menu"
                aria-expanded={pollOpen}
                aria-label={pollMs === 0 ? 'Auto-refresh is off' : `Auto-refresh every ${pollMs / 1000} seconds`}
                title={pollMs === 0 ? 'Auto-refresh is off' : `Auto-refresh every ${pollMs / 1000} seconds`}
                data-testid="poll-selector-btn"
              >
                <Icon name="schedule" size="sm" />
                <span>{pollMs === 0 ? 'Off' : `${pollMs / 1000}s`}</span>
              </button>
              <span className="utility-divider" aria-hidden="true" />
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={toggleTheme}
                aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                title={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                data-testid="theme-toggle-btn"
              >
                <Icon name={theme === 'dark' ? 'light_mode' : 'dark_mode'} size="sm" />
              </button>
              <span className="utility-divider" aria-hidden="true" />
              <div
                className="operator-pill"
                title={me ? `${me.email} (${me.auth_mode.toUpperCase()})` : 'Checking identity…'}
                data-testid="operator-pill"
              >
                <span
                  aria-label={healthy === false ? 'Coordinator unreachable' : 'Coordinator healthy'}
                  style={{
                    width: 7,
                    height: 7,
                    borderRadius: 9999,
                    background:
                      healthy === false
                        ? 'var(--md-error)'
                        : healthy === true
                          ? 'var(--md-tertiary)'
                          : 'var(--md-outline)',
                    flexShrink: 0,
                  }}
                />
                <span className="operator-email">{me?.email ?? 'Operator'}</span>
                {me && (
                  <Badge tone={me.auth_mode === 'iap' ? 'success' : 'secondary'}>
                    {me.auth_mode === 'iap' ? 'IAP' : 'Dev'}
                  </Badge>
                )}
              </div>
            </GlassSurface>
          </div>
        </header>

        {/* Mobile top bar */}
        <div className="mobile-top-bar">
          <GlassSurface material="bar" radius="pill" className="mobile-top-bar-inner" data-testid="mobile-top-bar">
            <Link to="/" className="brand-link" style={{ paddingLeft: 0 }}>
              <span className="brand-mark" aria-hidden="true">
                <Icon name="rebase_edit" size="sm" filled />
              </span>
              <span>Retcon</span>
            </Link>
            <div className="stack-row" style={{ gap: 2 }}>
              {databases.length > 0 && (
                <button
                  ref={mobileDbBtnRef}
                  type="button"
                  className="btn btn--sm btn--subtle mono"
                  style={{ padding: '0 8px', fontSize: 12, maxWidth: 130 }}
                  onClick={() => toggleDbMenu(mobileDbBtnRef.current)}
                  aria-haspopup="menu"
                  aria-expanded={dbOpen}
                  aria-label="Select Spanner database"
                >
                  <Icon name="database" size="sm" />
                  <span className="db-selector-label">{activeDb ?? databases[0]?.id ?? ''}</span>
                </button>
              )}
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={() => openFlagModal()}
                aria-label="Flag a bad step"
              >
                <Icon name="flag" size="sm" />
              </button>
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={triggerRefresh}
                aria-label="Refresh data"
              >
                <Icon name="refresh" size="sm" />
              </button>
              <button
                type="button"
                className="btn btn--icon btn--sm btn--subtle"
                onClick={toggleTheme}
                aria-label="Toggle theme"
              >
                <Icon name={theme === 'dark' ? 'light_mode' : 'dark_mode'} size="sm" />
              </button>
            </div>
          </GlassSurface>
        </div>

        {/* Independent scrollable content sheet sliding underneath the floating glass */}
        <main className="app-scroll" data-testid="app-scroll">
          {pathname.startsWith('/lens-check') ? (
            children
          ) : (
            <div className={`content-sheet ${isFlush ? 'content-sheet--flush' : ''}`}>{children}</div>
          )}
        </main>

        {/* Mobile floating bottom dock */}
        <nav className="mobile-dock-wrap" aria-label="Mobile navigation">
          <GlassSurface material="bar" radius="pill" className="mobile-dock" data-testid="mobile-dock">
            {NAV_ITEMS.map((item) => {
              const active = item.key === currentNav;
              return (
                <Link
                  key={item.key}
                  to={item.path}
                  className={`mobile-dock-item ${active ? 'active' : ''}`}
                  aria-current={active ? 'page' : undefined}
                >
                  <span className="mobile-dock-pill">
                    <Icon name={item.icon} filled={active} size="sm" />
                  </span>
                  <span>{item.label}</span>
                </Link>
              );
            })}
          </GlassSurface>
        </nav>
      </div>

      {/* Database selector popover (Overlay glass portal) */}
      {dbOpen &&
        dbRect &&
        createPortal(
          <GlassSurface
            id="db-selector-popover"
            material="overlay"
            radius={16}
            isOverlayPortal
            role="menu"
            aria-label="Registered databases"
            data-testid="db-selector-menu"
            className="popover-menu"
            style={{
              top: dbRect.bottom + 8,
              left: Math.max(12, Math.min(dbRect.left, window.innerWidth - 240)),
              minWidth: 220,
            }}
          >
            {databases.map((db) => {
              const selected = db.id === activeDb;
              return (
                <button
                  key={db.id}
                  type="button"
                  role="menuitemradio"
                  aria-checked={selected}
                  data-testid={`db-option-${db.id}`}
                  className={`popover-menu-item ${selected ? 'selected' : ''}`}
                  onClick={() => {
                    selectDatabase(db.id);
                    setDbOpen(false);
                  }}
                >
                  <span className="stack-row" style={{ gap: 8, minWidth: 0 }}>
                    <Icon name="database" size="sm" />
                    <span className="mono" style={{ overflow: 'hidden', textOverflow: 'ellipsis' }}>
                      {db.id}
                    </span>
                    {db.default && <Badge tone="neutral">default</Badge>}
                  </span>
                  {selected && <Icon name="check" size="sm" />}
                </button>
              );
            })}
          </GlassSurface>,
          document.body,
        )}

      {/* Auto-poll selector popover */}
      {pollOpen &&
        pollRect &&
        createPortal(
          <GlassSurface
            id="poll-menu-popover"
            material="overlay"
            radius={16}
            isOverlayPortal
            role="menu"
            className="popover-menu"
            style={{
              top: pollRect.bottom + 8,
              left: Math.min(pollRect.left, window.innerWidth - 190),
            }}
          >
            {POLL_OPTIONS.map((opt) => (
              <button
                key={opt.value}
                type="button"
                role="menuitemradio"
                aria-checked={pollMs === opt.value}
                className={`popover-menu-item ${pollMs === opt.value ? 'selected' : ''}`}
                onClick={() => {
                  setPollMs(opt.value);
                  setPollOpen(false);
                }}
              >
                <span>{opt.label}</span>
                {pollMs === opt.value && <Icon name="check" size="sm" />}
              </button>
            ))}
          </GlassSurface>,
          document.body,
        )}

      <FlagModal />
    </>
  );
}
