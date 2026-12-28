import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Icon } from '../components/Icon';
import { ToastProvider, useToast } from '../components/Toast';
import { GlassProvider } from '../glass/GlassProvider';
import { GlassSurface } from '../glass/GlassSurface';
import { prefersReducedMotion } from '../glass/spring';
import { LensCheckView } from '../views/LensCheckView';
import { AgentActivity } from './AgentActivity';
import { formatCountdown, portalApi } from './api';
import { Inbox } from './Inbox';
import { NewCaseDialog } from './NewCaseDialog';
import { RunsView } from './RunsView';
import type {
  ActivityEvent,
  AgentsResponse,
  BudgetSnapshot,
  CaseDetail,
  CaseSummary,
  DeskOverview,
  DraftNote,
  PortalMe,
  PortalRun,
  QueueFilter,
  SandboxReceipt,
} from './types';

type NavTab = 'inbox' | 'agents' | 'runs';
type ThemeMode = 'light' | 'dark';

const THEME_KEY = 'solstice-support-theme';

function readInitialTheme(): ThemeMode {
  if (typeof window === 'undefined') return 'light';
  const q = new URLSearchParams(window.location.search).get('theme');
  if (q === 'light' || q === 'dark') return q;
  try {
    const saved = window.localStorage.getItem(THEME_KEY);
    if (saved === 'light' || saved === 'dark') return saved;
  } catch {
    // ignore storage errors
  }
  return 'light';
}

function isLensCheckRoute(): boolean {
  if (typeof window === 'undefined') return false;
  const sp = new URLSearchParams(window.location.search);
  return sp.get('lensCheck') === '1' || window.location.pathname === '/lens-check';
}

const SupportBackdrop = React.memo(function SupportBackdrop({ theme }: { theme: ThemeMode }) {
  return (
    <div className="sp-backdrop" aria-hidden="true">
      {theme === 'light' ? (
        <svg
          className="sp-backdrop-svg"
          xmlns="http://www.w3.org/2000/svg"
          viewBox="0 0 1440 900"
          preserveAspectRatio="xMidYMid slice"
        >
          <rect width="1440" height="900" fill="#f3f6fc" />
          {/* Broad diagonal brand planes ("Bands") with one warm sunlit Solstice accent band */}
          <polygon points="-120,0 440,0 180,900 -320,900" fill="#e6eefb" />
          <polygon points="440,0 780,0 520,900 180,900" fill="#dbe7fa" />
          <polygon points="780,0 930,0 670,900 520,900" fill="#fdead0" opacity="0.88" />
          <polygon points="930,0 1240,0 980,900 670,900" fill="#e8f0fc" />
          <polygon points="1240,0 1620,0 1360,900 980,900" fill="#dde8f8" />
          {/* Crisp diagonal seams that bend cleanly inside the floating glass search & account pills */}
          <g stroke="rgba(11, 87, 208, 0.22)" strokeWidth="1.25">
            <line x1="440" y1="0" x2="180" y2="900" />
            <line x1="780" y1="0" x2="520" y2="900" />
            <line x1="930" y1="0" x2="670" y2="900" />
            <line x1="1240" y1="0" x2="980" y2="900" />
          </g>
          {/* Repeating thin light lines every ~130px */}
          <g stroke="rgba(255, 255, 255, 0.72)" strokeWidth="1">
            {Array.from({ length: 14 }).map((_, i) => {
              const x = -100 + i * 130;
              return <line key={i} x1={x} y1="0" x2={x - 260} y2="900" />;
            })}
          </g>
        </svg>
      ) : (
        <svg className="sp-backdrop-svg" xmlns="http://www.w3.org/2000/svg">
          <defs>
            <pattern id="sp-night-grid" width="36" height="36" patternUnits="userSpaceOnUse">
              <path d="M 36 0 L 0 0 0 36" fill="none" stroke="rgba(168, 199, 250, 0.095)" strokeWidth="1" />
            </pattern>
            <pattern id="sp-night-major" width="180" height="180" patternUnits="userSpaceOnUse">
              <path d="M 180 0 L 0 0 0 180" fill="none" stroke="rgba(249, 171, 0, 0.14)" strokeWidth="1" />
              <circle cx="0" cy="0" r="1.6" fill="rgba(253, 214, 99, 0.42)" />
            </pattern>
          </defs>
          <rect width="100%" height="100%" fill="url(#sp-night-grid)" />
          <rect width="100%" height="100%" fill="url(#sp-night-major)" />
          <g stroke="rgba(249, 171, 0, 0.16)" strokeWidth="1">
            <line x1="560" y1="0" x2="320" y2="900" />
            <line x1="1080" y1="0" x2="840" y2="900" />
          </g>
        </svg>
      )}
    </div>
  );
});

function BrandMark() {
  return (
    <span className="sp-brand-mark" aria-hidden="true">
      <svg width="26" height="26" viewBox="0 0 32 32" xmlns="http://www.w3.org/2000/svg">
        <rect width="32" height="32" rx="10" fill="url(#solstice-g)" />
        <defs>
          <linearGradient id="solstice-g" x1="0" y1="0" x2="32" y2="32" gradientUnits="userSpaceOnUse">
            <stop offset="0%" stopColor="#0B57D0" />
            <stop offset="100%" stopColor="#00639B" />
          </linearGradient>
        </defs>
        <circle cx="16" cy="18" r="6" fill="#F9AB00" />
        <path d="M7 21h18a1.5 1.5 0 0 1 0 3H7a1.5 1.5 0 0 1 0-3Z" fill="#FFFFFF" opacity="0.95" />
        <path d="M16 6.5v3M9.5 10.5l2 2M22.5 10.5l-2 2" stroke="#FFE082" strokeWidth="2" strokeLinecap="round" />
      </svg>
    </span>
  );
}

function SupportDeskShell({ theme, onToggleTheme }: { theme: ThemeMode; onToggleTheme: () => void }) {
  const toast = useToast();
  const [nav, setNav] = useState<NavTab>('inbox');
  const [railExpanded, setRailExpanded] = useState(false);
  const [mobileSearchOpen, setMobileSearchOpen] = useState(false);

  const [me, setMe] = useState<PortalMe | null>(null);
  const [overview, setOverview] = useState<DeskOverview | null>(null);
  const [cases, setCases] = useState<CaseSummary[]>([]);
  const [loadingCases, setLoadingCases] = useState(true);
  const [queue, setQueue] = useState<QueueFilter>('all');
  const [searchInput, setSearchInput] = useState('');
  const [searchQuery, setSearchQuery] = useState('');
  const [includeArchived, setIncludeArchived] = useState(false);

  const [selectedCaseId, setSelectedCaseId] = useState<string | null>(null);
  const [detail, setDetail] = useState<CaseDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [drafts, setDrafts] = useState<Record<string, DraftNote>>({});

  const [agents, setAgents] = useState<AgentsResponse | null>(null);
  const [activity, setActivity] = useState<ActivityEvent[]>([]);
  const [runs, setRuns] = useState<PortalRun[]>([]);
  const [runsBudget, setRunsBudget] = useState<BudgetSnapshot | null>(null);
  const [receipts, setReceipts] = useState<SandboxReceipt[]>([]);

  const [stale, setStale] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [newCaseOpen, setNewCaseOpen] = useState(false);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [stoppingShift, setStoppingShift] = useState(false);

  const searchRef = useRef<HTMLInputElement | null>(null);
  const selectedRef = useRef<string | null>(null);
  selectedRef.current = selectedCaseId;

  // Debounce search query slightly for crisp typing.
  useEffect(() => {
    const t = window.setTimeout(() => setSearchQuery(searchInput), 200);
    return () => window.clearTimeout(t);
  }, [searchInput]);

  // Press "/" to focus search when not typing in an editable control.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== '/' || e.metaKey || e.ctrlKey || e.altKey) return;
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || (e.target as HTMLElement | null)?.isContentEditable) {
        return;
      }
      e.preventDefault();
      searchRef.current?.focus();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  // Load caller identity once.
  useEffect(() => {
    let cancelled = false;
    portalApi
      .getMe()
      .then((info) => {
        if (!cancelled) setMe(info);
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          toast.push({
            kind: 'error',
            title: 'Session check failed',
            description: err instanceof Error ? err.message : 'Unable to reach /api/me',
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [toast]);

  const fetchCaseDetail = useCallback(async (caseId: string, showSpinner: boolean) => {
    if (showSpinner) setLoadingDetail(true);
    try {
      const data = await portalApi.getCase(caseId);
      if (selectedRef.current === caseId) {
        setDetail(data);
      }
      return true;
    } catch {
      return false;
    } finally {
      if (showSpinner) setLoadingDetail(false);
    }
  }, []);

  const refreshActive = useCallback(
    async (opts?: { manual?: boolean; includeDetail?: boolean }) => {
      if (opts?.manual) setRefreshing(true);
      let ok = true;
      try {
        const ov = await portalApi.getOverview();
        setOverview(ov);
      } catch {
        ok = false;
      }

      if (nav === 'inbox') {
        try {
          const list = await portalApi.listCases({
            queue,
            search: searchQuery,
            includeArchived,
            limit: 100,
          });
          setCases(list);
          setLoadingCases(false);
          const cur = selectedRef.current;
          if (!cur && list.length > 0) {
            setSelectedCaseId(list[0]!.ticket_id);
          } else if (cur && opts?.includeDetail !== false) {
            const detailOk = await fetchCaseDetail(cur, false);
            if (!detailOk) ok = false;
          }
        } catch {
          setLoadingCases(false);
          ok = false;
        }
      } else if (nav === 'agents') {
        try {
          const [ag, act] = await Promise.all([portalApi.getAgents(), portalApi.listActivity(60)]);
          setAgents(ag);
          setActivity(act);
        } catch {
          ok = false;
        }
      } else if (nav === 'runs') {
        try {
          const [rn, rc] = await Promise.all([portalApi.listRuns(true), portalApi.listReceipts()]);
          setRuns(rn.runs);
          if (rn.budget) setRunsBudget(rn.budget);
          setReceipts(rc);
        } catch {
          ok = false;
        }
      }

      setStale(!ok);
      if (opts?.manual) setRefreshing(false);
    },
    [nav, queue, searchQuery, includeArchived, fetchCaseDetail],
  );

  // Fetch detail immediately when selected case changes.
  useEffect(() => {
    if (!selectedCaseId) {
      setDetail(null);
      return;
    }
    const isSame = detail?.case.ticket_id === selectedCaseId;
    void fetchCaseDetail(selectedCaseId, !isSame);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedCaseId]);

  // Initial fetch & re-fetch when tab or filters change.
  useEffect(() => {
    if (nav === 'inbox') setLoadingCases(true);
    void refreshActive({ includeDetail: false });
  }, [refreshActive, nav]);

  const activeRun = useMemo(() => {
    const ar = overview?.active_run;
    if (ar && ['RUNNING', 'DRAINING'].includes(ar.status.toUpperCase())) return ar;
    return (
      overview?.active_runs?.find((r) => ['RUNNING', 'DRAINING'].includes(r.status.toUpperCase())) ?? null
    );
  }, [overview]);

  const hasInFlight =
    Boolean(activeRun) ||
    (overview?.workers?.active ?? 0) > 0 ||
    (overview?.workers?.queued ?? 0) > 0;

  const pollIntervalMs = hasInFlight ? 2000 : 10000;

  // Visible-tab polling (2s when active/in-flight, 10s when idle, paused when hidden, instant on focus).
  useEffect(() => {
    let timer: number | null = null;

    const schedule = () => {
      if (timer !== null) {
        window.clearTimeout(timer);
        timer = null;
      }
      if (document.hidden) return;
      timer = window.setTimeout(async () => {
        if (document.hidden) return;
        await refreshActive({ includeDetail: true });
        schedule();
      }, pollIntervalMs);
    };

    const onWake = () => {
      if (document.hidden) {
        if (timer !== null) {
          window.clearTimeout(timer);
          timer = null;
        }
        return;
      }
      void refreshActive({ includeDetail: true }).then(schedule);
    };

    schedule();
    document.addEventListener('visibilitychange', onWake);
    window.addEventListener('focus', onWake);
    return () => {
      if (timer !== null) window.clearTimeout(timer);
      document.removeEventListener('visibilitychange', onWake);
      window.removeEventListener('focus', onWake);
    };
  }, [pollIntervalMs, refreshActive]);

  // 1s ticker ONLY while a live countdown/elapsed timer is visible on screen (zero idle timers!).
  const needsClock = useMemo(() => {
    if (activeRun) return true;
    if (nav === 'agents' && (agents?.slots?.some((s) => Boolean(s.work_id)) ?? false)) return true;
    if (
      nav === 'inbox' &&
      detail?.refunds?.some(
        (r) =>
          r.hold_until &&
          ['PENDING', 'HELD'].includes((r.action_status ?? r.status ?? '').toUpperCase()) &&
          Date.parse(r.hold_until) > nowMs,
      )
    ) {
      return true;
    }
    return false;
  }, [activeRun, nav, agents, detail, nowMs]);

  useEffect(() => {
    if (!needsClock) return;
    setNowMs(Date.now());
    const id = window.setInterval(() => {
      if (!document.hidden) setNowMs(Date.now());
    }, 1000);
    return () => window.clearInterval(id);
  }, [needsClock]);

  const handleMutated = useCallback(
    (title?: string) => {
      if (title) toast.push({ kind: 'success', title });
      void refreshActive({ includeDetail: true });
    },
    [refreshActive, toast],
  );

  const handleError = useCallback(
    (msg: string) => {
      toast.push({ kind: 'error', title: 'Action failed', description: msg });
    },
    [toast],
  );

  const handleOpenCaseFromElsewhere = (ticketId: string) => {
    setNav('inbox');
    setQueue('all');
    setSelectedCaseId(ticketId);
  };

  const handleStopActiveRun = async () => {
    if (!activeRun || stoppingShift) return;
    setStoppingShift(true);
    try {
      await portalApi.stopRun(activeRun.run_id);
      toast.push({ kind: 'success', title: activeRun.mode === 'vip' ? 'VIP drill stopping' : 'Rush stopping' });
      void refreshActive({ includeDetail: false });
    } catch (err: unknown) {
      handleError(err instanceof Error ? err.message : 'Unable to stop run');
    } finally {
      setStoppingShift(false);
    }
  };

  const navItems: Array<{ id: NavTab; label: string; icon: string; badge?: number; live?: boolean }> = [
    { id: 'inbox', label: 'Inbox', icon: 'inbox', badge: overview?.counts?.needs_human },
    { id: 'agents', label: 'Agents', icon: 'smart_toy', badge: overview?.workers?.active },
    { id: 'runs', label: 'Runs', icon: 'bolt', live: Boolean(activeRun) },
  ];

  const userInitial = (me?.email?.[0] ?? 'S').toUpperCase();
  const userHandle = me?.email ? me.email.split('@')[0] : 'Loading…';

  return (
    <div className="sp-shell" data-testid="support-shell">
      {/* Top row (64px tall, NO glass bar wrapping it — search pill and account cluster are separate bar glass pills) */}
      <header className={`sp-topbar ${mobileSearchOpen ? 'is-mobile-search' : ''}`}>
        <div className="sp-topbar-leading">
          <button
            type="button"
            className="btn btn--icon btn--subtle sp-rail-toggle"
            onClick={() => setRailExpanded((v) => !v)}
            aria-label={railExpanded ? 'Collapse navigation' : 'Expand navigation'}
            aria-expanded={railExpanded}
          >
            <Icon name="menu" />
          </button>
          <div className="sp-brand">
            <BrandMark />
            <div className="sp-brand-text">
              <span className="sp-brand-name">Solstice Supply</span>
              <span className="sp-brand-sub">Support desk</span>
            </div>
          </div>
        </div>

        <div className="sp-topbar-center">
          <GlassSurface material="bar" radius="pill" className="sp-search-pill" data-testid="search-pill">
            <button
              type="button"
              className="btn btn--icon btn--sm btn--subtle sp-mobile-search-back"
              onClick={() => setMobileSearchOpen(false)}
              aria-label="Close search"
            >
              <Icon name="arrow_back" size="sm" />
            </button>
            <Icon name="search" className="sp-search-icon" />
            <input
              ref={searchRef}
              type="search"
              className="sp-search-input"
              placeholder="Search cases, customers, orders…"
              aria-label="Search cases, customers, orders"
              value={searchInput}
              onChange={(e) => {
                setSearchInput(e.target.value);
                if (nav !== 'inbox' && e.target.value.trim()) setNav('inbox');
              }}
              data-testid="search-input"
            />
            {searchInput ? (
              <button
                type="button"
                className="sp-search-clear"
                onClick={() => {
                  setSearchInput('');
                  setSearchQuery('');
                  searchRef.current?.focus();
                }}
                aria-label="Clear search"
              >
                <Icon name="close" size="sm" />
              </button>
            ) : (
              <kbd className="sp-kbd" aria-hidden="true">/</kbd>
            )}
          </GlassSurface>
        </div>

        <div className="sp-topbar-trailing">
          <GlassSurface material="bar" radius="pill" className="sp-account-pill" data-testid="account-pill">
            <button
              type="button"
              className="btn btn--icon btn--sm btn--subtle sp-mobile-search-open"
              onClick={() => {
                setMobileSearchOpen(true);
                window.setTimeout(() => searchRef.current?.focus(), 60);
              }}
              aria-label="Open search"
            >
              <Icon name="search" size="sm" />
            </button>

            {stale && (
              <span
                className="sp-stale-dot"
                title="Last refresh failed — showing cached data"
                aria-label="Data may be stale"
                data-testid="stale-indicator"
              >
                <Icon name="cloud_off" size="sm" />
                <span className="sp-stale-text">Stale</span>
              </span>
            )}

            <button
              type="button"
              className="btn btn--icon btn--sm btn--subtle"
              onClick={() => void refreshActive({ manual: true, includeDetail: true })}
              aria-label="Refresh now"
              title={hasInFlight ? 'Auto-refreshing every 2s' : 'Auto-refreshing every 10s'}
              data-testid="btn-refresh"
            >
              <Icon name={refreshing ? 'sync' : 'refresh'} size="sm" />
            </button>

            <button
              type="button"
              className="btn btn--icon btn--sm btn--subtle"
              onClick={onToggleTheme}
              aria-label={theme === 'light' ? 'Switch to dark theme' : 'Switch to light theme'}
              data-testid="btn-theme-toggle"
            >
              <Icon name={theme === 'light' ? 'dark_mode' : 'light_mode'} size="sm" />
            </button>

            <div className="sp-user-chip" title={me ? `${me.email} (${me.role})` : 'Signed in'}>
              <span className="sp-user-avatar" aria-hidden="true">{userInitial}</span>
              <span className="sp-user-meta">
                <span className="sp-user-name">{userHandle}</span>
                <span className={`sp-user-role ${me?.role === 'supervisor' ? 'is-sup' : ''}`} data-testid="user-role">
                  {me?.role === 'supervisor' ? 'Supervisor' : 'Staff'}
                </span>
              </span>
            </div>
          </GlassSurface>
        </div>
      </header>

      {/* Main body: tonal rail + tonal content sheet */}
      <div className="sp-body">
        <nav
          className={`sp-rail ${railExpanded ? 'is-expanded' : ''}`}
          aria-label="Primary navigation"
          data-testid="nav-rail"
        >
          <div className="sp-rail-fab-wrap">
            <GlassSurface
              material="tinted"
              tone="primary-container"
              radius={railExpanded ? 'pill' : 16}
              interactive
              className={`sp-fab ${railExpanded ? 'is-extended' : ''}`}
              data-testid="fab-new-case"
            >
              <button
                type="button"
                className="sp-fab-btn"
                onClick={() => setNewCaseOpen(true)}
                aria-label="New case"
                title="New case"
              >
                <Icon name="edit_square" />
                {railExpanded && <span>New case</span>}
              </button>
            </GlassSurface>
          </div>

          <div className="sp-rail-items">
            {navItems.map((item) => {
              const active = nav === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  className={`sp-nav-item ${active ? 'is-active' : ''}`}
                  aria-current={active ? 'page' : undefined}
                  onClick={() => setNav(item.id)}
                  data-testid={`nav-${item.id}`}
                >
                  <span className="sp-nav-indicator">
                    <Icon name={item.icon} filled={active} />
                    {item.live && <span className="sp-nav-live-dot" aria-hidden="true" />}
                  </span>
                  <span className="sp-nav-label">{item.label}</span>
                  {typeof item.badge === 'number' && item.badge > 0 && (
                    <span className="sp-nav-badge tabular">{item.badge}</span>
                  )}
                </button>
              );
            })}
          </div>
        </nav>

        <main className="sp-sheet" data-testid="main-sheet">
          {nav === 'inbox' && (
            <Inbox
              me={me}
              overview={overview}
              cases={cases}
              loadingCases={loadingCases}
              queue={queue}
              onQueueChange={setQueue}
              includeArchived={includeArchived}
              onIncludeArchivedChange={setIncludeArchived}
              selectedCaseId={selectedCaseId}
              onSelectCase={setSelectedCaseId}
              detail={detail}
              loadingDetail={loadingDetail}
              drafts={drafts}
              onDraftChange={(tid, next) => setDrafts((prev) => ({ ...prev, [tid]: next }))}
              nowMs={nowMs}
              onMutated={handleMutated}
              onError={handleError}
              onNewCase={() => setNewCaseOpen(true)}
            />
          )}
          {nav === 'agents' && (
            <AgentActivity
              agents={agents}
              activity={activity}
              me={me}
              nowMs={nowMs}
              onOpenCase={handleOpenCaseFromElsewhere}
            />
          )}
          {nav === 'runs' && (
            <RunsView
              me={me}
              overview={overview}
              runs={runs}
              runsBudget={runsBudget}
              receipts={receipts}
              nowMs={nowMs}
              onMutated={handleMutated}
              onError={handleError}
            />
          )}

          {/* Tonal shift status strip when a rush or VIP drill is active */}
          {activeRun && (
            <div className="sp-shift-strip" role="status" data-testid="shift-status-strip">
              <div className="sp-shift-info">
                <Icon name="bolt" size="sm" filled />
                <span>
                  <strong>{activeRun.mode === 'vip' ? 'VIP drill' : 'Rush'}</strong>
                  {' · '}
                  {activeRun.status.toUpperCase() === 'DRAINING'
                    ? 'Draining'
                    : activeRun.expires_at
                      ? `${formatCountdown(activeRun.expires_at, nowMs)} left`
                      : 'Running'}
                  {' · '}
                  <span className="tabular">
                    {overview?.workers?.active ?? 0} of {overview?.workers?.ceiling ?? 20} working
                  </span>
                </span>
              </div>
              <div className="sp-shift-actions">
                {nav !== 'runs' && (
                  <button type="button" className="btn btn--sm btn--text" onClick={() => setNav('runs')}>
                    View runs
                  </button>
                )}
                {me?.role === 'supervisor' && (
                  <button
                    type="button"
                    className="btn btn--sm btn--danger-tonal"
                    disabled={stoppingShift}
                    onClick={() => void handleStopActiveRun()}
                  >
                    {activeRun.mode === 'vip' ? 'Stop drill' : 'Stop rush'}
                  </button>
                )}
              </div>
            </div>
          )}
        </main>
      </div>

      {/* Mobile floating FAB above dock */}
      <div className="sp-mobile-fab-wrap">
        <GlassSurface
          material="tinted"
          tone="primary-container"
          radius={16}
          interactive
          className="sp-fab"
          data-testid="mobile-fab"
        >
          <button
            type="button"
            className="sp-fab-btn"
            onClick={() => setNewCaseOpen(true)}
            aria-label="New case"
          >
            <Icon name="edit_square" />
          </button>
        </GlassSurface>
      </div>

      {/* Mobile floating bottom dock (bar glass, 64px full pill) */}
      <nav className="sp-mobile-dock-wrap" aria-label="Mobile navigation">
        <GlassSurface material="bar" radius="pill" className="sp-mobile-dock" data-testid="mobile-dock">
          {navItems.map((item) => {
            const active = nav === item.id;
            return (
              <button
                key={item.id}
                type="button"
                className={`sp-dock-item ${active ? 'is-active' : ''}`}
                aria-current={active ? 'page' : undefined}
                onClick={() => setNav(item.id)}
              >
                <span className="sp-nav-indicator">
                  <Icon name={item.icon} filled={active} />
                </span>
                <span className="sp-nav-label">{item.label}</span>
              </button>
            );
          })}
        </GlassSurface>
      </nav>

      <NewCaseDialog
        open={newCaseOpen}
        onClose={() => setNewCaseOpen(false)}
        onCreated={(ticketId) => {
          toast.push({ kind: 'success', title: 'Support case created' });
          setNav('inbox');
          setQueue('all');
          if (ticketId) setSelectedCaseId(ticketId);
          void refreshActive({ includeDetail: true });
        }}
      />
    </div>
  );
}

export function SupportApp() {
  const [theme, setTheme] = useState<ThemeMode>(readInitialTheme);
  const [sweeping, setSweeping] = useState(false);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try {
      window.localStorage.setItem(THEME_KEY, theme);
    } catch {
      // ignore
    }
  }, [theme]);

  const toggleTheme = useCallback(() => {
    if (prefersReducedMotion()) {
      setTheme((t) => (t === 'light' ? 'dark' : 'light'));
      return;
    }
    setSweeping(true);
    window.setTimeout(() => setTheme((t) => (t === 'light' ? 'dark' : 'light')), 220);
    window.setTimeout(() => setSweeping(false), 840);
  }, []);

  if (isLensCheckRoute()) {
    return (
      <GlassProvider>
        <SupportBackdrop theme={theme} />
        <div style={{ position: 'relative', zIndex: 1, height: '100vh', overflow: 'auto' }}>
          <LensCheckView />
        </div>
      </GlassProvider>
    );
  }

  return (
    <GlassProvider>
      <ToastProvider>
        <SupportBackdrop theme={theme} />
        <SupportDeskShell theme={theme} onToggleTheme={toggleTheme} />
        {sweeping && <div className="theme-sweep" aria-hidden="true" />}
      </ToastProvider>
    </GlassProvider>
  );
}
