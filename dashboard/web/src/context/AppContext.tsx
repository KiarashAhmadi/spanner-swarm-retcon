import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { api, setActiveDatabase } from '../api/client';
import type { DatabaseEntry, MeResponse } from '../api/types';
import { prefersReducedMotion } from '../glass/spring';

export type ThemeMode = 'dark' | 'light';
export type PollIntervalMs = 0 | 5000 | 15000 | 30000;

export const DB_STORAGE_KEY = 'retcon-dashboard-db';
const THEME_STORAGE_KEY = 'retcon-dashboard-theme';

/**
 * Pure database selection resolver:
 * 1. Explicit URL `?db=` if present in registry
 * 2. Stored/current database if present in registry
 * 3. Registry entry marked `default: true`, else first entry
 */
export function resolveDatabaseSelection(
  urlDb: string | null | undefined,
  storedDb: string | null | undefined,
  databases: DatabaseEntry[],
): string | null {
  if (databases.length === 0) return null;
  const known = new Set(databases.map((d) => d.id));
  const cleanUrl = urlDb?.trim() ?? '';
  if (cleanUrl && known.has(cleanUrl)) return cleanUrl;
  const cleanStored = storedDb?.trim() ?? '';
  if (cleanStored && known.has(cleanStored)) return cleanStored;
  return databases.find((d) => d.default)?.id ?? databases[0]?.id ?? null;
}

interface AppContextValue {
  theme: ThemeMode;
  toggleTheme: () => void;
  sweeping: boolean;
  me: MeResponse | null;
  healthy: boolean | null;
  databases: DatabaseEntry[];
  databasesLoading: boolean;
  activeDb: string | null;
  selectDatabase: (id: string) => void;
  pollMs: PollIntervalMs;
  setPollMs: (ms: PollIntervalMs) => void;
  refreshSeq: number;
  triggerRefresh: () => void;
  flagModalStepId: string | null;
  flagModalOpen: boolean;
  openFlagModal: (stepId?: string) => void;
  closeFlagModal: () => void;
}

const AppContext = createContext<AppContextValue>({
  theme: 'dark',
  toggleTheme: () => {},
  sweeping: false,
  me: null,
  healthy: null,
  databases: [],
  databasesLoading: false,
  activeDb: null,
  selectDatabase: () => {},
  pollMs: 0,
  setPollMs: () => {},
  refreshSeq: 0,
  triggerRefresh: () => {},
  flagModalStepId: null,
  flagModalOpen: false,
  openFlagModal: () => {},
  closeFlagModal: () => {},
});

function readInitialTheme(): ThemeMode {
  if (typeof window === 'undefined') return 'dark';
  const params = new URLSearchParams(window.location.search);
  const q = params.get('theme');
  if (q === 'light' || q === 'dark') return q;
  try {
    const saved = window.localStorage.getItem(THEME_STORAGE_KEY);
    if (saved === 'light' || saved === 'dark') return saved;
  } catch {
    // ignore
  }
  return 'dark'; // Default to dark mode per specification.
}

function readStoredDatabase(): string | null {
  if (typeof window === 'undefined') return null;
  try {
    const saved = window.localStorage.getItem(DB_STORAGE_KEY)?.trim() ?? '';
    return saved || null;
  } catch {
    return null;
  }
}

function readInitialDatabase(search: string): string | null {
  const fromUrl = new URLSearchParams(search).get('db')?.trim() ?? '';
  if (fromUrl) return fromUrl;
  return readStoredDatabase();
}

export function AppProvider({ children }: { children: React.ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();

  const [theme, setTheme] = useState<ThemeMode>(readInitialTheme);
  const [sweeping, setSweeping] = useState(false);
  const [me, setMe] = useState<MeResponse | null>(null);
  const [healthy, setHealthy] = useState<boolean | null>(null);
  const [databases, setDatabases] = useState<DatabaseEntry[]>([]);
  const [databasesLoading, setDatabasesLoading] = useState(true);
  const [activeDb, setActiveDb] = useState<string | null>(() => {
    const init = readInitialDatabase(location.search);
    setActiveDatabase(init);
    return init;
  });
  const [pollMs, setPollMs] = useState<PollIntervalMs>(0);
  const [refreshSeq, setRefreshSeq] = useState(0);
  const [flagModalOpen, setFlagModalOpen] = useState(false);
  const [flagModalStepId, setFlagModalStepId] = useState<string | null>(null);

  // Keep module-level API client prefix synchronously aligned with activeDb before child effects run.
  setActiveDatabase(activeDb);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try {
      window.localStorage.setItem(THEME_STORAGE_KEY, theme);
    } catch {
      // ignore
    }
  }, [theme]);

  useEffect(() => {
    if (!activeDb) return;
    try {
      window.localStorage.setItem(DB_STORAGE_KEY, activeDb);
    } catch {
      // ignore
    }
  }, [activeDb]);

  const toggleTheme = useCallback(() => {
    const next: ThemeMode = theme === 'dark' ? 'light' : 'dark';
    if (prefersReducedMotion()) {
      setTheme(next);
      return;
    }
    setSweeping(true);
    window.setTimeout(() => setTheme(next), 390);
    window.setTimeout(() => setSweeping(false), 840);
  }, [theme]);

  useEffect(() => {
    const ac = new AbortController();
    api
      .getMe(ac.signal)
      .then((m) => setMe(m))
      .catch(() => setMe(null));
    api
      .getHealth(ac.signal)
      .then((h) => setHealthy(h?.status === 'ok'))
      .catch(() => setHealthy(false));
    api
      .listDatabases(ac.signal)
      .then((res) => {
        if (ac.signal.aborted) return;
        const list = Array.isArray(res?.databases) ? res.databases : [];
        setDatabases(list);
        setDatabasesLoading(false);
        if (list.length > 0) {
          const urlDb = new URLSearchParams(window.location.search).get('db');
          const resolved = resolveDatabaseSelection(urlDb, readStoredDatabase(), list);
          setActiveDb((prev) => {
            const candidate = resolveDatabaseSelection(urlDb, prev ?? readStoredDatabase(), list) ?? resolved;
            setActiveDatabase(candidate);
            return candidate;
          });
        }
      })
      .catch(() => {
        if (ac.signal.aborted) return;
        setDatabases([]);
        setDatabasesLoading(false);
      });
    return () => ac.abort();
  }, [refreshSeq]);

  // Synchronize `?db=` query parameter with activeDb across navigation & browser history.
  useEffect(() => {
    if (location.pathname.startsWith('/lens-check')) return;
    const sp = new URLSearchParams(location.search);
    if (sp.get('lensCheck') === '1') return;

    const urlDb = sp.get('db')?.trim() || null;
    if (urlDb && urlDb !== activeDb) {
      if (databases.length === 0 || databases.some((d) => d.id === urlDb)) {
        setActiveDatabase(urlDb);
        setActiveDb(urlDb);
        return;
      }
      // Invalid `?db=` in URL after registry loaded -> rewrite to resolved activeDb.
      if (activeDb) {
        sp.set('db', activeDb);
      } else {
        sp.delete('db');
      }
      const nextSearch = sp.toString();
      navigate(
        { pathname: location.pathname, search: nextSearch ? `?${nextSearch}` : '' },
        { replace: true },
      );
      return;
    }

    if (!urlDb && activeDb) {
      sp.set('db', activeDb);
      navigate({ pathname: location.pathname, search: `?${sp.toString()}` }, { replace: true });
    }
  }, [location.pathname, location.search, activeDb, databases, navigate]);

  const selectDatabase = useCallback(
    (id: string) => {
      const nextId = id.trim();
      if (!nextId || nextId === activeDb) return;
      setActiveDatabase(nextId);
      setActiveDb(nextId);
      try {
        window.localStorage.setItem(DB_STORAGE_KEY, nextId);
      } catch {
        // ignore
      }

      let targetPath = location.pathname;
      let sp: URLSearchParams;
      if (location.pathname.startsWith('/incidents/')) {
        targetPath = '/incidents';
        sp = new URLSearchParams();
      } else if (location.pathname.startsWith('/steps/')) {
        targetPath = '/steps';
        sp = new URLSearchParams();
      } else if (location.pathname === '/tables' || location.pathname === '/lineage') {
        sp = new URLSearchParams();
      } else {
        sp = new URLSearchParams(location.search);
        sp.delete('offset');
      }
      sp.set('db', nextId);
      navigate({ pathname: targetPath, search: `?${sp.toString()}` });
    },
    [activeDb, location.pathname, location.search, navigate],
  );

  const triggerRefresh = useCallback(() => {
    setRefreshSeq((s) => s + 1);
  }, []);

  const openFlagModal = useCallback((stepId?: string) => {
    setFlagModalStepId(stepId ?? '');
    setFlagModalOpen(true);
  }, []);

  const closeFlagModal = useCallback(() => {
    setFlagModalOpen(false);
  }, []);

  const value = useMemo<AppContextValue>(
    () => ({
      theme,
      toggleTheme,
      sweeping,
      me,
      healthy,
      databases,
      databasesLoading,
      activeDb,
      selectDatabase,
      pollMs,
      setPollMs,
      refreshSeq,
      triggerRefresh,
      flagModalStepId,
      flagModalOpen,
      openFlagModal,
      closeFlagModal,
    }),
    [
      theme,
      toggleTheme,
      sweeping,
      me,
      healthy,
      databases,
      databasesLoading,
      activeDb,
      selectDatabase,
      pollMs,
      refreshSeq,
      triggerRefresh,
      flagModalStepId,
      flagModalOpen,
      openFlagModal,
      closeFlagModal,
    ],
  );

  return <AppContext.Provider value={value}>{children}</AppContext.Provider>;
}

export function useApp() {
  return useContext(AppContext);
}
