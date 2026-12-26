import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import { api } from '../api/client';
import type { MeResponse } from '../api/types';
import { prefersReducedMotion } from '../glass/spring';

export type ThemeMode = 'dark' | 'light';
export type PollIntervalMs = 0 | 5000 | 15000 | 30000;

interface AppContextValue {
  theme: ThemeMode;
  toggleTheme: () => void;
  sweeping: boolean;
  me: MeResponse | null;
  healthy: boolean | null;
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
  pollMs: 0,
  setPollMs: () => {},
  refreshSeq: 0,
  triggerRefresh: () => {},
  flagModalStepId: null,
  flagModalOpen: false,
  openFlagModal: () => {},
  closeFlagModal: () => {},
});

const THEME_STORAGE_KEY = 'retcon-dashboard-theme';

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

export function AppProvider({ children }: { children: React.ReactNode }) {
  const [theme, setTheme] = useState<ThemeMode>(readInitialTheme);
  const [sweeping, setSweeping] = useState(false);
  const [me, setMe] = useState<MeResponse | null>(null);
  const [healthy, setHealthy] = useState<boolean | null>(null);
  const [pollMs, setPollMs] = useState<PollIntervalMs>(0);
  const [refreshSeq, setRefreshSeq] = useState(0);
  const [flagModalOpen, setFlagModalOpen] = useState(false);
  const [flagModalStepId, setFlagModalStepId] = useState<string | null>(null);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try {
      window.localStorage.setItem(THEME_STORAGE_KEY, theme);
    } catch {
      // ignore
    }
  }, [theme]);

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
    return () => ac.abort();
  }, [refreshSeq]);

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
