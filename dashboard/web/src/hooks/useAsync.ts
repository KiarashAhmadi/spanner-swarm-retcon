import { useCallback, useEffect, useRef, useState } from 'react';
import { ApiError } from '../api/client';

export interface AsyncState<T> {
  data: T | null;
  loading: boolean;
  refreshing: boolean;
  error: string | null;
  reload: () => void;
}

export function useAsync<T>(
  fetcher: (signal: AbortSignal) => Promise<T>,
  deps: React.DependencyList,
  options: {
    enabled?: boolean;
    pollMs?: number;
    refreshKey?: number;
  } = {},
): AsyncState<T> {
  const { enabled = true, pollMs = 0, refreshKey = 0 } = options;
  const [data, setData] = useState<T | null>(null);
  const [loading, setLoading] = useState<boolean>(enabled);
  const [refreshing, setRefreshing] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [localTick, setLocalTick] = useState(0);
  const hasDataRef = useRef(false);

  const reload = useCallback(() => setLocalTick((t) => t + 1), []);

  useEffect(() => {
    hasDataRef.current = false;
    setData(null);
    setError(null);
    setLoading(enabled);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, enabled]);

  useEffect(() => {
    if (!enabled) {
      setLoading(false);
      setRefreshing(false);
      return;
    }

    const ac = new AbortController();
    if (hasDataRef.current) {
      setRefreshing(true);
    } else {
      setLoading(true);
    }
    setError(null);

    fetcher(ac.signal)
      .then((res) => {
        if (ac.signal.aborted) return;
        hasDataRef.current = true;
        setData(res);
        setLoading(false);
        setRefreshing(false);
      })
      .catch((err: unknown) => {
        if (ac.signal.aborted) return;
        const msg = err instanceof ApiError ? err.message : err instanceof Error ? err.message : String(err);
        setError(msg);
        setLoading(false);
        setRefreshing(false);
      });

    return () => ac.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, enabled, refreshKey, localTick]);

  // Polling paused while document.hidden.
  useEffect(() => {
    if (!enabled || !pollMs || pollMs <= 0) return;
    const id = window.setInterval(() => {
      if (typeof document !== 'undefined' && document.hidden) return;
      setLocalTick((t) => t + 1);
    }, pollMs);
    return () => window.clearInterval(id);
  }, [enabled, pollMs]);

  return { data, loading, refreshing, error, reload };
}
