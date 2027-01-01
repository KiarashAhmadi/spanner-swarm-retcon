import React, { createContext, useCallback, useContext, useMemo, useState } from 'react';
import { createPortal } from 'react-dom';
import { Icon } from './Icon';

export type ToastKind = 'info' | 'success' | 'error';

export interface ToastMessage {
  id: number;
  kind: ToastKind;
  title: string;
  description?: string;
}

interface ToastContextValue {
  push: (msg: Omit<ToastMessage, 'id'>) => void;
  dismiss: (id: number) => void;
}

const ToastContext = createContext<ToastContextValue>({
  push: () => {},
  dismiss: () => {},
});

let seq = 1;

export function ToastProvider({ children }: { children: React.ReactNode }) {
  const [toasts, setToasts] = useState<ToastMessage[]>([]);

  const dismiss = useCallback((id: number) => {
    setToasts((prev) => prev.filter((t) => t.id !== id));
  }, []);

  const push = useCallback(
    (msg: Omit<ToastMessage, 'id'>) => {
      const id = seq++;
      // A newer result makes the last one stale. Errors stay until dismissed.
      setToasts((prev) => [...prev.filter((t) => t.kind === 'error').slice(-2), { ...msg, id }]);
      if (msg.kind !== 'error') {
        setTimeout(() => dismiss(id), 4500);
      }
    },
    [dismiss],
  );

  const value = useMemo(() => ({ push, dismiss }), [push, dismiss]);

  return (
    <ToastContext.Provider value={value}>
      {children}
      {createPortal(
        <div className="toast-stack" aria-live="polite" data-testid="toast-stack">
          {toasts.map((t) => (
            <div
              key={t.id}
              role={t.kind === 'error' ? 'alert' : 'status'}
              className={`toast-item toast-item--${t.kind}`}
            >
              <Icon
                name={t.kind === 'error' ? 'error' : t.kind === 'success' ? 'check_circle' : 'info'}
                filled
              />
              <div style={{ flex: 1, minWidth: 0 }}>
                <div style={{ fontWeight: 500, fontSize: 13.5 }}>{t.title}</div>
                {t.description && (
                  <div style={{ fontSize: 12.5, opacity: 0.86, marginTop: 2, wordBreak: 'break-word' }}>
                    {t.description}
                  </div>
                )}
              </div>
              <button
                type="button"
                className="btn btn--icon btn--sm"
                style={{ color: 'inherit' }}
                onClick={() => dismiss(t.id)}
                aria-label="Dismiss notification"
              >
                <Icon name="close" size="sm" />
              </button>
            </div>
          ))}
        </div>,
        document.body,
      )}
    </ToastContext.Provider>
  );
}

export function useToast() {
  return useContext(ToastContext);
}
