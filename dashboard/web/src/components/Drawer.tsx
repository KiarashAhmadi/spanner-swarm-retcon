import React, { useEffect } from 'react';
import { createPortal } from 'react-dom';
import { Icon } from './Icon';

/** Tonal side inspector drawer (never glass on structural panes). */
export function Drawer({
  open,
  onClose,
  title,
  subtitle,
  children,
  testId,
}: {
  open: boolean;
  onClose: () => void;
  title: React.ReactNode;
  subtitle?: React.ReactNode;
  children: React.ReactNode;
  testId?: string;
}) {
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [open, onClose]);

  if (!open) return null;

  return createPortal(
    <div
      className="drawer-backdrop"
      role="presentation"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <aside className="drawer-panel" role="dialog" aria-modal="true" data-testid={testId ?? 'drawer'}>
        <div className="drawer-header">
          <div style={{ minWidth: 0 }}>
            <div style={{ fontSize: 18, fontWeight: 500, wordBreak: 'break-word' }}>{title}</div>
            {subtitle && (
              <div className="muted" style={{ fontSize: 12.5, marginTop: 4, wordBreak: 'break-word' }}>
                {subtitle}
              </div>
            )}
          </div>
          <button type="button" className="btn btn--icon btn--subtle" onClick={onClose} aria-label="Close inspector">
            <Icon name="close" />
          </button>
        </div>
        <div className="drawer-body">{children}</div>
      </aside>
    </div>,
    document.body,
  );
}
