import React, { useEffect, useId, useRef } from 'react';
import { createPortal } from 'react-dom';
import { GlassSurface } from '../glass/GlassSurface';
import { Icon } from './Icon';

export interface DialogProps {
  open: boolean;
  onClose: () => void;
  title: string;
  children: React.ReactNode;
  footer?: React.ReactNode;
  wide?: boolean;
  destructive?: boolean;
  testId?: string;
}

export function Dialog({
  open,
  onClose,
  title,
  children,
  footer,
  wide = false,
  destructive = false,
  testId,
}: DialogProps) {
  const titleId = useId();
  const prevFocusRef = useRef<HTMLElement | null>(null);
  const surfaceRef = useRef<HTMLDivElement | null>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    if (!open) return;
    prevFocusRef.current = document.activeElement as HTMLElement | null;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation();
        onCloseRef.current();
      }
    };
    window.addEventListener('keydown', onKey);
    const t = setTimeout(() => {
      // Prefer the first field, so people can type right away; otherwise the first control.
      const focusable =
        surfaceRef.current?.querySelector<HTMLElement>(
          '.dialog-body input:not([disabled]), .dialog-body textarea:not([disabled])',
        ) ?? surfaceRef.current?.querySelector<HTMLElement>('button:not([disabled]), [tabindex]:not([tabindex="-1"])');
      focusable?.focus();
    }, 30);
    return () => {
      clearTimeout(t);
      window.removeEventListener('keydown', onKey);
      prevFocusRef.current?.focus?.();
    };
  }, [open]);

  if (!open) return null;

  return createPortal(
    <div
      className="dialog-backdrop"
      role="presentation"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <GlassSurface
        ref={surfaceRef}
        material="overlay"
        radius={28}
        isOverlayPortal
        role={destructive ? 'alertdialog' : 'dialog'}
        aria-modal="true"
        aria-labelledby={titleId}
        data-testid={testId ?? 'dialog'}
        className={`dialog-surface ${wide ? 'dialog-surface--wide' : ''}`}
      >
        <div className="dialog-header">
          <h2 id={titleId} className="dialog-title">
            {title}
          </h2>
          <button type="button" className="btn btn--icon btn--subtle" onClick={onClose} aria-label="Close dialog">
            <Icon name="close" />
          </button>
        </div>
        <div className="dialog-body">{children}</div>
        {footer && <div className="dialog-footer">{footer}</div>}
      </GlassSurface>
    </div>,
    document.body,
  );
}

/**
 * Material dialog ergonomics: trailing-edge Cancel before explicit verb.
 */
export function ConfirmDialog({
  open,
  onClose,
  onConfirm,
  title,
  description,
  confirmLabel,
  cancelLabel = 'Cancel',
  destructive = false,
  busy = false,
  confirmDisabled = false,
  testId,
  children,
}: {
  open: boolean;
  onClose: () => void;
  onConfirm: () => void;
  title: string;
  description?: React.ReactNode;
  confirmLabel: string;
  cancelLabel?: string;
  destructive?: boolean;
  busy?: boolean;
  confirmDisabled?: boolean;
  testId?: string;
  children?: React.ReactNode;
}) {
  return (
    <Dialog
      open={open}
      onClose={busy ? () => {} : onClose}
      title={title}
      destructive={destructive}
      testId={testId}
      footer={
        <>
          <button type="button" className="btn btn--text" onClick={onClose} disabled={busy}>
            {cancelLabel}
          </button>
          <button
            type="button"
            className={`btn ${destructive ? 'btn--danger' : 'btn--filled'}`}
            onClick={onConfirm}
            disabled={busy || confirmDisabled}
            data-testid={testId ? `${testId}-confirm` : 'dialog-confirm'}
          >
            {busy ? 'Working…' : confirmLabel}
          </button>
        </>
      }
    >
      {description && <p style={{ marginTop: 0 }}>{description}</p>}
      {children}
    </Dialog>
  );
}
