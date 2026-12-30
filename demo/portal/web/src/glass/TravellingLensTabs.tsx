import React, { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { GlassSurface } from './GlassSurface';
import { prefersReducedMotion, scheduleSpring, SPRINGS, stepSpring, TACTILE } from './spring';

export interface LensTabOption<T extends string> {
  value: T;
  label: string;
  icon?: string;
  badge?: number;
  testId?: string;
}

export interface TravellingLensTabsProps<T extends string> {
  options: LensTabOption<T>[];
  value: T;
  onChange: (value: T) => void;
  ariaLabel: string;
  size?: 'compact' | 'default';
  className?: string;
  testId?: string;
  /** Render translucent track so the moving lens bends live backdrop + labels. */
  floating?: boolean;
}

export function TravellingLensTabs<T extends string>({
  options,
  value,
  onChange,
  ariaLabel,
  size = 'default',
  className = '',
  testId,
  floating = false,
}: TravellingLensTabsProps<T>) {
  const trackRef = useRef<HTMLDivElement | null>(null);
  const tabRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const lensRef = useRef<HTMLDivElement | null>(null);
  const [ready, setReady] = useState(false);

  const springRef = useRef({
    x: { value: 0, velocity: 0, target: 0, config: SPRINGS.spatialDefault, precision: 0.1 },
    w: { value: 0, velocity: 0, target: 0, config: SPRINGS.spatialDefault, precision: 0.1 },
    initialized: false,
    cancel: null as (() => void) | null,
  });

  const applyLens = useCallback((x: number, w: number, vx: number) => {
    const lens = lensRef.current;
    if (!lens) return;
    const speedNorm = Math.min(1.5, Math.abs(vx) / 900);
    const stretchX = 1 + speedNorm * TACTILE.stretchPerSpeed;
    const squashY = 1 / Math.sqrt(stretchX);
    lens.style.width = `${Math.max(24, w).toFixed(1)}px`;
    lens.style.transform = `translate3d(${x.toFixed(1)}px, 0, 0) scale(${stretchX.toFixed(4)}, ${squashY.toFixed(4)})`;
  }, []);

  const syncToSelected = useCallback(
    (immediate: boolean) => {
      const idx = options.findIndex((o) => o.value === value);
      const btn = idx >= 0 ? tabRefs.current[idx] : null;
      const track = trackRef.current;
      if (!btn || !track) return;

      const x = btn.offsetLeft;
      const w = btn.offsetWidth;
      const s = springRef.current;

      if (immediate || !s.initialized || prefersReducedMotion()) {
        if (s.cancel) {
          s.cancel();
          s.cancel = null;
        }
        s.x.value = x;
        s.x.target = x;
        s.x.velocity = 0;
        s.w.value = w;
        s.w.target = w;
        s.w.velocity = 0;
        s.initialized = true;
        applyLens(x, w, 0);
        setReady(true);
        return;
      }

      s.x.target = x;
      s.w.target = w;
      if (!s.cancel) {
        s.cancel = scheduleSpring((dt) => {
          const dx = stepSpring(s.x, dt);
          const dw = stepSpring(s.w, dt);
          const done = dx && dw;
          applyLens(s.x.value, s.w.value, done ? 0 : s.x.velocity);
          if (done) s.cancel = null;
          return done;
        });
      }
    },
    [options, value, applyLens],
  );

  useLayoutEffect(() => {
    syncToSelected(!springRef.current.initialized);
  }, [syncToSelected]);

  useEffect(() => {
    const track = trackRef.current;
    if (!track || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver(() => syncToSelected(true));
    ro.observe(track);
    return () => ro.disconnect();
  }, [syncToSelected]);

  useEffect(() => {
    return () => {
      springRef.current.cancel?.();
    };
  }, []);

  const handleKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    const idx = options.findIndex((o) => o.value === value);
    if (idx < 0) return;
    let nextIdx = idx;
    if (e.key === 'ArrowRight') nextIdx = (idx + 1) % options.length;
    else if (e.key === 'ArrowLeft') nextIdx = (idx - 1 + options.length) % options.length;
    else if (e.key === 'Home') nextIdx = 0;
    else if (e.key === 'End') nextIdx = options.length - 1;
    else return;
    e.preventDefault();
    const next = options[nextIdx];
    if (next) {
      onChange(next.value);
      tabRefs.current[nextIdx]?.focus();
    }
  };

  const trackHeight = size === 'compact' ? 36 : 40;

  return (
    <div
      ref={trackRef}
      role="tablist"
      aria-label={ariaLabel}
      data-testid={testId}
      className={`lens-tabs ${floating ? 'lens-tabs--floating' : ''} ${className}`.trim()}
      style={{
        position: 'relative',
        display: 'inline-flex',
        alignItems: 'center',
        padding: 4,
        height: trackHeight,
        borderRadius: 9999,
        background: floating
          ? 'color-mix(in srgb, var(--md-surface-container-high) 76%, transparent)'
          : 'var(--md-surface-container-high)',
        border: '1px solid var(--card-border)',
        userSelect: 'none',
      }}
      onKeyDown={handleKeyDown}
    >
      {/* Travelling optical lens sits behind the selected label (never blurs the selected text!) */}
      <GlassSurface
        ref={lensRef}
        material="lens"
        radius="pill"
        data-testid={testId ? `${testId}-lens` : 'travelling-lens'}
        style={{
          position: 'absolute',
          top: 4,
          left: 0,
          height: trackHeight - 8,
          pointerEvents: 'none',
          zIndex: 1,
          opacity: ready ? 1 : 0,
          transition: 'opacity 140ms var(--ease-effects)',
        }}
      />
      {options.map((opt, i) => {
        const selected = opt.value === value;
        return (
          <button
            key={opt.value}
            ref={(el) => {
              tabRefs.current[i] = el;
            }}
            role="tab"
            type="button"
            aria-selected={selected}
            tabIndex={selected ? 0 : -1}
            data-testid={opt.testId ?? `tab-${opt.value}`}
            onClick={() => onChange(opt.value)}
            style={{
              position: 'relative',
              // Selected label sits ABOVE the lens so it stays sharp; unselected labels sit under/beside it so the lens refracts them while crossing!
              zIndex: selected ? 3 : 0,
              display: 'inline-flex',
              alignItems: 'center',
              justifyContent: 'center',
              gap: 6,
              height: trackHeight - 8,
              padding: size === 'compact' ? '0 10px' : '0 11px',
              border: 'none',
              background: 'transparent',
              borderRadius: 9999,
              fontSize: size === 'compact' ? 12.5 : 13.5,
              fontWeight: 500,
              letterSpacing: '0.006em',
              whiteSpace: 'nowrap',
              color: selected ? 'var(--md-on-surface)' : 'var(--md-on-surface-variant)',
              transition: 'color var(--dur-effects-fast) var(--ease-effects)',
            }}
          >
            {opt.icon && (
              <span className={`ms-icon sm ${selected ? 'filled' : ''}`} aria-hidden="true">
                {opt.icon}
              </span>
            )}
            <span>{opt.label}</span>
            {typeof opt.badge === 'number' && opt.badge > 0 && (
              <span
                className="tabular"
                style={{
                  fontSize: 11,
                  fontWeight: 600,
                  lineHeight: 1,
                  padding: '2px 6px',
                  borderRadius: 9999,
                  background: 'var(--md-error-container)',
                  color: 'var(--md-on-error-container)',
                }}
              >
                {opt.badge}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}
