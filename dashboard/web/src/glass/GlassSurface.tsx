import React, { useCallback, useContext, useEffect, useRef } from 'react';
import type { GlassMaterial, GlassTone } from './displacement';
import { InsideGlassContext, useGlassFilter, useGlassMode } from './GlassProvider';
import { prefersReducedMotion, scheduleSpring, SPRINGS, stepSpring, TACTILE } from './spring';

export interface GlassSurfaceProps extends React.HTMLAttributes<HTMLDivElement> {
  material: GlassMaterial;
  tone?: GlassTone;
  radius?: number | 'pill';
  /** Enable calibrated tactile swell, lean, and press squash + grazing pointer highlight. */
  interactive?: boolean;
  /** Force solid form (e.g. repeated item at rest). */
  solid?: boolean;
  /** Reset InsideGlassContext for portal overlays floating above glass. */
  isOverlayPortal?: boolean;
  children?: React.ReactNode;
}

export const GlassSurface = React.forwardRef<HTMLDivElement, GlassSurfaceProps>(function GlassSurface(
  {
    material,
    tone = 'primary',
    radius = 'pill',
    interactive = false,
    solid = false,
    isOverlayPortal = false,
    className = '',
    style,
    onPointerMove,
    onPointerEnter,
    onPointerLeave,
    onPointerDown,
    onPointerUp,
    onPointerCancel,
    children,
    ...rest
  },
  forwardedRef,
) {
  const innerRef = useRef<HTMLDivElement | null>(null);
  const setRef = useCallback(
    (node: HTMLDivElement | null) => {
      innerRef.current = node;
      if (typeof forwardedRef === 'function') forwardedRef(node);
      else if (forwardedRef) forwardedRef.current = node;
    },
    [forwardedRef],
  );

  const mode = useGlassMode();
  const insideGlass = useContext(InsideGlassContext);
  const effectiveSolid = solid || mode !== 'refract' || (insideGlass && !isOverlayPortal);
  const filterId = useGlassFilter(innerRef, material, radius, effectiveSolid);

  // Calibrated tactile spring state (zero rAF when idle).
  const springRef = useRef({
    sx: { value: 1, velocity: 0, target: 1, config: SPRINGS.spatialFast, precision: 0.001 },
    sy: { value: 1, velocity: 0, target: 1, config: SPRINGS.spatialFast, precision: 0.001 },
    tx: { value: 0, velocity: 0, target: 0, config: SPRINGS.spatialFast, precision: 0.02 },
    ty: { value: 0, velocity: 0, target: 0, config: SPRINGS.spatialFast, precision: 0.02 },
    cancel: null as (() => void) | null,
  });

  useEffect(() => {
    const s = springRef.current;
    return () => {
      s.cancel?.();
      s.cancel = null;
    };
  }, []);

  const animateTactile = useCallback(() => {
    if (prefersReducedMotion()) return;
    const s = springRef.current;
    if (s.cancel) return;
    s.cancel = scheduleSpring((dt) => {
      const dsx = stepSpring(s.sx, dt);
      const dsy = stepSpring(s.sy, dt);
      const dtx = stepSpring(s.tx, dt);
      const dty = stepSpring(s.ty, dt);
      const done = dsx && dsy && dtx && dty;
      const el = innerRef.current;
      if (el) {
        const atIdentity =
          Math.abs(s.sx.value - 1) <= 0.001 &&
          Math.abs(s.sy.value - 1) <= 0.001 &&
          Math.abs(s.tx.value) <= 0.02 &&
          Math.abs(s.ty.value) <= 0.02;
        if (done && atIdentity) {
          el.style.transform = '';
          el.style.willChange = '';
        } else {
          el.style.willChange = done ? '' : 'transform';
          el.style.transform = `translate3d(${s.tx.value.toFixed(2)}px, ${s.ty.value.toFixed(2)}px, 0) scale(${s.sx.value.toFixed(4)}, ${s.sy.value.toFixed(4)})`;
        }
      }
      if (done) {
        s.cancel = null;
      }
      return done;
    });
  }, []);

  const handlePointerEnter = (e: React.PointerEvent<HTMLDivElement>) => {
    if (interactive && !prefersReducedMotion()) {
      const s = springRef.current;
      s.sx.target = TACTILE.hoverScale;
      s.sy.target = TACTILE.hoverScale;
      s.sx.velocity += 0.14; // subtle single wobble impulse (calibrated)
      animateTactile();
    }
    onPointerEnter?.(e);
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const el = innerRef.current;
    if (el && (interactive || material === 'card')) {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        const px = ((e.clientX - rect.left) / rect.width) * 100;
        const py = ((e.clientY - rect.top) / rect.height) * 100;
        el.style.setProperty('--lg-hx', `${px.toFixed(1)}%`);
        el.style.setProperty('--lg-hy', `${py.toFixed(1)}%`);
        if (interactive && !prefersReducedMotion()) {
          const nx = (e.clientX - rect.left) / rect.width - 0.5;
          const ny = (e.clientY - rect.top) / rect.height - 0.5;
          const s = springRef.current;
          s.tx.target = nx * 2 * TACTILE.maxLeanPx;
          s.ty.target = ny * 2 * TACTILE.maxLeanPx;
          animateTactile();
        }
      }
    }
    onPointerMove?.(e);
  };

  const handlePointerLeave = (e: React.PointerEvent<HTMLDivElement>) => {
    const el = innerRef.current;
    if (el) {
      el.style.setProperty('--lg-hx', '50%');
      el.style.setProperty('--lg-hy', '0%');
    }
    if (interactive && !prefersReducedMotion()) {
      const s = springRef.current;
      s.sx.target = 1;
      s.sy.target = 1;
      s.tx.target = 0;
      s.ty.target = 0;
      animateTactile();
    }
    onPointerLeave?.(e);
  };

  const handlePointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    if (interactive && !prefersReducedMotion()) {
      const s = springRef.current;
      s.sx.target = TACTILE.pressScaleX;
      s.sy.target = TACTILE.pressScaleY;
      animateTactile();
    }
    onPointerDown?.(e);
  };

  const handlePointerUp = (e: React.PointerEvent<HTMLDivElement>) => {
    if (interactive && !prefersReducedMotion()) {
      const s = springRef.current;
      s.sx.target = TACTILE.hoverScale;
      s.sy.target = TACTILE.hoverScale;
      animateTactile();
    }
    onPointerUp?.(e);
  };

  const state: 'refract' | 'solid' = !effectiveSolid && filterId ? 'refract' : 'solid';
  const radiusCss = radius === 'pill' ? '9999px' : `${radius}px`;
  const mergedStyle = {
    ...style,
    '--lg-radius': radiusCss,
    ...(filterId ? { '--lg-filter-url': `url(#${filterId})` } : {}),
  } as React.CSSProperties;

  return (
    <div
      ref={setRef}
      className={`lg-surface ${className}`.trim()}
      data-glass-material={material}
      data-glass-tone={material === 'tinted' ? tone : undefined}
      data-glass-state={state}
      style={mergedStyle}
      onPointerEnter={handlePointerEnter}
      onPointerMove={handlePointerMove}
      onPointerLeave={handlePointerLeave}
      onPointerDown={handlePointerDown}
      onPointerUp={handlePointerUp}
      onPointerCancel={onPointerCancel ?? handlePointerLeave}
      {...rest}
    >
      <div className="lg-content">
        <InsideGlassContext.Provider value={true}>{children}</InsideGlassContext.Provider>
      </div>
    </div>
  );
});
