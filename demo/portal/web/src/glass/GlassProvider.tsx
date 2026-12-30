import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import {
  detectGlassSupport,
  getDisplacementMap,
  MATERIAL_SPECS,
  type GlassMaterial,
  type GlassMode,
} from './displacement';

interface FilterEntry {
  id: string;
  key: string;
  refs: number;
  width: number;
  height: number;
  material: GlassMaterial;
  dataUrl: string;
  scaleR: number;
  scaleG: number;
  scaleB: number;
  frost: number;
  saturate: number;
}

interface GlassRegistryValue {
  mode: GlassMode;
  acquire: (width: number, height: number, radius: number, material: GlassMaterial) => string | null;
  release: (key: string) => void;
}

const GlassRegistryContext = createContext<GlassRegistryValue>({
  mode: 'fallback',
  acquire: () => null,
  release: () => {},
});

/** Prevents glass inside glass: nested GlassSurface elements auto-render in their solid M3 form. */
export const InsideGlassContext = createContext<boolean>(false);

export function GlassProvider({ children }: { children: React.ReactNode }) {
  const [mode, setMode] = useState<GlassMode>(() => (detectGlassSupport() ? 'refract' : 'fallback'));
  const [filters, setFilters] = useState<Map<string, FilterEntry>>(() => new Map());

  useEffect(() => {
    document.documentElement.dataset.glassMode = mode;
  }, [mode]);

  useEffect(() => {
    if (typeof window === 'undefined' || !window.matchMedia) return;
    const mq = window.matchMedia('(prefers-reduced-transparency: reduce)');
    const onChange = () => setMode(detectGlassSupport() ? 'refract' : 'fallback');
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

  const release = useCallback((key: string) => {
    setFilters((prev) => {
      const existing = prev.get(key);
      if (!existing) return prev;
      const next = new Map(prev);
      if (existing.refs <= 1) {
        next.delete(key);
      } else {
        next.set(key, { ...existing, refs: existing.refs - 1 });
      }
      return next;
    });
  }, []);

  // Expose lightweight deterministic ID lookup by keeping key->id stable without relying on state callback timing.
  const idMapRef = React.useRef<Map<string, string>>(new Map());

  const stableAcquire = useCallback(
    (width: number, height: number, radius: number, material: GlassMaterial): { id: string; key: string } | null => {
      if (mode !== 'refract') return null;
      const w = Math.max(16, Math.round(width));
      const h = Math.max(16, Math.round(height));
      const r = Math.min(Math.max(0, Math.round(radius)), Math.floor(Math.min(w, h) * 0.5));
      const qw = w > 240 ? Math.round(w / 4) * 4 : w;
      const qh = h > 240 ? Math.round(h / 4) * 4 : h;
      const key = `${material}:${qw}x${qh}r${r}`;

      const map = getDisplacementMap(qw, qh, r);
      if (!map) return null;

      let id = idMapRef.current.get(key);
      if (!id) {
        id = `lg-f-${key.replace(/[^a-zA-Z0-9_-]/g, '-')}`;
        idMapRef.current.set(key, id);
      }

      const spec = MATERIAL_SPECS[material];
      // DisplacementMap: shift = scale * (channel/255 - 0.5).
      // Scale tuned so convex rim shows crisp crown-glass bending (~1.5-2px spectral fringe at edge, 0 in flat center).
      const baseScale = map.maxShift * 4.4 * spec.refraction;
      const dispDelta = Math.min(5.0, spec.dispersion * 6.0);
      const scaleR = Math.max(0, baseScale - dispDelta);
      const scaleG = baseScale;
      const scaleB = baseScale + dispDelta;

      setFilters((prev) => {
        const existing = prev.get(key);
        const next = new Map(prev);
        if (existing) {
          next.set(key, { ...existing, refs: existing.refs + 1 });
        } else {
          next.set(key, {
            id: id!,
            key,
            refs: 1,
            width: map.width,
            height: map.height,
            material,
            dataUrl: map.dataUrl,
            scaleR,
            scaleG,
            scaleB,
            frost: spec.frost,
            saturate: spec.saturate,
          });
        }
        return next;
      });
      return { id, key };
    },
    [mode],
  );

  // Use stableAcquire internally via a small extended ref-less context.
  const ctxValue = useMemo<GlassRegistryValue>(
    () => ({
      mode,
      acquire: (w, h, r, m) => stableAcquire(w, h, r, m)?.id ?? null,
      release,
    }),
    [mode, stableAcquire, release],
  );

  return (
    <GlassRegistryContext.Provider value={ctxValue}>
      {mode === 'refract' && (
        <svg
          aria-hidden="true"
          data-testid="lg-filter-defs"
          style={{
            position: 'fixed',
            top: 0,
            left: 0,
            width: 1,
            height: 1,
            opacity: 0,
            pointerEvents: 'none',
            zIndex: -1,
          }}
        >
          <defs>
            {Array.from(filters.values()).map((f) => (
              <filter
                key={f.id}
                id={f.id}
                x="0"
                y="0"
                width={f.width}
                height={f.height}
                filterUnits="userSpaceOnUse"
                primitiveUnits="userSpaceOnUse"
                colorInterpolationFilters="sRGB"
              >
                {/* Load the cached convex-bevel displacement map in exact element user-space pixels */}
                <feImage
                  href={f.dataUrl}
                  x="0"
                  y="0"
                  width={f.width}
                  height={f.height}
                  preserveAspectRatio="none"
                  result="dispMap"
                />
                {/* Displace BEFORE subtle frost so curved rim refraction stays crisp, then soften */}
                <feDisplacementMap
                  in="SourceGraphic"
                  in2="dispMap"
                  scale={f.scaleR}
                  xChannelSelector="R"
                  yChannelSelector="G"
                  result="dispR"
                />
                <feColorMatrix
                  in="dispR"
                  type="matrix"
                  values="1 0 0 0 0  0 0 0 0 0  0 0 0 0 0  0 0 0 1 0"
                  result="chR"
                />

                <feDisplacementMap
                  in="SourceGraphic"
                  in2="dispMap"
                  scale={f.scaleG}
                  xChannelSelector="R"
                  yChannelSelector="G"
                  result="dispG"
                />
                <feColorMatrix
                  in="dispG"
                  type="matrix"
                  values="0 0 0 0 0  0 1 0 0 0  0 0 0 0 0  0 0 0 1 0"
                  result="chG"
                />

                <feDisplacementMap
                  in="SourceGraphic"
                  in2="dispMap"
                  scale={f.scaleB}
                  xChannelSelector="R"
                  yChannelSelector="G"
                  result="dispB"
                />
                <feColorMatrix
                  in="dispB"
                  type="matrix"
                  values="0 0 0 0 0  0 0 0 0 0  0 0 1 0 0  0 0 0 1 0"
                  result="chB"
                />

                <feBlend in="chR" in2="chG" mode="screen" result="chRG" />
                <feBlend in="chRG" in2="chB" mode="screen" result="recombined" />
                {/* Soft frost with duplicate edge mode to avoid dark halo at rim */}
                <feGaussianBlur
                  in="recombined"
                  stdDeviation={f.frost}
                  edgeMode="duplicate"
                  result="frosted"
                />
                {/* Slight saturation lift so live refracted color stays vivid */}
                <feColorMatrix in="frosted" type="saturate" values={String(f.saturate)} />
              </filter>
            ))}
          </defs>
        </svg>
      )}
      {children}
    </GlassRegistryContext.Provider>
  );
}

export function useGlassMode(): GlassMode {
  return useContext(GlassRegistryContext).mode;
}

export function useGlassFilter(
  ref: React.RefObject<HTMLElement | null>,
  material: GlassMaterial,
  radius: number | 'pill',
  disabled = false,
): string | null {
  const { mode, acquire, release } = useContext(GlassRegistryContext);
  const insideGlass = useContext(InsideGlassContext);
  const active = mode === 'refract' && !insideGlass && !disabled;
  const [filterId, setFilterId] = useState<string | null>(null);

  useEffect(() => {
    if (!active) {
      setFilterId(null);
      return;
    }
    const el = ref.current;
    if (!el) return;

    let currentKey: string | null = null;

    const update = () => {
      const rect = el.getBoundingClientRect();
      if (rect.width < 12 || rect.height < 12) return;
      const w = Math.max(16, Math.round(rect.width));
      const h = Math.max(16, Math.round(rect.height));
      const r = radius === 'pill' ? Math.floor(Math.min(w, h) * 0.5) : radius;
      const qw = w > 240 ? Math.round(w / 4) * 4 : w;
      const qh = h > 240 ? Math.round(h / 4) * 4 : h;
      const nextKey = `${material}:${qw}x${qh}r${Math.min(r, Math.floor(Math.min(w, h) * 0.5))}`;
      if (nextKey === currentKey) return;

      const prevKey = currentKey;
      const id = acquire(w, h, r, material);
      currentKey = nextKey;
      setFilterId(id);
      if (prevKey) release(prevKey);
    };

    update();
    if (typeof ResizeObserver === 'undefined') {
      return () => {
        if (currentKey) release(currentKey);
      };
    }
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => {
      ro.disconnect();
      if (currentKey) release(currentKey);
    };
  }, [active, acquire, release, ref, material, radius]);

  return filterId;
}
