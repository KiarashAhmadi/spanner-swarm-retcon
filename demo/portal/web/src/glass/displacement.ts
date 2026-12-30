export type GlassMaterial = 'clear' | 'lens' | 'tinted' | 'card' | 'bar' | 'overlay';
export type GlassTone = 'primary' | 'primary-container' | 'error' | 'tertiary';
export type GlassMode = 'refract' | 'fallback';

export interface MaterialSpec {
  /** Multiplier on reference outer-edge displacement (40% of bevel width). */
  refraction: number;
  /** Rim-only chromatic dispersion factor (0..1). */
  dispersion: number;
  /** Frost Gaussian blur stdDeviation (CSS px). */
  frost: number;
  /** Subtle saturation lift to preserve jewel-like live color under tint. */
  saturate: number;
}

export const MATERIAL_SPECS: Record<GlassMaterial, MaterialSpec> = {
  clear: { refraction: 0.95, dispersion: 0.65, frost: 0.7, saturate: 1.24 },
  lens: { refraction: 1.15, dispersion: 0.78, frost: 0.4, saturate: 1.28 },
  tinted: { refraction: 0.75, dispersion: 0.35, frost: 2.2, saturate: 1.16 },
  card: { refraction: 0.68, dispersion: 0.42, frost: 2.4, saturate: 1.14 },
  bar: { refraction: 0.62, dispersion: 0.34, frost: 3.6, saturate: 1.16 },
  overlay: { refraction: 0.55, dispersion: 0.28, frost: 6.2, saturate: 1.08 },
};

export interface DisplacementMapResult {
  dataUrl: string;
  width: number;
  height: number;
  bevel: number;
  maxShift: number;
}

const mapCache = new Map<string, DisplacementMapResult>();
const MAX_CACHE_ENTRIES = 128;

/**
 * Signed distance from the outer boundary of a rounded rectangle centered at (w/2, h/2).
 * Returns negative inside, 0 on boundary, positive outside.
 */
function roundedRectSdf(x: number, y: number, w: number, h: number, r: number): { d: number; nx: number; ny: number } {
  const cx = w * 0.5;
  const cy = h * 0.5;
  const hx = Math.max(0, cx - r);
  const hy = Math.max(0, cy - r);
  const px = x - cx;
  const py = y - cy;
  const qx = Math.abs(px) - hx;
  const qy = Math.abs(py) - hy;

  const sx = px < 0 ? -1 : 1;
  const sy = py < 0 ? -1 : 1;

  if (qx > 0 && qy > 0) {
    const len = Math.hypot(qx, qy) || 1;
    const d = len - r;
    // Outward normal: (sx * qx/len, sy * qy/len); inward is negated.
    return { d, nx: -(sx * qx) / len, ny: -(sy * qy) / len };
  }
  if (qx > qy) {
    return { d: qx - r, nx: -sx, ny: 0 };
  }
  return { d: qy - r, nx: 0, ny: -sy };
}

/**
 * Compute convex-bevel displacement profile value in [0, 1].
 * distInward = 0 at the outer edge, bevel at the start of the flat center.
 * Returns 0 everywhere in the flat center so labels stay sharp and undistorted.
 */
export function bevelSlope(distInward: number, bevel: number): number {
  if (distInward <= 0) return 1;
  if (distInward >= bevel) return 0;
  // Normalized u: 0 at outer edge, 1 where flat interior begins.
  const u = distInward / bevel;
  // Smooth convex bevel with full-band refraction and gentle zero-slope entry to the flat center.
  const t = 1 - u;
  return Math.pow(t, 1.45);
}

/**
 * Generate a cached PNG displacement map encoding inward convex-bevel shifts in R (X) and G (Y).
 * 128 = zero displacement (flat calm center).
 * Bevel width = clamp(min(w, h) / 4, 7, 24) per real-glass.md §4.
 */
export function getDisplacementMap(width: number, height: number, radius: number): DisplacementMapResult | null {
  const w = Math.max(16, Math.round(width));
  const h = Math.max(16, Math.round(height));
  const r = Math.min(Math.max(0, Math.round(radius)), Math.floor(Math.min(w, h) * 0.5));
  const bevel = Math.min(24, Math.max(7, Math.round(Math.min(w, h) * 0.25)));
  const maxShift = bevel * 0.4;

  // Quantize large dimensions slightly to share maps across similar surfaces.
  const qw = w > 240 ? Math.round(w / 4) * 4 : w;
  const qh = h > 240 ? Math.round(h / 4) * 4 : h;
  const key = `${qw}x${qh}r${r}b${bevel}`;
  const cached = mapCache.get(key);
  if (cached) return cached;

  if (typeof document === 'undefined') return null;

  // Downsample only very large overlays slightly for fast generation; SVG stretches smoothly.
  const scale = Math.max(qw, qh) > 640 ? 0.5 : 1;
  const cw = Math.max(16, Math.round(qw * scale));
  const ch = Math.max(16, Math.round(qh * scale));
  const cr = r * scale;
  const cbevel = bevel * scale;

  const canvas = document.createElement('canvas');
  canvas.width = cw;
  canvas.height = ch;
  const ctx = canvas.getContext('2d');
  if (!ctx) return null;

  const img = ctx.createImageData(cw, ch);
  const data = img.data;

  for (let y = 0; y < ch; y++) {
    const py = y + 0.5;
    for (let x = 0; x < cw; x++) {
      const px = x + 0.5;
      const idx = (y * cw + x) * 4;
      const { d, nx, ny } = roundedRectSdf(px, py, cw, ch, cr);
      const distInward = -d;
      if (distInward >= cbevel) {
        data[idx] = 128;
        data[idx + 1] = 128;
        data[idx + 2] = 128;
        data[idx + 3] = 255;
        continue;
      }
      const slope = bevelSlope(distInward, cbevel);
      // Encode inward shift into R/G channels in [0, 255], centered at 128.
      const rx = Math.max(0, Math.min(255, Math.round(128 + nx * slope * 127)));
      const gy = Math.max(0, Math.min(255, Math.round(128 + ny * slope * 127)));
      data[idx] = rx;
      data[idx + 1] = gy;
      data[idx + 2] = 128;
      data[idx + 3] = 255;
    }
  }

  ctx.putImageData(img, 0, 0);
  const result: DisplacementMapResult = {
    dataUrl: canvas.toDataURL('image/png'),
    width: qw,
    height: qh,
    bevel,
    maxShift,
  };

  if (mapCache.size >= MAX_CACHE_ENTRIES) {
    const oldest = mapCache.keys().next().value;
    if (oldest) mapCache.delete(oldest);
  }
  mapCache.set(key, result);
  return result;
}

/**
 * Detect whether the current browser reliably supports SVG feDisplacementMap inside backdrop-filter.
 * Only Chromium/Blink currently implements live SVG url() backdrop-filter refraction.
 * Safari/WebKit and Firefox get the honest solid tonal fallback (never blur-only).
 */
export function detectGlassSupport(): boolean {
  if (typeof window === 'undefined' || typeof document === 'undefined') return false;

  const params = new URLSearchParams(window.location.search);
  const override = params.get('glass');
  if (override === 'fallback') return false;
  if (override === 'refract') return true;

  if (window.matchMedia && window.matchMedia('(prefers-reduced-transparency: reduce)').matches) {
    return false;
  }

  if (typeof CSS === 'undefined' || !CSS.supports('backdrop-filter', 'url(#lg-probe)')) {
    return false;
  }

  const ua = navigator.userAgent;
  const isChromium = /Chrome|Chromium|Edg|OPR|CriOS|Brave/.test(ua) && !/Firefox|FxiOS/.test(ua);
  const isSafariOnly = /Safari/.test(ua) && !isChromium;
  return isChromium && !isSafariOnly;
}
