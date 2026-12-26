/**
 * Zero-idle damped-spring scheduler (calibrated for dense productivity tools, mass = 1).
 * Runs requestAnimationFrame ONLY while at least one spring is moving and the tab is visible.
 */

export interface SpringConfig {
  stiffness: number;
  damping: number;
}

export const SPRINGS = {
  spatialFast: { stiffness: 520, damping: 36 },
  spatialDefault: { stiffness: 380, damping: 30 },
  spatialSlow: { stiffness: 240, damping: 25 },
  effectsFast: { stiffness: 660, damping: 51.4 },
  effectsDefault: { stiffness: 420, damping: 41.0 },
  effectsSlow: { stiffness: 260, damping: 32.2 },
} as const;

export const TACTILE = {
  hoverScale: 1.012,
  pressScaleX: 0.985,
  pressScaleY: 0.968,
  maxLeanPx: 2.0,
  stretchPerSpeed: 0.018,
} as const;

export interface SpringState {
  value: number;
  velocity: number;
  target: number;
  config: SpringConfig;
  precision: number;
}

export function stepSpring(s: SpringState, dtSec: number): boolean {
  const dt = Math.min(dtSec, 0.05);
  const disp = s.value - s.target;
  const force = -s.config.stiffness * disp - s.config.damping * s.velocity;
  s.velocity += force * dt;
  s.value += s.velocity * dt;

  if (Math.abs(s.value - s.target) <= s.precision && Math.abs(s.velocity) <= s.precision * 10) {
    s.value = s.target;
    s.velocity = 0;
    return true; // settled
  }
  return false;
}

export function prefersReducedMotion(): boolean {
  if (typeof window === 'undefined' || !window.matchMedia) return false;
  return window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}

type Subscriber = (dtSec: number) => boolean; // returns true when settled

const active = new Set<Subscriber>();
let rafId: number | null = null;
let lastTime = 0;
let totalFrames = 0;

function tick(now: number) {
  rafId = null;
  if (typeof document !== 'undefined' && document.hidden) {
    lastTime = 0;
    return;
  }
  totalFrames++;
  const dtSec = lastTime > 0 ? (now - lastTime) / 1000 : 1 / 60;
  lastTime = now;

  for (const fn of Array.from(active)) {
    const settled = fn(dtSec);
    if (settled) {
      active.delete(fn);
    }
  }

  if (active.size > 0) {
    rafId = requestAnimationFrame(tick);
  } else {
    lastTime = 0;
  }
}

export function scheduleSpring(fn: Subscriber): () => void {
  active.add(fn);
  if (rafId === null && (typeof document === 'undefined' || !document.hidden)) {
    lastTime = performance.now();
    rafId = requestAnimationFrame(tick);
  }
  return () => {
    active.delete(fn);
    if (active.size === 0 && rafId !== null) {
      cancelAnimationFrame(rafId);
      rafId = null;
      lastTime = 0;
    }
  };
}

export function getSpringMetrics() {
  return { activeCount: active.size, totalFrames, rafRunning: rafId !== null };
}

if (typeof document !== 'undefined') {
  document.addEventListener('visibilitychange', () => {
    if (document.hidden && rafId !== null) {
      cancelAnimationFrame(rafId);
      rafId = null;
      lastTime = 0;
    } else if (!document.hidden && active.size > 0 && rafId === null) {
      lastTime = performance.now();
      rafId = requestAnimationFrame(tick);
    }
  });
}
