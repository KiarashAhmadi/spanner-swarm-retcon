import { describe, expect, it } from 'vitest';
import { bevelSlope, detectGlassSupport, MATERIAL_SPECS } from './displacement';
import { SPRINGS, stepSpring } from './spring';

describe('Liquid Glass bevel slope', () => {
  it('peaks at outer edge (1.0) and drops cleanly to 0 in the flat center', () => {
    expect(bevelSlope(0, 16)).toBe(1);
    expect(bevelSlope(-2, 16)).toBe(1);
    expect(bevelSlope(16, 16)).toBe(0);
    expect(bevelSlope(24, 16)).toBe(0);
  });

  it('decreases monotonically across the convex bevel', () => {
    const a = bevelSlope(2, 16);
    const b = bevelSlope(8, 16);
    const c = bevelSlope(14, 16);
    expect(a).toBeGreaterThan(b);
    expect(b).toBeGreaterThan(c);
    expect(c).toBeGreaterThan(0);
  });

  it('defines all six calibrated materials', () => {
    expect(Object.keys(MATERIAL_SPECS).sort()).toEqual(['bar', 'card', 'clear', 'lens', 'overlay', 'tinted']);
    expect(MATERIAL_SPECS.lens.refraction).toBeGreaterThan(MATERIAL_SPECS.overlay.refraction);
    expect(MATERIAL_SPECS.overlay.frost).toBeGreaterThan(MATERIAL_SPECS.lens.frost);
  });

  it('honors query-param fallback and defaults safely in jsdom without Chromium', () => {
    expect(detectGlassSupport()).toBe(false);
    window.history.replaceState({}, '', '/?glass=fallback');
    expect(detectGlassSupport()).toBe(false);
    window.history.replaceState({}, '', '/?glass=refract');
    expect(detectGlassSupport()).toBe(true);
    window.history.replaceState({}, '', '/');
  });
});

describe('Damped spring scheduler', () => {
  it('settles calibrated spatial spring smoothly to target without running forever', () => {
    const s = { value: 0, velocity: 0, target: 100, config: SPRINGS.spatialDefault, precision: 0.05 };
    let settled = false;
    let steps = 0;
    let maxVal = 0;
    while (!settled && steps < 300) {
      settled = stepSpring(s, 1 / 60);
      if (s.value > maxVal) maxVal = s.value;
      steps++;
    }
    expect(settled).toBe(true);
    expect(s.value).toBe(100);
    expect(s.velocity).toBe(0);
    expect(steps).toBeLessThan(80); // settles well under 1.3s at 60fps
    expect(maxVal).toBeGreaterThan(100); // underdamped spatial spring overshoots slightly
  });

  it('never overshoots critically damped effects spring', () => {
    const s = { value: 0, velocity: 0, target: 1, config: SPRINGS.effectsDefault, precision: 0.001 };
    let settled = false;
    let steps = 0;
    while (!settled && steps < 300) {
      settled = stepSpring(s, 1 / 60);
      expect(s.value).toBeLessThanOrEqual(1.0001);
      steps++;
    }
    expect(settled).toBe(true);
  });
});
