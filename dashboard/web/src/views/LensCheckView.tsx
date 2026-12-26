import { useState } from 'react';
import { GlassSurface } from '../glass/GlassSurface';
import { useGlassMode } from '../glass/GlassProvider';
import { TravellingLensTabs } from '../glass/TravellingLensTabs';

/**
 * Deterministic optical lens verification view (/lens-check or ?lensCheck=1).
 * Not linked in operator chrome; used to verify live convex-bevel refraction over a
 * moving high-contrast backdrop, flat calm center, rim-only dispersion, and honest fallback.
 */
export function LensCheckView() {
  const mode = useGlassMode();
  const params = new URLSearchParams(window.location.search);
  const initialOffset = Number(params.get('offset') ?? '0') || 0;
  const [offset, setOffset] = useState(initialOffset);
  const [tab, setTab] = useState<'both' | 'forward' | 'upstream'>('both');

  return (
    <div
      data-testid="lens-check-view"
      style={{
        position: 'relative',
        minHeight: '100%',
        padding: 32,
        display: 'flex',
        flexDirection: 'column',
        gap: 24,
        alignItems: 'center',
        justifyContent: 'center',
      }}
    >
      <div style={{ textAlign: 'center', maxWidth: 640 }}>
        <h1 style={{ margin: '0 0 8px', fontSize: 28, fontWeight: 400 }}>Optical lens verification</h1>
        <p style={{ margin: 0, color: 'var(--md-on-surface-variant)' }}>
          Mode: <strong className="mono" data-testid="lens-check-mode">{mode}</strong> · Shift offset:{' '}
          <strong className="mono" data-testid="lens-check-offset">{offset}px</strong>. Use the controls below to
          move the crisp geometric backdrop behind the stationary lenses.
        </p>
      </div>

      <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap', alignItems: 'center' }}>
        <button
          type="button"
          data-testid="lens-shift-0"
          onClick={() => setOffset(0)}
          style={{
            height: 40,
            padding: '0 18px',
            borderRadius: 9999,
            border: '1px solid var(--md-outline)',
            background: 'var(--md-surface-container-high)',
          }}
        >
          Offset 0px
        </button>
        <button
          type="button"
          data-testid="lens-shift-20"
          onClick={() => setOffset(20)}
          style={{
            height: 40,
            padding: '0 18px',
            borderRadius: 9999,
            border: 'none',
            background: 'var(--md-primary)',
            color: 'var(--md-on-primary)',
            fontWeight: 500,
          }}
        >
          Shift backdrop +20px
        </button>
        <button
          type="button"
          data-testid="lens-shift-step"
          onClick={() => setOffset((o) => (o + 16) % 96)}
          style={{
            height: 40,
            padding: '0 18px',
            borderRadius: 9999,
            border: '1px solid var(--md-outline)',
            background: 'var(--md-surface-container-high)',
          }}
        >
          Step +16px
        </button>
      </div>

      {/* Stage with crisp high-contrast moving geometry behind stationary glass surfaces */}
      <div
        data-testid="lens-stage"
        style={{
          position: 'relative',
          width: 760,
          maxWidth: '100%',
          height: 360,
          borderRadius: 28,
          overflow: 'hidden',
          border: '1px solid var(--md-outline-variant)',
          background: '#0a0f1d',
        }}
      >
        <div
          data-testid="lens-backdrop"
          style={{
            position: 'absolute',
            inset: -120,
            transform: `translate3d(${offset}px, ${Math.round(offset * 0.5)}px, 0)`,
            backgroundImage: [
              'repeating-linear-gradient(0deg, transparent 0 28px, rgba(168, 199, 250, 0.72) 28px 31px)',
              'repeating-linear-gradient(90deg, transparent 0 28px, rgba(109, 213, 140, 0.62) 28px 31px)',
              'repeating-linear-gradient(135deg, transparent 0 64px, rgba(242, 184, 181, 0.55) 64px 70px)',
              'linear-gradient(125deg, #0b1630 0%, #1d2d6b 40%, #0b57d0 70%, #0f5223 100%)',
            ].join(', '),
          }}
        />
        <div
          style={{
            position: 'absolute',
            inset: 0,
            transform: `translate3d(${offset}px, 0, 0)`,
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-around',
            fontFamily: 'var(--font-mono)',
            fontSize: 22,
            fontWeight: 600,
            letterSpacing: '0.18em',
            color: 'rgba(255,255,255,0.45)',
            pointerEvents: 'none',
            userSelect: 'none',
          }}
        >
          <span>SPANNER · MVCC · CAUSAL · CONE</span>
        </div>

        {/* Stationary optical lenses centered in stage */}
        <div
          style={{
            position: 'relative',
            zIndex: 2,
            height: '100%',
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            justifyContent: 'center',
            gap: 24,
            padding: 24,
          }}
        >
          <div style={{ display: 'flex', gap: 20, alignItems: 'center', flexWrap: 'wrap', justifyContent: 'center' }}>
            <GlassSurface
              material="clear"
              radius="pill"
              interactive
              data-testid="lens-clear-pill"
              style={{
                width: 220,
                height: 64,
                display: 'inline-flex',
                alignItems: 'center',
                justifyContent: 'center',
                fontWeight: 500,
                fontSize: 15,
              }}
            >
              Clear lens pill
            </GlassSurface>

            <GlassSurface
              material="card"
              radius={28}
              data-testid="lens-card"
              style={{
                width: 280,
                height: 112,
                padding: '18px 24px',
                display: 'flex',
                flexDirection: 'column',
                justifyContent: 'center',
                gap: 6,
              }}
            >
              <span style={{ fontWeight: 500, fontSize: 16 }}>Card glass surface</span>
              <span style={{ fontSize: 13, color: 'var(--lg-ink-muted)' }}>
                Flat calm center · curved convex rim
              </span>
            </GlassSurface>
          </div>

          <div style={{ display: 'flex', gap: 20, alignItems: 'center', flexWrap: 'wrap', justifyContent: 'center' }}>
            <GlassSurface
              material="tinted"
              tone="primary"
              radius="pill"
              interactive
              data-testid="lens-tinted-pill"
              style={{
                height: 48,
                padding: '0 24px',
                display: 'inline-flex',
                alignItems: 'center',
                justifyContent: 'center',
                fontWeight: 500,
              }}
            >
              Tinted primary
            </GlassSurface>

            <TravellingLensTabs
              ariaLabel="Lens direction check"
              testId="lens-check-tabs"
              floating
              value={tab}
              onChange={setTab}
              options={[
                { value: 'both', label: 'Both' },
                { value: 'forward', label: 'Forward' },
                { value: 'upstream', label: 'Upstream' },
              ]}
            />
          </div>
        </div>
      </div>
    </div>
  );
}
