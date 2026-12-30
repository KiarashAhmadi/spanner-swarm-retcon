import React from 'react';

export type ProductSlug =
  | 'headphones'
  | 'keyboard'
  | 'lamp'
  | 'speaker'
  | 'watch'
  | 'backpack'
  | 'kettle'
  | 'camera'
  | 'charger'
  | 'monitor';

interface ProductArtProps {
  slug?: string | null;
  size?: number;
  label?: string;
  className?: string;
}

const PALETTES: Record<ProductSlug, { bg: string; accent: string }> = {
  headphones: { bg: '#E3ECFD', accent: '#0B57D0' },
  keyboard: { bg: '#E6F0EC', accent: '#146C2E' },
  lamp: { bg: '#FEF0D4', accent: '#B06000' },
  speaker: { bg: '#E8EAF6', accent: '#3949AB' },
  watch: { bg: '#FCE8E6', accent: '#B3261E' },
  backpack: { bg: '#E0F2F1', accent: '#00695C' },
  kettle: { bg: '#F3E8FD', accent: '#6B3FA0' },
  camera: { bg: '#E4EAF2', accent: '#2C3E55' },
  charger: { bg: '#E1F5FE', accent: '#00639B' },
  monitor: { bg: '#E8EDF5', accent: '#1D3557' },
};

function renderGlyph(slug: string): React.ReactNode {
  switch (slug) {
    case 'headphones':
      return (
        <>
          <path d="M12 28v-4a12 12 0 0 1 24 0v4" fill="none" stroke="#1E3A6E" strokeWidth="4" strokeLinecap="round" />
          <path d="M14 25a10 10 0 0 1 20 0" fill="none" stroke="#5C8DF6" strokeWidth="1.5" strokeLinecap="round" />
          <rect x="9" y="25" width="7.5" height="13" rx="3.75" fill="#0B57D0" />
          <rect x="31.5" y="25" width="7.5" height="13" rx="3.75" fill="#0B57D0" />
          <rect x="11" y="27.5" width="2.2" height="8" rx="1.1" fill="#A8C7FA" />
          <rect x="34.8" y="27.5" width="2.2" height="8" rx="1.1" fill="#A8C7FA" />
        </>
      );
    case 'keyboard':
      return (
        <>
          <rect x="6" y="15" width="36" height="19" rx="4" fill="#1F3B2C" />
          <rect x="8" y="17" width="32" height="15" rx="2.5" fill="#2E5942" />
          {[10, 15, 20, 25, 30, 35].map((x) => (
            <rect key={`r1-${x}`} x={x} y="19" width="3.4" height="3.2" rx="0.8" fill="#E6F4EA" />
          ))}
          {[10, 15.5, 21, 26.5, 32].map((x) => (
            <rect key={`r2-${x}`} x={x} y="23.4" width="3.8" height="3.2" rx="0.8" fill="#C4EED0" />
          ))}
          <rect x="10" y="27.8" width="4.5" height="2.6" rx="0.8" fill="#6DD58C" />
          <rect x="16" y="27.8" width="16" height="2.6" rx="0.8" fill="#F9AB00" />
          <rect x="33.5" y="27.8" width="4.5" height="2.6" rx="0.8" fill="#6DD58C" />
        </>
      );
    case 'lamp':
      return (
        <>
          <ellipse cx="24" cy="39" rx="11" ry="3" fill="#B06000" />
          <rect x="22" y="24" width="4" height="14" rx="2" fill="#D9822B" />
          <path d="M12 25c0-8 5.2-14 12-14s12 6 12 14H12Z" fill="#F9AB00" />
          <ellipse cx="24" cy="25" rx="12" ry="2.6" fill="#FFE082" />
          <path d="M16 18c1.5-3 4.2-4.8 7.5-5" fill="none" stroke="#FFF8E1" strokeWidth="1.8" strokeLinecap="round" />
        </>
      );
    case 'speaker':
      return (
        <>
          <rect x="12" y="9" width="24" height="30" rx="7" fill="#283593" />
          <rect x="14.5" y="11.5" width="19" height="25" rx="5" fill="#3949AB" />
          <circle cx="24" cy="19" r="3.6" fill="#1A237E" />
          <circle cx="24" cy="19" r="1.4" fill="#9FA8DA" />
          <circle cx="24" cy="29.5" r="5.5" fill="#1A237E" />
          <circle cx="24" cy="29.5" r="3.2" fill="#5C6BC0" />
          <circle cx="24" cy="29.5" r="1.1" fill="#E8EAF6" />
        </>
      );
    case 'watch':
      return (
        <>
          <rect x="18" y="6" width="12" height="10" rx="3" fill="#B3261E" />
          <rect x="18" y="32" width="12" height="10" rx="3" fill="#B3261E" />
          <rect x="13" y="13" width="22" height="22" rx="6" fill="#2B1B1B" />
          <rect x="15.5" y="15.5" width="17" height="17" rx="4" fill="#121417" />
          <circle cx="24" cy="24" r="5.5" fill="none" stroke="#F28B82" strokeWidth="2" strokeDasharray="24 10" />
          <path d="M24 20.5V24l2.5 1.8" fill="none" stroke="#FFFFFF" strokeWidth="1.6" strokeLinecap="round" />
          <rect x="35" y="20" width="2.5" height="6" rx="1.2" fill="#8C1D18" />
        </>
      );
    case 'backpack':
      return (
        <>
          <path d="M19 13v-2a5 5 0 0 1 10 0v2" fill="none" stroke="#004D40" strokeWidth="3" strokeLinecap="round" />
          <rect x="12" y="13" width="24" height="26" rx="7" fill="#00695C" />
          <path d="M14 21a10 10 0 0 1 20 0v1H14v-1Z" fill="#00897B" />
          <rect x="15" y="25" width="18" height="10" rx="3" fill="#004D40" />
          <line x1="17" y1="28.5" x2="31" y2="28.5" stroke="#80CBC4" strokeWidth="1.6" strokeLinecap="round" />
          <circle cx="27" cy="28.5" r="1.4" fill="#F9AB00" />
        </>
      );
    case 'kettle':
      return (
        <>
          <path d="M14 29c-4-1-5.5-5-4-10" fill="none" stroke="#4A2574" strokeWidth="2.8" strokeLinecap="round" />
          <path d="M33 20h3a4 4 0 0 1 0 11h-3" fill="none" stroke="#4A2574" strokeWidth="3" strokeLinecap="round" />
          <path d="M16 18h16l2 18a2 2 0 0 1-2 2H16a2 2 0 0 1-2-2l2-18Z" fill="#6B3FA0" />
          <rect x="16" y="15" width="16" height="3.5" rx="1.75" fill="#9575CD" />
          <circle cx="24" cy="13.5" r="2.2" fill="#4A2574" />
          <line x1="19" y1="22" x2="18.2" y2="33" stroke="#D1C4E9" strokeWidth="1.6" strokeLinecap="round" />
        </>
      );
    case 'camera':
      return (
        <>
          <path d="M17 14l2.2-3h9.6l2.2 3H17Z" fill="#1B2A3D" />
          <rect x="9" y="14" width="30" height="22" rx="4.5" fill="#2C3E55" />
          <rect x="12" y="17" width="5" height="2.4" rx="1.2" fill="#F9AB00" />
          <circle cx="25" cy="25" r="7.2" fill="#111923" />
          <circle cx="25" cy="25" r="4.8" fill="#0B57D0" />
          <circle cx="25" cy="25" r="2.4" fill="#081C3A" />
          <circle cx="26.8" cy="23.2" r="1.2" fill="#A8C7FA" />
        </>
      );
    case 'charger':
      return (
        <>
          <rect x="14" y="12" width="20" height="25" rx="4.5" fill="#00639B" />
          <rect x="17" y="15" width="14" height="19" rx="2.5" fill="#0277BD" />
          <path d="M25.5 18.5L20 25h4l-1.5 5.5L28 24h-4l1.5-5.5Z" fill="#FFE082" />
          <rect x="19" y="8" width="2.8" height="4.5" rx="1" fill="#455A64" />
          <rect x="26.2" y="8" width="2.8" height="4.5" rx="1" fill="#455A64" />
        </>
      );
    case 'monitor':
      return (
        <>
          <rect x="7" y="10" width="34" height="22" rx="3.5" fill="#1D3557" />
          <rect x="9.5" y="12.5" width="29" height="17" rx="1.5" fill="#0B57D0" />
          <path d="M9.5 24l8-6 6 5 5-4 10 7v3.5h-29V24Z" fill="#7FCFFF" opacity="0.7" />
          <rect x="21" y="32" width="6" height="4.5" fill="#455A64" />
          <rect x="15" y="36" width="18" height="2.8" rx="1.4" fill="#1D3557" />
        </>
      );
    default:
      return (
        <>
          <path d="M24 10l13 7v14l-13 7-13-7V17l13-7Z" fill="#5C6BC0" />
          <path d="M24 10l13 7-13 7-13-7 13-7Z" fill="#9FA8DA" />
          <path d="M24 24l13-7v14l-13 7V24Z" fill="#3949AB" />
        </>
      );
  }
}

export const ProductArt = React.memo(function ProductArt({
  slug,
  size = 44,
  label,
  className = '',
}: ProductArtProps) {
  const key = (slug ?? '').toLowerCase() as ProductSlug;
  const palette = PALETTES[key] ?? { bg: '#E6ECF6', accent: '#0B57D0' };

  return (
    <span
      className={`product-art ${className}`.trim()}
      style={{
        width: size,
        height: size,
        borderRadius: Math.max(8, Math.round(size * 0.26)),
        background: `linear-gradient(145deg, ${palette.bg} 0%, #FFFFFF 100%)`,
        border: `1px solid color-mix(in srgb, ${palette.accent} 18%, transparent)`,
        display: 'inline-flex',
        alignItems: 'center',
        justifyContent: 'center',
        flexShrink: 0,
        overflow: 'hidden',
      }}
      role={label ? 'img' : undefined}
      aria-label={label}
      aria-hidden={label ? undefined : true}
    >
      <svg width={size} height={size} viewBox="0 0 48 48" xmlns="http://www.w3.org/2000/svg">
        {renderGlyph(key)}
      </svg>
    </span>
  );
});
