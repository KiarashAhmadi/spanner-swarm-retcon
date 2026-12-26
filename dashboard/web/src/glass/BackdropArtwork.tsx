import React from 'react';

/**
 * Quiet brand-palette backdrop artwork (real-glass.md §5):
 * - Dark mode: Night grid (fine 36px lines over deep slate-blue with soft violet/blue corner glows).
 * - Light mode: Contours (calm topographic concentric rings + delicate seam lines in Retcon blue/teal).
 */
export const BackdropArtwork = React.memo(function BackdropArtwork({ theme }: { theme: 'dark' | 'light' }) {
  return (
    <div className="app-backdrop" aria-hidden="true">
      {theme === 'dark' ? (
        <svg className="app-backdrop-svg" xmlns="http://www.w3.org/2000/svg">
          <defs>
            <pattern id="retcon-night-grid" width="36" height="36" patternUnits="userSpaceOnUse">
              <path
                d="M 36 0 L 0 0 0 36"
                fill="none"
                stroke="rgba(168, 199, 250, 0.085)"
                strokeWidth="1"
              />
            </pattern>
            <pattern id="retcon-night-major" width="180" height="180" patternUnits="userSpaceOnUse">
              <path
                d="M 180 0 L 0 0 0 180"
                fill="none"
                stroke="rgba(168, 199, 250, 0.14)"
                strokeWidth="1"
              />
              <circle cx="0" cy="0" r="1.5" fill="rgba(127, 207, 255, 0.35)" />
            </pattern>
          </defs>
          <rect width="100%" height="100%" fill="url(#retcon-night-grid)" />
          <rect width="100%" height="100%" fill="url(#retcon-night-major)" />
          {/* Subtle diagonal causal seams */}
          <g stroke="rgba(101, 85, 235, 0.12)" strokeWidth="1" fill="none">
            <line x1="-10%" y1="22%" x2="48%" y2="-8%" />
            <line x1="60%" y1="110%" x2="112%" y2="46%" />
          </g>
        </svg>
      ) : (
        <svg
          className="app-backdrop-svg"
          xmlns="http://www.w3.org/2000/svg"
          viewBox="0 0 1440 900"
          preserveAspectRatio="xMidYMid slice"
        >
          <rect width="1440" height="900" fill="#f4f7fc" />
          {/* Two families of calm concentric contour rings */}
          <g fill="none" stroke="rgba(11, 87, 208, 0.11)" strokeWidth="1.2">
            {Array.from({ length: 14 }).map((_, i) => (
              <circle key={`a-${i}`} cx="220" cy="140" r={90 + i * 58} />
            ))}
          </g>
          <g fill="none" stroke="rgba(0, 99, 155, 0.1)" strokeWidth="1.1">
            {Array.from({ length: 15 }).map((_, i) => (
              <circle key={`b-${i}`} cx="1220" cy="760" r={80 + i * 56} />
            ))}
          </g>
          {/* Faint horizontal seams so floating header bars refract clean edges */}
          <g stroke="rgba(11, 87, 208, 0.06)" strokeWidth="1">
            {Array.from({ length: 12 }).map((_, i) => (
              <line key={`h-${i}`} x1="0" y1={72 + i * 74} x2="1440" y2={72 + i * 74} />
            ))}
          </g>
        </svg>
      )}
    </div>
  );
});
