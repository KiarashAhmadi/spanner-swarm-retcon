import { useEffect, useState } from 'react';
import { GlassSurface } from '../glass/GlassSurface';
import type { GlassTone } from '../glass/displacement';
import { Icon } from '../components/Icon';

export type ActionPillState = 'idle' | 'working' | 'succeeded' | 'failed';

export interface ActionPillProps {
  state: ActionPillState;
  idleLabel: string;
  workingLabel?: string;
  succeededLabel?: string;
  failedLabel?: string;
  icon?: string;
  disabled?: boolean;
  onClick: () => void;
  testId?: string;
  title?: string;
}

/**
 * Google Liquid Glass Pattern #3: Action pill with a merging 40px progress droplet.
 * Max one per screen. Zero idle animation; droplet buds with a liquid neck only while working.
 */
export function ActionPill({
  state,
  idleLabel,
  workingLabel = 'Starting…',
  succeededLabel = 'Started',
  failedLabel = 'Retry',
  icon = 'play_arrow',
  disabled = false,
  onClick,
  testId = 'action-pill',
  title,
}: ActionPillProps) {
  const [shaking, setShaking] = useState(false);

  useEffect(() => {
    if (state !== 'failed') {
      setShaking(false);
      return;
    }
    setShaking(true);
    const t = window.setTimeout(() => setShaking(false), 380);
    return () => window.clearTimeout(t);
  }, [state]);

  const tone: GlassTone =
    state === 'succeeded' ? 'tertiary' : state === 'failed' ? 'error' : 'primary';

  const label =
    state === 'working'
      ? workingLabel
      : state === 'succeeded'
        ? succeededLabel
        : state === 'failed'
          ? failedLabel
          : idleLabel;

  const currentIcon =
    state === 'succeeded' ? 'check_circle' : state === 'failed' ? 'error' : icon;

  const isWorking = state === 'working';
  const showDroplet = isWorking;

  const handlePress = () => {
    if (disabled || isWorking) return;
    onClick();
  };

  return (
    <div
      className={`action-pill-group ${showDroplet ? 'is-budded' : ''} ${shaking ? 'is-shaking' : ''}`.trim()}
      data-testid={testId}
      data-action-state={state}
    >
      <GlassSurface
        material="tinted"
        tone={tone}
        radius="pill"
        interactive={!disabled && !isWorking}
        solid={disabled}
        className={`action-pill-main ${disabled ? 'is-disabled' : ''}`.trim()}
        data-testid={`${testId}-surface`}
      >
        <button
          type="button"
          className="action-pill-btn"
          aria-busy={isWorking}
          aria-disabled={disabled || isWorking}
          disabled={disabled}
          onClick={handlePress}
          title={title}
          data-testid={`${testId}-button`}
        >
          {!isWorking && <Icon name={currentIcon} filled={state !== 'idle'} />}
          <span>{label}</span>
        </button>
      </GlassSurface>

      {/* Coupled liquid neck + 40px progress droplet (gap 4px when budded, retracted when idle) */}
      <span className="action-pill-neck" aria-hidden="true">
        <svg width="10" height="24" viewBox="0 0 10 24" xmlns="http://www.w3.org/2000/svg">
          <path d="M0 0 C4 7, 6 7, 10 0 L10 24 C6 17, 4 17, 0 24 Z" fill="currentColor" />
        </svg>
      </span>

      <GlassSurface
        material="tinted"
        tone="primary"
        radius="pill"
        className="action-pill-droplet"
        aria-hidden={!showDroplet}
        data-testid={`${testId}-droplet`}
      >
        {showDroplet && <span className="action-pill-spinner" />}
      </GlassSurface>

      <span className="sr-only" aria-live="polite" data-testid={`${testId}-status`}>
        {state === 'idle' ? '' : label}
      </span>
    </div>
  );
}
