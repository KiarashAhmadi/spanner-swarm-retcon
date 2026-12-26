export function Icon({
  name,
  filled = false,
  size,
  className = '',
  label,
}: {
  name: string;
  filled?: boolean;
  size?: 'sm' | 'lg';
  className?: string;
  label?: string;
}) {
  return (
    <span
      className={`ms-icon ${filled ? 'filled' : ''} ${size ?? ''} ${className}`.trim()}
      aria-hidden={label ? undefined : true}
      aria-label={label}
    >
      {name}
    </span>
  );
}
