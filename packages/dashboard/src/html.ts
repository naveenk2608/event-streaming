/** Escapes text for HTML, so topic names, keys and values from the cluster can never inject markup. */
export function esc(value: unknown): string {
  return String(value)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

export function partitionHealth(p: {
  leader: number;
  isr: number[];
  replicas: number[];
}): '' | 'warn' | 'offline' {
  if (p.leader < 0) return 'offline';
  return p.isr.length < p.replicas.length ? 'warn' : '';
}

/** A small inline SVG line of the last values, for lag over time. */
export function sparkline(values: number[], width = 160, height = 32): string {
  if (values.length < 2) return '<span class="muted">collecting…</span>';
  const max = Math.max(1, ...values);
  const step = width / (values.length - 1);
  const points = values
    .map((v, i) => `${(i * step).toFixed(1)},${(height - (v / max) * (height - 2) - 1).toFixed(1)}`)
    .join(' ');
  return `<svg class="spark" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-label="lag over time"><polyline fill="none" stroke="currentColor" stroke-width="1.5" points="${points}"/></svg>`;
}
