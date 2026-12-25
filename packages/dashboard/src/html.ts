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

const numbers = new Intl.NumberFormat('en-US');
export const num = (n: number): string => numbers.format(n);

export const plural = (n: number, one: string, many = `${one}s`): string =>
  `${num(n)} ${n === 1 ? one : many}`;

const times = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' });

/** A record timestamp in the viewer's time zone; a producer can send any number, so bad ones show as a dash. */
export function formatTime(ms: number): string {
  const date = new Date(ms);
  return Number.isFinite(ms) && !Number.isNaN(date.getTime()) ? times.format(date) : '–';
}

/** A small line of recent values, no axes: the trend matters, the exact values sit beside it. */
export function sparkline(values: number[], label: string, width = 160, height = 32): string {
  if (values.length < 2) return '';
  const max = Math.max(1, ...values);
  const step = width / (values.length - 1);
  const points = values
    .map((v, i) => `${(i * step).toFixed(1)},${(height - (v / max) * (height - 2) - 1).toFixed(1)}`)
    .join(' ');
  return `<svg class="spark" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-label="${esc(label)}"><polyline fill="none" stroke="currentColor" stroke-width="1.5" points="${points}"/></svg>`;
}

export const skeleton = (rows = 4): string =>
  `<div class="skeleton" aria-hidden="true">${'<span></span>'.repeat(rows)}</div>`;

export const empty = (title: string, body = ''): string =>
  `<div class="empty"><strong>${esc(title)}</strong>${body ? `<p>${body}</p>` : ''}</div>`;

export const failure = (title: string, body = ''): string =>
  `<div class="failure" role="alert"><strong>${esc(title)}</strong>${body ? `<p>${esc(body)}</p>` : ''}</div>`;
