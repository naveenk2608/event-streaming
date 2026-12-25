/**
 * The dashboard's stylesheet. Every colour and font comes from the tokens at the top; the dark theme only
 * re-declares them. Status is told by words and text colour, never by decoration.
 */
export const STYLE = `
:root {
  --font-ui: system-ui, -apple-system, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;
  --font-mono: ui-monospace, 'SFMono-Regular', Menlo, Consolas, 'Liberation Mono', monospace;

  --color-paper: #f5f4f0;
  --color-surface: #ffffff;
  --color-panel: #ecebe5;
  --color-ink: #1d1e20;
  --color-muted: #5d5f63;
  --color-rule: #dcdad2;
  --color-rule-strong: #c4c1b7;
  --color-accent: #0a6b66;
  --color-accent-ink: #ffffff;
  --color-accent-soft: #dcecea;
  --color-warn: #8a5800;
  --color-warn-soft: #f6ead2;
  --color-bad: #b02a1f;
  --color-bad-soft: #f7dfdb;
  --color-skeleton: #e4e2db;
  --color-focus: #0a6b66;

  --text-xs: 0.8125rem;
  --text-sm: 0.875rem;
  --text-md: 1rem;
  --text-lg: 1.15rem;
  --text-xl: 1.32rem;
  --text-2xl: 1.52rem;

  --space-1: 4px;
  --space-2: 8px;
  --space-3: 12px;
  --space-4: 16px;
  --space-5: 24px;
  --space-6: 32px;
  --space-7: 48px;

  --radius-sm: 4px;
  --radius-md: 6px;
  --container: 72rem;
  --dur-micro: 90ms;
  color-scheme: light;
}

@media (prefers-color-scheme: dark) {
  :root {
    --color-paper: #131416;
    --color-surface: #1a1b1e;
    --color-panel: #202125;
    --color-ink: #e9e7e2;
    --color-muted: #a19f98;
    --color-rule: #2c2d31;
    --color-rule-strong: #3d3e43;
    --color-accent: #5cbdb3;
    --color-accent-ink: #0c1716;
    --color-accent-soft: #1c3533;
    --color-warn: #e6ac45;
    --color-warn-soft: #3a2f19;
    --color-bad: #f2897e;
    --color-bad-soft: #3d2220;
    --color-skeleton: #26272b;
    --color-focus: #5cbdb3;
    color-scheme: dark;
  }
}

*, *::before, *::after { box-sizing: border-box; }
html, body { overflow-x: clip; }
html { -webkit-text-size-adjust: 100%; }
body {
  margin: 0;
  background: var(--color-paper);
  color: var(--color-ink);
  font-family: var(--font-ui);
  font-size: var(--text-md);
  line-height: 1.5;
}
h1, h2, h3 { font-weight: 600; line-height: 1.25; margin: 0; overflow-wrap: break-word; min-width: 0; }
h1 { font-size: var(--text-2xl); }
h2 { font-size: var(--text-lg); }
h3 { font-size: var(--text-md); }
p { margin: 0; }
a { color: var(--color-accent); text-underline-offset: 2px; }
code { font-family: var(--font-mono); font-size: 0.92em; }
.num { font-variant-numeric: tabular-nums; text-align: right; }
.muted { color: var(--color-muted); }
.warn { color: var(--color-warn); }
.bad { color: var(--color-bad); }

:where(a, button, input, select, textarea, summary):focus-visible {
  outline: 2px solid var(--color-focus);
  outline-offset: 2px;
}

/* Shell */
.bar {
  position: sticky;
  top: 0;
  z-index: 1;
  background: var(--color-surface);
  border-bottom: 1px solid var(--color-rule);
}
.bar-inner {
  max-width: var(--container);
  margin: 0 auto;
  padding: 0 var(--space-5);
  min-height: 56px;
  display: flex;
  align-items: center;
  gap: var(--space-5);
}
.wordmark { font-weight: 650; font-size: var(--text-lg); color: var(--color-ink); text-decoration: none; }
.nav { display: flex; gap: var(--space-1); overflow-x: auto; scrollbar-width: none; }
.nav a {
  color: var(--color-muted);
  text-decoration: none;
  padding: var(--space-2) var(--space-3);
  border-radius: var(--radius-md);
  white-space: nowrap;
  transition: background-color var(--dur-micro) ease, color var(--dur-micro) ease;
}
.nav a:hover { color: var(--color-ink); background: var(--color-panel); }
.nav a[aria-current='page'] { color: var(--color-ink); background: var(--color-accent-soft); }
.status { margin-left: auto; font-size: var(--text-sm); color: var(--color-muted); white-space: nowrap; }
.status.down { color: var(--color-bad); }

main { max-width: var(--container); margin: 0 auto; padding: var(--space-6) var(--space-5) var(--space-7); }
.page-head { display: grid; gap: var(--space-1); margin-bottom: var(--space-5); }
.page-head p { color: var(--color-muted); }
.crumbs { font-size: var(--text-sm); color: var(--color-muted); }
.crumbs a { color: var(--color-muted); }
section + section { margin-top: var(--space-7); }
.section-head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: var(--space-2) var(--space-4); margin-bottom: var(--space-3); }
.section-head p { font-size: var(--text-sm); color: var(--color-muted); }

/* Figures */
.figures {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  border-top: 1px solid var(--color-rule);
  border-bottom: 1px solid var(--color-rule);
  margin: 0 0 var(--space-7);
}
.figures div { padding: var(--space-4) var(--space-4) var(--space-4) 0; }
.figures div + div { padding-left: var(--space-4); border-left: 1px solid var(--color-rule); }
.figures dt { font-size: var(--text-sm); color: var(--color-muted); }
.figures dd { margin: var(--space-1) 0 0; font-size: var(--text-2xl); font-weight: 600; font-variant-numeric: tabular-nums; }
.figures small { display: block; font-size: var(--text-xs); color: var(--color-muted); font-weight: 400; }

/* Tables */
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: var(--text-sm); }
th, td { text-align: left; padding: var(--space-2) var(--space-3); border-bottom: 1px solid var(--color-rule); vertical-align: top; }
th:first-child, td:first-child { padding-left: 0; }
th:last-child, td:last-child { padding-right: 0; }
thead th { font-weight: 500; color: var(--color-muted); white-space: nowrap; border-bottom-color: var(--color-rule-strong); }
td.state { white-space: nowrap; }
tr.is-warn td.state { color: var(--color-warn); }
tr.is-bad td.state, tr.is-down td.state { color: var(--color-bad); }
tr.is-down td { color: var(--color-muted); }

/* The replica map: one row per partition, one column per broker. */
.map-wrap { overflow-x: auto; }
.map { border-collapse: separate; border-spacing: 3px; font-size: var(--text-xs); width: auto; margin-left: -3px; }
.map th, .map td { border: 0; padding: 0; }
.map th:first-child { padding-left: 0; }
.map thead th { padding: 0 var(--space-1) var(--space-1); text-align: center; font-weight: 500; }
.map thead th:first-child { text-align: left; }
.map thead th.down { color: var(--color-bad); }
.map tbody th { padding-right: var(--space-4); font-weight: 400; white-space: nowrap; text-align: left; vertical-align: middle; color: var(--color-ink); }
.map tbody th span { color: var(--color-muted); }
.map td { min-width: 4.75rem; height: 28px; text-align: center; vertical-align: middle; border-radius: var(--radius-sm); }
.map td.leader { background: var(--color-accent); color: var(--color-accent-ink); font-weight: 600; }
.map td.follower { background: var(--color-accent-soft); color: var(--color-ink); }
.map td.lagging { background: var(--color-warn-soft); color: var(--color-warn); }
.map td.offline { background: var(--color-bad-soft); color: var(--color-bad); }
.map td.none { color: var(--color-rule-strong); }
.map tr.gap > * { height: var(--space-2); }
.map-key { display: flex; flex-wrap: wrap; gap: var(--space-2) var(--space-5); margin-top: var(--space-3); font-size: var(--text-xs); color: var(--color-muted); }
.map-key b { font-weight: 600; color: var(--color-ink); }

/* Detail lists */
dl.details { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: var(--space-1) var(--space-5); margin: 0; font-size: var(--text-sm); }
dl.details dt { color: var(--color-muted); }
dl.details dd { margin: 0; overflow-wrap: anywhere; }

/* Groups */
.group { padding: var(--space-5) 0; border-top: 1px solid var(--color-rule); }
.group:last-of-type { border-bottom: 1px solid var(--color-rule); }
.group-head { display: flex; flex-wrap: wrap; align-items: baseline; gap: var(--space-2) var(--space-4); margin-bottom: var(--space-4); }
.group-head .meta { color: var(--color-muted); font-size: var(--text-sm); }
.group-body { display: grid; grid-template-columns: 13rem minmax(0, 1fr); gap: var(--space-6); }
.lag { font-size: var(--text-sm); color: var(--color-muted); }
.lag strong { display: block; color: var(--color-ink); font-size: var(--text-2xl); font-weight: 600; font-variant-numeric: tabular-nums; }
.lag strong.warn { color: var(--color-warn); }
.spark { display: block; margin-top: var(--space-2); color: var(--color-accent); }
.group-tables { display: grid; gap: var(--space-5); min-width: 0; }

/* Forms and controls */
form.row { display: flex; flex-wrap: wrap; gap: var(--space-3); align-items: end; }
label { display: grid; gap: var(--space-1); font-size: var(--text-sm); color: var(--color-muted); }
input, select, textarea {
  font: inherit;
  font-size: var(--text-sm);
  color: var(--color-ink);
  background: var(--color-surface);
  border: 1px solid var(--color-rule-strong);
  border-radius: var(--radius-md);
  min-height: 36px;
  padding: var(--space-1) var(--space-3);
}
input[type='number'] { width: 7rem; }
textarea { min-height: 72px; font-family: var(--font-mono); resize: vertical; width: 100%; }
input:focus-visible, select:focus-visible, textarea:focus-visible { outline-offset: -1px; }
button {
  font: inherit;
  font-size: var(--text-sm);
  font-weight: 500;
  min-height: 36px;
  padding: var(--space-1) var(--space-4);
  border-radius: var(--radius-md);
  cursor: pointer;
  border: 1px solid var(--color-rule-strong);
  background: var(--color-surface);
  color: var(--color-ink);
  transition: background-color var(--dur-micro) ease, border-color var(--dur-micro) ease;
}
button:hover { background: var(--color-panel); }
button.primary { background: var(--color-accent); border-color: var(--color-accent); color: var(--color-accent-ink); }
button.primary:hover { background: var(--color-accent); opacity: 0.9; }
button.danger { color: var(--color-bad); }
button.danger:hover { background: var(--color-bad-soft); border-color: var(--color-bad); }
button:disabled { opacity: 0.55; cursor: not-allowed; }
details.panel { border: 1px solid var(--color-rule); border-radius: var(--radius-md); background: var(--color-surface); margin-top: var(--space-4); }
details.panel > summary { cursor: pointer; padding: var(--space-3) var(--space-4); font-weight: 500; font-size: var(--text-sm); }
details.panel > form { padding: 0 var(--space-4) var(--space-4); display: grid; gap: var(--space-3); }
.form-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(10rem, 1fr)); gap: var(--space-3); }
.form-grid .wide { grid-column: 1 / -1; }
.form-grid input, .form-grid select { width: 100%; min-width: 0; }
.actions { display: flex; flex-wrap: wrap; align-items: center; gap: var(--space-3); }
.note { font-size: var(--text-sm); color: var(--color-muted); min-height: 1lh; }
.note.ok { color: var(--color-accent); }
.note.bad { color: var(--color-bad); }

/* Region states */
.empty, .failure { padding: var(--space-4) 0; color: var(--color-muted); font-size: var(--text-sm); }
.empty strong, .failure strong { display: block; color: var(--color-ink); font-size: var(--text-md); font-weight: 600; margin-bottom: var(--space-1); }
.failure strong { color: var(--color-bad); }
.skeleton { display: grid; gap: var(--space-3); padding: var(--space-2) 0; }
.skeleton span { display: block; height: 14px; border-radius: var(--radius-sm); background: var(--color-skeleton); animation: pulse 1.4s ease-in-out infinite; }
.skeleton span:nth-child(even) { width: 72%; }
@keyframes pulse { 50% { opacity: 0.45; } }
@media (prefers-reduced-motion: reduce) {
  .skeleton span { animation: none; }
  .nav a, button { transition: none; }
}

/* Topic config */
ul.config { list-style: none; margin: 0; padding: 0; display: flex; flex-wrap: wrap; gap: var(--space-2); font-size: var(--text-sm); }
ul.config li { background: var(--color-panel); border-radius: var(--radius-sm); padding: 2px var(--space-2); }
.spaced { margin-top: var(--space-4); }
.records { margin-top: var(--space-6); }

/* Message values */
td.value { max-width: 32rem; overflow-wrap: anywhere; }
td.value code { white-space: pre-wrap; }
.null { color: var(--color-muted); }

@media (max-width: 60rem) {
  .figures { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .figures div:nth-child(3) { padding-left: 0; border-left: 0; }
  .figures div:nth-child(n + 3) { border-top: 1px solid var(--color-rule); }
  .group-body { grid-template-columns: minmax(0, 1fr); gap: var(--space-4); }
}
@media (max-width: 40rem) {
  .bar-inner { padding: var(--space-2) var(--space-4) 0; gap: var(--space-2) var(--space-3); flex-wrap: wrap; }
  .nav { order: 3; width: calc(100% + var(--space-3) * 2); margin: 0 calc(-1 * var(--space-3)); padding-bottom: var(--space-1); }
  .nav a { font-size: var(--text-md); }
  main { padding: var(--space-5) var(--space-4) var(--space-6); }
  .figures dd { font-size: var(--text-xl); }
  form.row label { flex: 1 1 8rem; }
  form.row input[type='number'], form.row select { width: 100%; }
  table.stack thead { display: none; }
  table.stack, table.stack tbody, table.stack tr { display: block; }
  table.stack tr { padding: var(--space-3) 0; border-bottom: 1px solid var(--color-rule); }
  table.stack td { display: grid; grid-template-columns: 8.5rem minmax(0, 1fr); gap: var(--space-3); padding: 2px 0; border: 0; text-align: left; max-width: none; }
  table.stack td::before { content: attr(data-label); color: var(--color-muted); }
  table.stack.named td:first-child { grid-template-columns: minmax(0, 1fr); font-weight: 600; font-size: var(--text-md); }
  table.stack.named td:first-child::before { content: none; }
  table.stack td:empty { display: none; }
  dl.details { grid-template-columns: minmax(0, 1fr); gap: 0; }
  dl.details dd { margin-bottom: var(--space-2); }
}
`;
