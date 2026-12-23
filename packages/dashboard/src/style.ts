export const STYLE = `
  :root { color: #e6edf3; background: #09111f; font-family: Inter, system-ui, sans-serif; }
  body { margin: 0; }
  a { color: #79c0ff; }
  header.top { display: flex; gap: 24px; justify-content: space-between; align-items: center; padding: 16px 32px; border-bottom: 1px solid #263244; }
  nav { display: flex; gap: 16px; }
  nav a { text-decoration: none; color: #8b949e; padding: 6px 10px; border-radius: 6px; }
  nav a.active { color: #e6edf3; background: #111b2b; }
  main { max-width: 1100px; margin: auto; padding: 24px 32px; }
  h1, h2 { margin: 8px 0 16px; }
  .eyebrow { color: #56d364; text-transform: uppercase; letter-spacing: .16em; font-size: 12px; margin: 0; }
  .status { border: 1px solid #30363d; border-radius: 999px; padding: 6px 12px; color: #56d364; }
  .status.error { color: #ff7b72; }
  .muted { color: #8b949e; }
  .warn { color: #e3b341; }
  .bad { color: #ff7b72; }
  .metrics { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 16px 0 24px; }
  .metrics article, .broker, .group { background: #111b2b; border: 1px solid #263244; border-radius: 10px; }
  .metrics article { padding: 16px; }
  .metrics span { display: block; color: #8b949e; }
  .metrics strong { display: block; font-size: 28px; margin-top: 8px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px; margin-bottom: 24px; }
  .broker { padding: 16px; }
  .broker.controller { border-color: #56d364; }
  .broker.down { border-color: #ff7b72; opacity: .8; }
  .broker.down .state { color: #ff7b72; }
  table { width: 100%; border-collapse: collapse; margin: 8px 0 16px; font-size: 14px; }
  th, td { text-align: left; padding: 8px; border-bottom: 1px solid #263244; vertical-align: top; }
  th { color: #8b949e; font-weight: 500; }
  tr.warn td:last-child { color: #e3b341; }
  tr.offline td:last-child { color: #ff7b72; }
  code { font-family: ui-monospace, monospace; font-size: 13px; word-break: break-all; }
  .group { padding: 16px; margin-bottom: 16px; }
  .group header { display: flex; gap: 12px; align-items: baseline; flex-wrap: wrap; }
  .group h2 { margin: 0; }
  .badge { border: 1px solid #30363d; border-radius: 999px; padding: 2px 8px; font-size: 12px; }
  .lag-summary { display: flex; gap: 16px; align-items: center; margin: 12px 0; color: #79c0ff; }
  .lag-summary span { color: #e6edf3; }
  .browse { display: flex; gap: 12px; flex-wrap: wrap; align-items: end; margin-bottom: 16px; }
  .browse label { display: grid; gap: 4px; color: #8b949e; font-size: 13px; }
  input, select, button { background: #111b2b; color: #e6edf3; border: 1px solid #30363d; border-radius: 6px; padding: 6px 8px; }
  button { cursor: pointer; }
  @media (max-width: 700px) { .metrics { grid-template-columns: repeat(2, 1fr); } main, header.top { padding: 16px; } }
`;
