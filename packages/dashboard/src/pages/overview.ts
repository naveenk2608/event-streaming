import { empty, esc, num, plural } from '../html.js';
import type { Broker, Snapshot, Topic } from '../types.js';

/** At most this many partition rows in the replica map; a big cluster gets a note and the topic pages. */
const MAP_ROWS = 60;

export const overviewShell = `
  <div class="page-head">
    <h1>Cluster overview</h1>
    <p data-region="summary"></p>
  </div>
  <dl class="figures" data-region="figures"></dl>
  <section aria-labelledby="brokers-title">
    <div class="section-head"><h2 id="brokers-title">Brokers</h2></div>
    <div class="table-wrap" data-region="brokers"></div>
  </section>
  <section aria-labelledby="map-title">
    <div class="section-head">
      <h2 id="map-title">Replica placement</h2>
      <p>Each row is a partition and each column a broker.</p>
    </div>
    <div data-region="map"></div>
  </section>
  <section aria-labelledby="topics-title">
    <div class="section-head"><h2 id="topics-title">Topics</h2></div>
    <div class="table-wrap" data-region="topics"></div>
    <details class="panel" id="create-panel">
      <summary>Create a topic</summary>
      <form id="create-topic" novalidate>
        <div class="form-grid">
          <label class="wide">Name
            <input name="name" type="text" required autocomplete="off" spellcheck="false" pattern="[a-zA-Z0-9._\\-]{1,200}" placeholder="orders">
          </label>
          <label>Partitions <input name="partitions" type="number" inputmode="numeric" min="1" value="3" required></label>
          <label>Replication factor <input name="replicationFactor" type="number" inputmode="numeric" min="1" value="1" required></label>
          <label>Cleanup policy
            <select name="cleanup">
              <option value="delete">Delete by age</option>
              <option value="compact">Compact by key</option>
            </select>
          </label>
          <label>Retention (hours) <input name="retentionHours" type="number" inputmode="numeric" min="1" placeholder="Broker default"></label>
        </div>
        <div class="actions">
          <button type="submit" class="primary">Create topic</button>
          <p class="note" data-note aria-live="polite"></p>
        </div>
      </form>
    </details>
  </section>
`;

function figures(s: Snapshot): string {
  const c = s.cluster;
  const live = c.brokers.filter((b) => b.live).length;
  return `
    <div><dt>Live brokers</dt><dd id="live-brokers" class="${live < c.brokers.length ? 'bad' : ''}">${live} / ${c.brokers.length}</dd></div>
    <div><dt>Controller</dt><dd><span id="controller">${c.controllerId >= 0 ? `Broker ${c.controllerId}` : 'None'}</span><small>epoch ${num(c.controllerEpoch)}</small></dd></div>
    <div><dt>Under-replicated</dt><dd id="under-replicated" class="${c.underReplicated > 0 ? 'warn' : ''}">${num(c.underReplicated)}</dd></div>
    <div><dt>Offline partitions</dt><dd id="offline" class="${c.offline > 0 ? 'bad' : ''}">${num(c.offline)}</dd></div>`;
}

function brokers(list: Broker[]): string {
  if (list.length === 0)
    return empty('No brokers have registered yet.', 'Start a broker and it shows up here.');
  return `<table>
    <thead><tr><th>Broker</th><th>Address</th><th>State</th></tr></thead>
    <tbody>${list
      .map(
        (b) => `<tr class="${b.live ? '' : 'is-down'}" data-broker="${b.brokerId}">
        <td>Broker ${b.brokerId}</td>
        <td><code>${esc(b.host)}:${b.port}</code></td>
        <td class="state">${b.live ? (b.controller ? 'Controller' : 'Live') : 'Down'}</td>
      </tr>`,
      )
      .join('')}</tbody>
  </table>`;
}

type Cell = 'leader' | 'follower' | 'lagging' | 'offline' | 'none';
const CELL_TEXT: Record<Cell, string> = {
  leader: 'Leader',
  follower: 'In sync',
  lagging: 'Behind',
  offline: 'Down',
  none: '',
};

function cell(p: Topic['placement'][number], broker: Broker): Cell {
  if (!p.replicas.includes(broker.brokerId)) return 'none';
  if (!broker.live || p.leader < 0) return 'offline';
  if (p.leader === broker.brokerId) return 'leader';
  return p.isr.includes(broker.brokerId) ? 'follower' : 'lagging';
}

/** The replica map: where every partition's copies live, and which one leads. */
function replicaMap(s: Snapshot): string {
  const cols = [...s.cluster.brokers].sort((a, b) => a.brokerId - b.brokerId);
  const rows = s.topics.flatMap((t) =>
    (t.placement ?? []).map((p, i) => ({ topic: t.name, p, first: i === 0 })),
  );
  if (rows.length === 0 || cols.length === 0) {
    return empty('Nothing to place yet.', 'Partitions show up here once a topic exists.');
  }
  const shown = rows.slice(0, MAP_ROWS);
  return `<div class="map-wrap"><table class="map">
    <thead><tr><th scope="col"><span class="muted">Partition</span></th>${cols
      .map((b) => `<th scope="col" class="${b.live ? '' : 'down'}">Broker ${b.brokerId}</th>`)
      .join('')}</tr></thead>
    <tbody>${shown
      .map(
        (
          { topic, p, first },
          i,
        ) => `${first && i > 0 ? `<tr class="gap" aria-hidden="true"><th></th><td colspan="${cols.length}"></td></tr>` : ''}<tr>
        <th scope="row">${esc(topic)}<span>-${p.partition}</span></th>
        ${cols
          .map((b) => {
            const kind = cell(p, b);
            return `<td class="${kind}">${CELL_TEXT[kind]}</td>`;
          })
          .join('')}
      </tr>`,
      )
      .join('')}</tbody>
  </table></div>
  <p class="map-key">
    <span><b>Leader</b> serves reads and writes</span>
    <span><b>In sync</b> a full copy</span>
    <span><b>Behind</b> catching up</span>
    <span><b>Down</b> on a stopped broker</span>
  </p>
  ${rows.length > MAP_ROWS ? `<p class="note">Showing the first ${MAP_ROWS} of ${num(rows.length)} partitions. Each topic's page lists all of its own.</p>` : ''}`;
}

function topics(list: Topic[]): string {
  if (list.length === 0) {
    return empty('No topics yet.', 'Create one below, or run <code>trib topics create</code>.');
  }
  return `<table class="stack named">
    <thead><tr><th>Topic</th><th class="num">Partitions</th><th class="num">Replication</th><th class="num">Under-replicated</th><th class="num">Offline</th></tr></thead>
    <tbody>${list
      .map(
        (t) => `<tr>
        <td><a href="#/topics/${encodeURIComponent(t.name)}">${esc(t.name)}</a></td>
        <td class="num">${num(t.partitions)}</td>
        <td class="num">${num(t.replicationFactor)}</td>
        <td class="num ${t.underReplicated > 0 ? 'warn' : ''}">${num(t.underReplicated)}</td>
        <td class="num ${t.offline > 0 ? 'bad' : ''}">${num(t.offline)}</td>
      </tr>`,
      )
      .join('')}</tbody>
  </table>`;
}

export function overviewRegions(s: Snapshot): Record<string, string> {
  const c = s.cluster;
  return {
    summary: `${plural(c.brokers.length, 'broker')}, ${plural(c.topics, 'topic')}, ${plural(c.partitions, 'partition')}`,
    figures: figures(s),
    brokers: brokers(c.brokers),
    map: replicaMap(s),
    topics: topics(s.topics),
  };
}
