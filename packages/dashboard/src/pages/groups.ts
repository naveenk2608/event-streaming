import { empty, esc, num, plural, sparkline } from '../html.js';
import type { Group, GroupLag } from '../types.js';

export interface GroupsPageState {
  groups: Group[];
  lag: Map<string, GroupLag[]>;
  /** Total lag per group over the last snapshots, oldest first. */
  history: Map<string, number[]>;
}

export const groupsShell = `
  <div class="page-head">
    <h1>Consumer groups</h1>
    <p data-region="summary"></p>
  </div>
  <div data-region="groups"></div>
`;

function group(g: Group, state: GroupsPageState): string {
  const lag = state.lag.get(g.groupId);
  const total = (lag ?? []).reduce((sum, l) => sum + l.lag, 0);
  const members = g.members.length
    ? `<div class="table-wrap"><table class="stack named">
        <thead><tr><th>Member</th><th>Client</th><th>Assignment</th></tr></thead>
        <tbody>${g.members
          .map(
            (m) =>
              `<tr><td><code>${esc(m.memberId)}</code></td><td>${esc(m.clientId)}</td><td>${
                m.assignment.map((a) => `${esc(a.topic)} [${a.partitions.join(', ')}]`).join('; ') || 'None'
              }</td></tr>`,
          )
          .join('')}</tbody>
      </table></div>`
    : empty('No members right now.', 'The group keeps its committed offsets until a member rejoins.');
  const offsets =
    lag === undefined
      ? ''
      : lag.length
        ? `<div class="table-wrap"><table class="stack">
        <thead><tr><th>Topic</th><th class="num">Partition</th><th class="num">Committed</th><th class="num">High watermark</th><th class="num">Lag</th></tr></thead>
        <tbody>${lag
          .map(
            (l) =>
              `<tr><td>${esc(l.topic)}</td><td class="num">${l.partition}</td><td class="num">${num(l.committed)}</td><td class="num">${num(l.highWatermark)}</td><td class="num ${l.lag > 0 ? 'warn' : ''}">${num(l.lag)}</td></tr>`,
          )
          .join('')}</tbody>
      </table></div>`
        : empty('No committed offsets yet.');
  return `
    <article class="group" data-group="${esc(g.groupId)}">
      <div class="group-head">
        <h2>${esc(g.groupId)}</h2>
        <span class="meta">${esc(g.state)}, generation ${g.generation}, ${plural(g.members.length, 'member')}</span>
      </div>
      <div class="group-body">
        <div class="lag">Total lag
          <strong class="total-lag ${total > 0 ? 'warn' : ''}">${lag === undefined ? '–' : num(total)}</strong>
          ${sparkline(state.history.get(g.groupId) ?? [], `Total lag of ${g.groupId} over the last minute`)}
        </div>
        <div class="group-tables">${members}${offsets}</div>
      </div>
    </article>`;
}

export function groupsRegions(state: GroupsPageState): Record<string, string> {
  return {
    summary: state.groups.length ? plural(state.groups.length, 'group') : '',
    groups: state.groups.length
      ? state.groups.map((g) => group(g, state)).join('')
      : empty('No consumer groups yet.', 'A consumer that joins a group shows up here with its lag.'),
  };
}
