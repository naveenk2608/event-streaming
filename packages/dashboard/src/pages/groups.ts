import { esc, sparkline } from '../html.js';
import type { Group, GroupLag } from '../types.js';

export interface GroupsPageState {
  groups: Group[];
  lag: Map<string, GroupLag[]>;
  /** Total lag per group over the last snapshots, oldest first. */
  history: Map<string, number[]>;
}

export function groupsPage(state: GroupsPageState): string {
  return `
    <h1>Consumer groups</h1>
    ${state.groups.length === 0 ? '<p class="muted">No consumer groups yet.</p>' : ''}
    ${state.groups
      .map((g) => {
        const lag = state.lag.get(g.groupId) ?? [];
        const total = lag.reduce((sum, l) => sum + l.lag, 0);
        return `
      <article class="group" data-group="${esc(g.groupId)}">
        <header>
          <h2>${esc(g.groupId)}</h2>
          <span class="badge">${esc(g.state)}</span>
          <span class="muted">generation ${g.generation}, ${g.members.length} member${g.members.length === 1 ? '' : 's'}</span>
        </header>
        <div class="lag-summary"><span>Total lag <strong class="total-lag">${total}</strong></span>${sparkline(state.history.get(g.groupId) ?? [])}</div>
        ${
          g.members.length
            ? `<table><thead><tr><th>Member</th><th>Client</th><th>Assignment</th></tr></thead><tbody>
          ${g.members
            .map(
              (m) =>
                `<tr><td><code>${esc(m.memberId)}</code></td><td>${esc(m.clientId)}</td><td>${
                  m.assignment.map((a) => `${esc(a.topic)} [${a.partitions.join(', ')}]`).join('; ') || 'none'
                }</td></tr>`,
            )
            .join('')}
        </tbody></table>`
            : ''
        }
        ${
          lag.length
            ? `<table><thead><tr><th>Topic</th><th>Partition</th><th>Committed</th><th>High watermark</th><th>Lag</th></tr></thead><tbody>
          ${lag
            .map(
              (l) =>
                `<tr><td>${esc(l.topic)}</td><td>${l.partition}</td><td>${l.committed}</td><td>${l.highWatermark}</td><td class="${l.lag > 0 ? 'warn' : ''}">${l.lag}</td></tr>`,
            )
            .join('')}
        </tbody></table>`
            : '<p class="muted">No committed offsets.</p>'
        }
      </article>`;
      })
      .join('')}`;
}
