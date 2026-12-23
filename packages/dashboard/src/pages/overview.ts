import { esc } from '../html.js';
import type { Snapshot } from '../types.js';

export function overviewPage(s: Snapshot): string {
  const c = s.cluster;
  const live = c.brokers.filter((b) => b.live).length;
  return `
    <h1>Cluster overview</h1>
    <section class="metrics">
      <article><span>Live brokers</span><strong id="live-brokers" class="${live < c.brokers.length ? 'bad' : ''}">${live} / ${c.brokers.length}</strong></article>
      <article><span>Controller</span><strong id="controller">${c.controllerId >= 0 ? `Broker ${c.controllerId}` : 'none'}</strong><small>epoch ${c.controllerEpoch}</small></article>
      <article><span>Under-replicated</span><strong id="under-replicated" class="${c.underReplicated > 0 ? 'warn' : ''}">${c.underReplicated}</strong></article>
      <article><span>Offline partitions</span><strong id="offline" class="${c.offline > 0 ? 'bad' : ''}">${c.offline}</strong></article>
    </section>
    <h2>Brokers</h2>
    <div class="cards">
      ${c.brokers
        .map(
          (b) => `
        <article class="broker ${b.controller ? 'controller' : ''} ${b.live ? '' : 'down'}" data-broker="${b.brokerId}">
          <strong>Broker ${b.brokerId}</strong>
          <div class="state">${b.live ? (b.controller ? 'Controller' : 'Live') : 'Down'}</div>
          <div class="muted">${esc(b.host)}:${b.port}</div>
        </article>`,
        )
        .join('')}
    </div>
    <h2>Topics</h2>
    ${
      s.topics.length === 0
        ? '<p class="muted">No topics yet.</p>'
        : `<table>
      <thead><tr><th>Topic</th><th>Partitions</th><th>Replication</th><th>Under-replicated</th><th>Offline</th></tr></thead>
      <tbody>
        ${s.topics
          .map(
            (t) => `<tr>
          <td><a href="#/topics/${encodeURIComponent(t.name)}">${esc(t.name)}</a></td>
          <td>${t.partitions}</td><td>${t.replicationFactor}</td>
          <td class="${t.underReplicated > 0 ? 'warn' : ''}">${t.underReplicated}</td>
          <td class="${t.offline > 0 ? 'bad' : ''}">${t.offline}</td>
        </tr>`,
          )
          .join('')}
      </tbody>
    </table>`
    }`;
}
