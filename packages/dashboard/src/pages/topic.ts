import { empty, esc, failure, num, partitionHealth, plural, skeleton } from '../html.js';
import type { Partition, Topic } from '../types.js';

export interface TopicPageState {
  topic: Topic | undefined;
  partitions: Partition[] | undefined;
  /** Records per second per partition, from the change in high watermark between two reads. */
  rates: Map<number, number>;
  error?: string;
}

export function topicShell(name: string): string {
  const path = encodeURIComponent(name);
  return `
    <div class="page-head">
      <p class="crumbs"><a href="#/">Cluster</a> / ${esc(name)}</p>
      <h1>Topic ${esc(name)}</h1>
      <p data-region="meta"></p>
    </div>
    <section aria-labelledby="partitions-title">
      <div class="section-head">
        <h2 id="partitions-title">Partitions</h2>
        <p><a href="#/messages/${path}">Browse messages</a></p>
      </div>
      <div class="table-wrap" data-region="partitions"></div>
    </section>
    <section aria-labelledby="config-title">
      <div class="section-head"><h2 id="config-title">Configuration</h2></div>
      <div data-region="config"></div>
    </section>
    <section aria-labelledby="delete-title">
      <div class="section-head"><h2 id="delete-title">Delete this topic</h2></div>
      <p class="note">Deleting removes every partition and every record in it. Consumers reading it start getting errors.</p>
      <div class="actions spaced" id="delete-actions">
        <button type="button" class="danger" data-action="ask-delete">Delete ${esc(name)}</button>
      </div>
      <p class="note" data-note aria-live="polite"></p>
    </section>
  `;
}

/** The two-step delete: the first press asks, the second deletes. */
export const confirmDelete = (name: string): string => `
  <button type="button" class="danger" data-action="delete">Delete ${esc(name)} and its records</button>
  <button type="button" data-action="keep">Keep it</button>`;

export const askDelete = (name: string): string =>
  `<button type="button" class="danger" data-action="ask-delete">Delete ${esc(name)}</button>`;

function partitions(state: TopicPageState): string {
  if (state.error && !state.partitions) return failure('Could not load the partitions.', state.error);
  if (!state.partitions) return skeleton();
  if (state.partitions.length === 0) return empty('This topic has no partitions.');
  return `<table id="partitions" class="stack">
    <thead><tr><th>Partition</th><th class="num">Leader</th><th>Replicas</th><th>In-sync replicas</th><th class="num">Log start</th><th class="num">High watermark</th><th class="num">Records in/s</th><th>State</th></tr></thead>
    <tbody>${state.partitions
      .map((p) => {
        const health = partitionHealth(p);
        const rate = state.rates.get(p.partition);
        return `<tr class="${health === 'offline' ? 'is-bad' : health === 'warn' ? 'is-warn' : ''}" data-partition="${p.partition}">
        <td>${p.partition}</td>
        <td class="num">${p.leader >= 0 ? p.leader : 'None'}</td>
        <td>${p.replicas.join(', ')}</td>
        <td>${p.isr.join(', ') || 'None'}</td>
        <td class="num">${p.logStartOffset === null ? '–' : num(p.logStartOffset)}</td>
        <td class="num">${p.highWatermark === null ? '–' : num(p.highWatermark)}</td>
        <td class="num">${rate === undefined ? '–' : rate.toFixed(1)}</td>
        <td class="state">${health === 'offline' ? 'Offline' : health === 'warn' ? 'Under-replicated' : 'In sync'}</td>
      </tr>`;
      })
      .join('')}</tbody>
  </table>`;
}

export function topicRegions(name: string, state: TopicPageState): Record<string, string> {
  const t = state.topic;
  const config = Object.entries(t?.config ?? {}).sort(([a], [b]) => a.localeCompare(b));
  return {
    meta: t
      ? `${plural(t.partitions, 'partition')}, replication factor ${t.replicationFactor}`
      : `No topic called ${esc(name)} in the latest snapshot.`,
    partitions: partitions(state),
    config: config.length
      ? `<ul class="config">${config.map(([k, v]) => `<li><code>${esc(k)}=${esc(v)}</code></li>`).join('')}</ul>`
      : empty('Broker defaults.', 'This topic sets no config of its own.'),
  };
}
