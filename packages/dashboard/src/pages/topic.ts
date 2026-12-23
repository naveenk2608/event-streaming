import { esc, partitionHealth } from '../html.js';
import type { Partition, Topic } from '../types.js';

export interface TopicPageState {
  topic: Topic | undefined;
  partitions: Partition[] | undefined;
  /** Records per second per partition, from the change in high watermark between two reads. */
  rates: Map<number, number>;
  error?: string;
}

export function topicPage(name: string, state: TopicPageState): string {
  const config = Object.entries(state.topic?.config ?? {});
  return `
    <p><a href="#/">← Cluster</a></p>
    <h1>Topic ${esc(name)}</h1>
    ${state.error ? `<p class="bad">${esc(state.error)}</p>` : ''}
    ${
      state.topic
        ? `<p class="muted">${state.topic.partitions} partitions, replication factor ${state.topic.replicationFactor}${
            config.length
              ? `, config ${config.map(([k, v]) => `<code>${esc(k)}=${esc(v)}</code>`).join(' ')}`
              : ''
          }</p>`
        : ''
    }
    ${
      !state.partitions
        ? '<p class="muted">Loading…</p>'
        : `<table id="partitions">
      <thead><tr><th>Partition</th><th>Leader</th><th>Replicas</th><th>ISR</th><th>Log start</th><th>High watermark</th><th>Records in/s</th><th></th></tr></thead>
      <tbody>
        ${state.partitions
          .map((p) => {
            const health = partitionHealth(p);
            return `<tr class="${health}" data-partition="${p.partition}">
          <td>${p.partition}</td>
          <td>${p.leader >= 0 ? p.leader : 'none'}</td>
          <td>${p.replicas.join(', ')}</td>
          <td>${p.isr.join(', ') || 'none'}</td>
          <td>${p.logStartOffset ?? '–'}</td>
          <td>${p.highWatermark ?? '–'}</td>
          <td>${state.rates.has(p.partition) ? state.rates.get(p.partition)!.toFixed(1) : '–'}</td>
          <td>${health === 'offline' ? 'Offline' : health === 'warn' ? 'Under-replicated' : 'In sync'}</td>
        </tr>`;
          })
          .join('')}
      </tbody>
    </table>
    <p><a href="#/messages/${encodeURIComponent(name)}">Browse messages</a></p>`
    }`;
}
