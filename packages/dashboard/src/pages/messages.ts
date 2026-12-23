import { esc } from '../html.js';
import type { DecodedBytes, Message, Topic } from '../types.js';

export interface MessagesPageState {
  topics: Topic[];
  topic: string;
  partition: number;
  offset: number;
  limit: number;
  messages: Message[] | undefined;
  error?: string;
}

function bytes(value: DecodedBytes | null): string {
  if (value === null) return '<span class="muted">null</span>';
  if (value.encoding === 'json') return `<code>${esc(JSON.stringify(value.data))}</code>`;
  if (value.encoding === 'utf8') return esc(value.data);
  return `<code title="base64">${esc(value.data)}</code>`;
}

export function messagesPage(state: MessagesPageState): string {
  const selected = state.topics.find((t) => t.name === state.topic);
  return `
    <h1>Message browser</h1>
    <form id="browse" class="browse">
      <label>Topic <select name="topic">
        ${state.topics.map((t) => `<option value="${esc(t.name)}" ${t.name === state.topic ? 'selected' : ''}>${esc(t.name)}</option>`).join('')}
      </select></label>
      <label>Partition <input name="partition" type="number" min="0" max="${Math.max(0, (selected?.partitions ?? 1) - 1)}" value="${state.partition}"></label>
      <label>From offset <input name="offset" type="number" min="0" value="${state.offset}"></label>
      <label>Limit <input name="limit" type="number" min="1" max="500" value="${state.limit}"></label>
      <button type="submit">Load</button>
    </form>
    ${state.error ? `<p class="bad">${esc(state.error)}</p>` : ''}
    ${
      state.messages === undefined
        ? ''
        : state.messages.length === 0
          ? '<p class="muted">No records from that offset.</p>'
          : `<table id="messages"><thead><tr><th>Offset</th><th>Time</th><th>Key</th><th>Value</th><th>Headers</th></tr></thead><tbody>
        ${state.messages
          .map(
            (m) => `<tr>
          <td>${m.offset}</td>
          <td>${esc(new Date(m.timestamp).toISOString())}</td>
          <td>${bytes(m.key)}</td>
          <td>${bytes(m.value)}</td>
          <td>${m.headers.map((h) => `${esc(h.key)}=${bytes(h.value)}`).join(', ')}</td>
        </tr>`,
          )
          .join('')}
      </tbody></table>`
    }`;
}
