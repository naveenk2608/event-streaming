import { empty, esc, failure, formatTime, num, skeleton } from '../html.js';
import type { DecodedBytes, Message, Topic } from '../types.js';

export interface MessagesPageState {
  topics: Topic[];
  topic: string;
  partition: number;
  offset: number;
  limit: number;
  /** undefined until the first Load; null while a load is in flight. */
  messages: Message[] | undefined | null;
  error?: string;
}

export const messagesShell = `
  <div class="page-head">
    <h1>Message browser</h1>
    <p>Read a partition from any offset, or send a record to try a topic out.</p>
  </div>
  <form id="browse" class="row">
    <label>Topic <select name="topic" data-region="topic-options"></select></label>
    <label>Partition <input name="partition" type="number" inputmode="numeric" min="0" value="0"></label>
    <label>From offset <input name="offset" type="number" inputmode="numeric" min="0" value="0"></label>
    <label>Limit <input name="limit" type="number" inputmode="numeric" min="1" max="500" value="50"></label>
    <button type="submit" class="primary">Load</button>
  </form>
  <details class="panel" id="produce-panel">
    <summary>Send a test record</summary>
    <form id="produce" novalidate>
      <div class="form-grid">
        <label>Key <input name="key" type="text" autocomplete="off" spellcheck="false" placeholder="No key"></label>
        <label>Partition <input name="partition" type="number" inputmode="numeric" min="0" placeholder="Chosen by key"></label>
        <label class="wide">Value <textarea name="value" spellcheck="false" placeholder='{"orderId": 42}'></textarea></label>
      </div>
      <div class="actions">
        <button type="submit">Send record</button>
        <p class="note" data-note aria-live="polite"></p>
      </div>
    </form>
  </details>
  <section aria-label="Records" class="records">
    <div class="table-wrap" data-region="results"></div>
  </section>
`;

function bytes(value: DecodedBytes | null): string {
  if (value === null) return '<span class="null">null</span>';
  if (value.encoding === 'json') return `<code>${esc(JSON.stringify(value.data))}</code>`;
  if (value.encoding === 'utf8') return esc(value.data);
  return `<code title="Binary, shown as base64">${esc(value.data)}</code>`;
}

function results(state: MessagesPageState): string {
  if (state.error) return failure(`Could not read ${state.topic}-${state.partition}.`, state.error);
  if (state.messages === null) return skeleton(3);
  if (state.messages === undefined) {
    return state.topics.length
      ? empty('Pick a partition and an offset, then Load.')
      : empty('No topics to read yet.', 'Create a topic on the cluster page first.');
  }
  if (state.messages.length === 0) {
    return empty(`No records in ${state.topic}-${state.partition} from offset ${num(state.offset)}.`);
  }
  return `<table id="messages" class="stack">
    <thead><tr><th class="num">Offset</th><th>Time</th><th>Key</th><th>Value</th><th>Headers</th></tr></thead>
    <tbody>${state.messages
      .map(
        (m) => `<tr>
        <td class="num">${num(m.offset)}</td>
        <td>${esc(formatTime(m.timestamp))}</td>
        <td class="value">${bytes(m.key)}</td>
        <td class="value">${bytes(m.value)}</td>
        <td class="value">${m.headers.map((h) => `${esc(h.key)}=${bytes(h.value)}`).join(', ')}</td>
      </tr>`,
      )
      .join('')}</tbody>
  </table>`;
}

export function messagesRegions(state: MessagesPageState): Record<string, string> {
  return {
    'topic-options': state.topics
      .map(
        (t) =>
          `<option value="${esc(t.name)}" ${t.name === state.topic ? 'selected' : ''}>${esc(t.name)}</option>`,
      )
      .join(''),
    results: results(state),
  };
}
