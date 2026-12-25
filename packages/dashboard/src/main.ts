import { api, subscribe } from './api.js';
import { failure, skeleton } from './html.js';
import { groupsRegions, groupsShell, type GroupsPageState } from './pages/groups.js';
import { messagesRegions, messagesShell, type MessagesPageState } from './pages/messages.js';
import { overviewRegions, overviewShell } from './pages/overview.js';
import { askDelete, confirmDelete, topicRegions, topicShell, type TopicPageState } from './pages/topic.js';
import { STYLE } from './style.js';
import type { Snapshot } from './types.js';

/**
 * Pages are addressed by the URL hash, so the static build needs no server-side routing and every view,
 * including a message browser position, can be bookmarked or shared.
 */
type Route =
  | { page: 'overview' }
  | { page: 'topic'; topic: string }
  | { page: 'groups' }
  | { page: 'messages'; topic?: string; partition?: number; offset?: number; limit?: number };

function decode(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch {
    return part;
  }
}

function whole(value: string | null): number | undefined {
  if (value === null || !/^\d+$/.test(value)) return undefined;
  return Number(value);
}

function parseRoute(hash: string): Route {
  const [path = '', query = ''] = hash.replace(/^#\/?/, '').split('?');
  const parts = path.split('/').filter(Boolean).map(decode);
  const params = new URLSearchParams(query);
  if (parts[0] === 'topics' && parts[1]) return { page: 'topic', topic: parts[1] };
  if (parts[0] === 'groups') return { page: 'groups' };
  if (parts[0] === 'messages') {
    return {
      page: 'messages',
      topic: parts[1],
      partition: whole(params.get('partition')),
      offset: whole(params.get('offset')),
      limit: whole(params.get('limit')),
    };
  }
  return { page: 'overview' };
}

function messagesHash(topic: string, partition: number, offset: number, limit: number): string {
  return `#/messages/${encodeURIComponent(topic)}?partition=${partition}&offset=${offset}&limit=${limit}`;
}

const root = document.querySelector<HTMLDivElement>('#app');
if (!root) throw new Error('Missing #app');

const style = document.createElement('style');
style.textContent = STYLE;
document.head.append(style);

root.innerHTML = `
  <header class="bar">
    <div class="bar-inner">
      <a class="wordmark" href="#/" aria-label="Tributary, cluster overview">Tributary</a>
      <nav class="nav" aria-label="Sections">
        <a href="#/" data-nav="overview">Cluster</a>
        <a href="#/groups" data-nav="groups">Consumer groups</a>
        <a href="#/messages" data-nav="messages">Messages</a>
      </nav>
      <p id="status" class="status" role="status">Connecting</p>
    </div>
  </header>
  <main id="page"></main>
`;
const pageEl = root.querySelector<HTMLElement>('#page')!;
const statusEl = root.querySelector<HTMLElement>('#status')!;

const LAG_HISTORY = 30;
let snapshot: Snapshot | undefined;
let live = false;
let everLive = false;
let route = parseRoute(location.hash);
/** Which page shell is on screen; the shell is drawn once and only its data regions change after that. */
let shownKey = '';
let shownRegions: Record<string, string> = {};

const topicState: TopicPageState & { name?: string; lastHw?: Map<number, [number, number]> } = {
  topic: undefined,
  partitions: undefined,
  rates: new Map(),
};
const groupsState: GroupsPageState = { groups: [], lag: new Map(), history: new Map() };
const messagesState: MessagesPageState = {
  topics: [],
  topic: '',
  partition: 0,
  offset: 0,
  limit: 50,
  messages: undefined,
};

const TITLES: Record<Route['page'], string> = {
  overview: 'Cluster overview',
  topic: 'Topic',
  groups: 'Consumer groups',
  messages: 'Message browser',
};

function view(): { key: string; shell: string; regions: Record<string, string> } {
  switch (route.page) {
    case 'overview':
      return { key: 'overview', shell: overviewShell, regions: overviewRegions(snapshot!) };
    case 'topic':
      return {
        key: `topic:${route.topic}`,
        shell: topicShell(route.topic),
        regions: topicRegions(route.topic, topicState),
      };
    case 'groups':
      return { key: 'groups', shell: groupsShell, regions: groupsRegions(groupsState) };
    case 'messages':
      return { key: 'messages', shell: messagesShell, regions: messagesRegions(messagesState) };
  }
}

function render(): void {
  for (const link of root!.querySelectorAll<HTMLAnchorElement>('.nav a')) {
    const nav = link.dataset.nav;
    const current = nav === route.page || (nav === 'overview' && route.page === 'topic');
    if (current) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  }
  document.title = `${route.page === 'topic' ? `Topic ${route.topic}` : TITLES[route.page]} · Tributary`;

  if (!snapshot) {
    shownKey = '';
    pageEl.innerHTML =
      !live && everLive === false && performance.now() > 8_000
        ? failure(
            'Can not reach the admin API.',
            'The dashboard keeps trying. Check that the admin API is running and that /api reaches it.',
          )
        : skeleton(6);
    return;
  }
  const v = view();
  if (v.key !== shownKey) {
    pageEl.innerHTML = v.shell;
    shownKey = v.key;
    shownRegions = {};
    bind();
  }
  for (const [name, html] of Object.entries(v.regions)) {
    if (shownRegions[name] === html) continue;
    const el = pageEl.querySelector<HTMLElement>(`[data-region="${name}"]`);
    if (el) {
      el.innerHTML = html;
      labelCells(el);
    }
    shownRegions[name] = html;
  }
}

/** On a phone, `table.stack` rows restack as labelled blocks; each cell takes its column head as label. */
function labelCells(scope: HTMLElement): void {
  for (const table of scope.querySelectorAll<HTMLTableElement>('table.stack')) {
    const heads = [...table.tHead!.rows[0]!.cells].map((th) => th.textContent?.trim() ?? '');
    for (const row of table.tBodies[0]?.rows ?? []) {
      [...row.cells].forEach((cell, i) => {
        if (heads[i]) cell.dataset.label = heads[i];
      });
    }
  }
}

/** Partitions of the open topic, with records/s from how far each high watermark moved. */
async function loadTopic(name: string): Promise<void> {
  if (topicState.name !== name) {
    Object.assign(topicState, {
      name,
      partitions: undefined,
      error: undefined,
      rates: new Map(),
      lastHw: new Map(),
    });
  }
  topicState.topic = snapshot?.topics.find((t) => t.name === name);
  try {
    const partitions = await api.partitions(name);
    const now = performance.now();
    for (const p of partitions) {
      const last = topicState.lastHw?.get(p.partition);
      if (p.highWatermark === null) continue;
      if (last && now > last[0]) {
        topicState.rates.set(
          p.partition,
          Math.max(0, ((p.highWatermark - last[1]) * 1000) / (now - last[0])),
        );
      }
      topicState.lastHw?.set(p.partition, [now, p.highWatermark]);
    }
    topicState.partitions = partitions;
    topicState.error = undefined;
  } catch (err) {
    topicState.error = (err as Error).message;
  }
}

async function loadGroups(): Promise<void> {
  groupsState.groups = snapshot?.groups ?? [];
  await Promise.all(
    groupsState.groups.map(async (g) => {
      const lag = await api.groupLag(g.groupId).catch(() => undefined);
      if (!lag) return;
      groupsState.lag.set(g.groupId, lag);
      const history = groupsState.history.get(g.groupId) ?? [];
      history.push(lag.reduce((sum, l) => sum + l.lag, 0));
      groupsState.history.set(g.groupId, history.slice(-LAG_HISTORY));
    }),
  );
}

async function loadMessages(): Promise<void> {
  if (!messagesState.topic) return;
  messagesState.messages = null;
  messagesState.error = undefined;
  render();
  try {
    messagesState.messages = await api.messages(
      messagesState.topic,
      messagesState.partition,
      messagesState.offset,
      messagesState.limit,
    );
  } catch (err) {
    messagesState.messages = undefined;
    messagesState.error = (err as Error).message;
  }
}

function note(form: Element | null, text: string, tone: 'ok' | 'bad' | '' = ''): void {
  const el =
    form?.querySelector<HTMLElement>('[data-note]') ?? pageEl.querySelector<HTMLElement>('[data-note]');
  if (!el) return;
  el.textContent = text;
  el.className = `note ${tone}`;
}

function bind(): void {
  if (route.page === 'overview') bindCreateTopic();
  if (route.page === 'topic') bindDelete(route.topic);
  if (route.page === 'messages') {
    syncBrowseForm();
    bindBrowse();
    bindProduce();
  }
}

function bindCreateTopic(): void {
  const form = pageEl.querySelector<HTMLFormElement>('#create-topic');
  if (!form) return;
  const rf = form.querySelector<HTMLInputElement>('[name="replicationFactor"]');
  const liveBrokers = snapshot?.cluster.brokers.filter((b) => b.live).length ?? 1;
  if (rf) rf.value = String(Math.max(1, Math.min(3, liveBrokers)));
  form.addEventListener('submit', (event) => {
    event.preventDefault();
    const data = new FormData(form);
    const name = String(data.get('name') ?? '').trim();
    const nameField = form.querySelector<HTMLInputElement>('[name="name"]');
    if (!/^[a-zA-Z0-9._-]{1,200}$/.test(name)) {
      note(form, 'Use letters, digits, dots, dashes and underscores, up to 200 characters.', 'bad');
      nameField?.focus();
      return;
    }
    const config: Record<string, string> = { 'cleanup.policy': String(data.get('cleanup') ?? 'delete') };
    const hours = Number(data.get('retentionHours') || 0);
    if (hours > 0) config['retention.ms'] = String(Math.round(hours * 3_600_000));
    const button = form.querySelector<HTMLButtonElement>('button[type="submit"]')!;
    button.disabled = true;
    note(form, `Creating ${name}…`);
    api
      .createTopic({
        name,
        partitions: Number(data.get('partitions') || 1),
        replicationFactor: Number(data.get('replicationFactor') || 1),
        config,
      })
      .then(() => {
        location.hash = `#/topics/${encodeURIComponent(name)}`;
      })
      .catch((err: Error) => {
        note(form, err.message, 'bad');
        nameField?.focus();
      })
      .finally(() => {
        button.disabled = false;
      });
  });
}

function bindDelete(name: string): void {
  const actions = pageEl.querySelector<HTMLElement>('#delete-actions');
  actions?.addEventListener('click', (event) => {
    const button = (event.target as HTMLElement).closest<HTMLButtonElement>('button[data-action]');
    if (!button) return;
    const action = button.dataset.action;
    if (action === 'ask-delete') {
      actions.innerHTML = confirmDelete(name);
      actions.querySelector<HTMLButtonElement>('[data-action="keep"]')?.focus();
    } else if (action === 'keep') {
      actions.innerHTML = askDelete(name);
      note(null, '');
    } else if (action === 'delete') {
      for (const b of actions.querySelectorAll('button')) b.disabled = true;
      note(null, `Deleting ${name}…`);
      api
        .deleteTopic(name)
        .then(() => {
          location.hash = '#/';
        })
        .catch((err: Error) => {
          actions.innerHTML = askDelete(name);
          note(null, err.message, 'bad');
        });
    }
  });
}

function syncBrowseForm(): void {
  const form = pageEl.querySelector<HTMLFormElement>('#browse');
  if (!form) return;
  const set = (field: string, value: number) => {
    const input = form.querySelector<HTMLInputElement>(`[name="${field}"]`);
    if (input) input.value = String(value);
  };
  set('partition', messagesState.partition);
  set('offset', messagesState.offset);
  set('limit', messagesState.limit);
  const selected = messagesState.topics.find((t) => t.name === messagesState.topic);
  const max = String(Math.max(0, (selected?.partitions ?? 1) - 1));
  for (const input of pageEl.querySelectorAll<HTMLInputElement>('input[name="partition"]')) input.max = max;
}

function bindBrowse(): void {
  const form = pageEl.querySelector<HTMLFormElement>('#browse');
  form?.querySelector('select')?.addEventListener('change', (event) => {
    messagesState.topic = (event.target as HTMLSelectElement).value;
    syncBrowseForm();
  });
  form?.addEventListener('submit', (event) => {
    event.preventDefault();
    const data = new FormData(form);
    const topic = String(data.get('topic') ?? messagesState.topic);
    const partition = Math.max(0, Math.trunc(Number(data.get('partition') || 0)));
    const offset = Math.max(0, Math.trunc(Number(data.get('offset') || 0)));
    const limit = Math.min(500, Math.max(1, Math.trunc(Number(data.get('limit') || 50))));
    const next = messagesHash(topic, partition, offset, limit);
    // Loading the same position again is a refresh; the hash does not change, so load directly.
    if (location.hash === next) void loadMessages().then(render);
    else location.hash = next;
  });
}

function bindProduce(): void {
  const form = pageEl.querySelector<HTMLFormElement>('#produce');
  form?.addEventListener('submit', (event) => {
    event.preventDefault();
    const topic = messagesState.topic;
    if (!topic) {
      note(form, 'Pick a topic first.', 'bad');
      return;
    }
    const data = new FormData(form);
    const key = String(data.get('key') ?? '');
    const rawPartition = String(data.get('partition') ?? '').trim();
    const button = form.querySelector<HTMLButtonElement>('button[type="submit"]')!;
    button.disabled = true;
    note(form, `Sending to ${topic}…`);
    api
      .produce(topic, {
        key: key === '' ? null : key,
        value: String(data.get('value') ?? ''),
        partition: rawPartition === '' ? undefined : Number(rawPartition),
      })
      .then((meta) => {
        note(form, `Written to ${meta.topic}-${meta.partition} at offset ${meta.offset}.`, 'ok');
        location.hash = messagesHash(meta.topic, meta.partition, meta.offset, messagesState.limit);
      })
      .catch((err: Error) => note(form, err.message, 'bad'))
      .finally(() => {
        button.disabled = false;
      });
  });
}

/** Applies the route's own state (the message browser keeps its position in the URL). */
function applyRoute(): void {
  if (route.page !== 'messages') return;
  if (route.topic) messagesState.topic = route.topic;
  messagesState.partition = route.partition ?? 0;
  messagesState.offset = route.offset ?? 0;
  if (route.limit) messagesState.limit = Math.min(500, Math.max(1, route.limit));
  if (route.partition === undefined || route.offset === undefined) {
    messagesState.messages = undefined;
    messagesState.error = undefined;
  }
  syncBrowseForm();
}

/** Refreshes whatever the open page shows beyond the snapshot itself, then draws it. */
async function refreshPage(): Promise<void> {
  if (!snapshot) return render();
  if (route.page === 'topic') await loadTopic(route.topic);
  if (route.page === 'groups') await loadGroups();
  if (route.page === 'messages') {
    messagesState.topics = snapshot.topics;
    if (!messagesState.topic) messagesState.topic = snapshot.topics[0]?.name ?? '';
  }
  render();
}

window.addEventListener('hashchange', () => {
  route = parseRoute(location.hash);
  applyRoute();
  void refreshPage().then(() => {
    if (route.page === 'messages' && route.partition !== undefined && route.offset !== undefined) {
      return loadMessages().then(render);
    }
    return undefined;
  });
});

applyRoute();
let firstSnapshot = true;
subscribe(
  (next) => {
    snapshot = next;
    void refreshPage().then(() => {
      if (
        firstSnapshot &&
        route.page === 'messages' &&
        route.partition !== undefined &&
        route.offset !== undefined
      ) {
        void loadMessages().then(render);
      }
      firstSnapshot = false;
    });
  },
  (isLive) => {
    live = isLive;
    everLive ||= isLive;
    statusEl.textContent = isLive ? 'Live' : everLive ? 'Disconnected' : 'Connecting';
    statusEl.className = isLive || !everLive ? 'status' : 'status down';
    if (!snapshot) render();
  },
);
render();
