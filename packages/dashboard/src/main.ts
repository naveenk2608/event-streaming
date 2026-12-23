import { api, subscribe } from './api.js';
import { esc } from './html.js';
import { groupsPage, type GroupsPageState } from './pages/groups.js';
import { messagesPage, type MessagesPageState } from './pages/messages.js';
import { overviewPage } from './pages/overview.js';
import { topicPage, type TopicPageState } from './pages/topic.js';
import { STYLE } from './style.js';
import type { Snapshot } from './types.js';

/** Pages, addressed by the URL hash so the static build needs no server-side routing. */
type Route =
  | { page: 'overview' }
  | { page: 'topic'; topic: string }
  | { page: 'groups' }
  | { page: 'messages'; topic?: string };

function parseRoute(hash: string): Route {
  const parts = hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decodeURIComponent);
  if (parts[0] === 'topics' && parts[1]) return { page: 'topic', topic: parts[1] };
  if (parts[0] === 'groups') return { page: 'groups' };
  if (parts[0] === 'messages') return { page: 'messages', topic: parts[1] };
  return { page: 'overview' };
}

const root = document.querySelector<HTMLDivElement>('#app');
if (!root) throw new Error('Missing #app');

const style = document.createElement('style');
style.textContent = STYLE;
document.head.append(style);

root.innerHTML = `
  <header class="top">
    <div><p class="eyebrow">Tributary</p></div>
    <nav>
      <a href="#/" data-nav="overview">Cluster</a>
      <a href="#/groups" data-nav="groups">Consumer groups</a>
      <a href="#/messages" data-nav="messages">Messages</a>
    </nav>
    <div id="status" class="status error">Connecting</div>
  </header>
  <main id="page"></main>
`;
const pageEl = root.querySelector<HTMLElement>('#page')!;
const statusEl = root.querySelector<HTMLElement>('#status')!;

const LAG_HISTORY = 30;
let snapshot: Snapshot | undefined;
let route = parseRoute(location.hash);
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

function render(): void {
  for (const link of root!.querySelectorAll<HTMLAnchorElement>('nav a')) {
    const nav = link.dataset.nav;
    link.classList.toggle('active', nav === route.page || (nav === 'overview' && route.page === 'topic'));
  }
  if (!snapshot) {
    pageEl.innerHTML = '<p class="muted">Waiting for the admin API…</p>';
    return;
  }
  switch (route.page) {
    case 'overview':
      pageEl.innerHTML = overviewPage(snapshot);
      break;
    case 'topic':
      pageEl.innerHTML = topicPage(route.topic, topicState);
      break;
    case 'groups':
      pageEl.innerHTML = groupsPage(groupsState);
      break;
    case 'messages':
      pageEl.innerHTML = messagesPage(messagesState);
      bindMessagesForm();
      break;
  }
}

/** Partitions of the open topic, with records/s from how far each high watermark moved. */
async function loadTopic(name: string): Promise<void> {
  if (topicState.name !== name) {
    Object.assign(topicState, { name, partitions: undefined, rates: new Map(), lastHw: new Map() });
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
    topicState.error = `Could not load ${name}: ${(err as Error).message}`;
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
  try {
    messagesState.messages = await api.messages(
      messagesState.topic,
      messagesState.partition,
      messagesState.offset,
      messagesState.limit,
    );
    messagesState.error = undefined;
  } catch (err) {
    messagesState.messages = undefined;
    messagesState.error = `Could not read ${messagesState.topic}-${messagesState.partition}: ${esc((err as Error).message)}`;
  }
}

function bindMessagesForm(): void {
  const form = pageEl.querySelector<HTMLFormElement>('#browse');
  form?.addEventListener('submit', (event) => {
    event.preventDefault();
    const data = new FormData(form);
    messagesState.topic = String(data.get('topic') ?? '');
    messagesState.partition = Number(data.get('partition') ?? 0);
    messagesState.offset = Number(data.get('offset') ?? 0);
    messagesState.limit = Number(data.get('limit') ?? 50);
    void loadMessages().then(render);
  });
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
  if (route.page === 'messages' && route.topic) {
    messagesState.topic = route.topic;
    messagesState.messages = undefined;
  }
  void refreshPage();
});

if (route.page === 'messages' && route.topic) messagesState.topic = route.topic;

subscribe(
  (next) => {
    snapshot = next;
    // The message browser keeps its results until the next Load, so a snapshot only redraws other pages.
    if (route.page !== 'messages' || messagesState.topics.length === 0) void refreshPage();
  },
  (live) => {
    statusEl.textContent = live ? 'Live' : 'Disconnected';
    statusEl.className = live ? 'status' : 'status error';
  },
);
render();
