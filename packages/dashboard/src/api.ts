import type { Group, GroupLag, Message, Partition, RecordMetadata, Snapshot, Topic } from './types.js';

/** The dashboard reaches the admin API under /api (Vite and nginx proxy it and drop the prefix). */
const BASE = '/api';

/** The admin API answers errors as { error: string | string[] }; this turns that into one readable line. */
async function errorText(res: Response): Promise<string> {
  try {
    const body = (await res.json()) as { error?: unknown };
    if (Array.isArray(body.error)) return body.error.join('; ');
    if (typeof body.error === 'string') return body.error;
  } catch {
    // not JSON; fall back to the status line
  }
  return `${res.status} ${res.statusText}`.trim();
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    method,
    headers: body === undefined ? undefined : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await errorText(res));
  return (res.status === 204 ? undefined : await res.json()) as T;
}

const topicPath = (topic: string) => `/topics/${encodeURIComponent(topic)}`;

export interface NewTopic {
  name: string;
  partitions: number;
  replicationFactor: number;
  config: Record<string, string>;
}

export interface NewRecord {
  key: string | null;
  value: string;
  partition?: number;
}

export const api = {
  topics: () => request<Topic[]>('GET', '/topics'),
  createTopic: (topic: NewTopic) => request<{ name: string }>('POST', '/topics', topic),
  deleteTopic: (topic: string) => request<void>('DELETE', topicPath(topic)),
  partitions: (topic: string) => request<Partition[]>('GET', `${topicPath(topic)}/partitions`),
  messages: (topic: string, partition: number, offset: number, limit: number) =>
    request<Message[]>(
      'GET',
      `${topicPath(topic)}/messages?partition=${partition}&offset=${offset}&limit=${limit}`,
    ),
  produce: (topic: string, record: NewRecord) =>
    request<RecordMetadata>('POST', `${topicPath(topic)}/messages`, record),
  groups: () => request<Group[]>('GET', '/groups'),
  groupLag: (groupId: string) => request<GroupLag[]>('GET', `/groups/${encodeURIComponent(groupId)}/lag`),
};

/**
 * Live cluster snapshots from GET /events. EventSource reconnects by itself after an error, and the admin
 * API sends a snapshot at least every two seconds, so the dashboard counts as live while snapshots keep
 * arriving and as disconnected once none has come for `staleAfterMs`, not on every reconnect.
 */
export function subscribe(
  onSnapshot: (s: Snapshot) => void,
  onStatus: (live: boolean) => void,
  staleAfterMs = 6_000,
): () => void {
  const source = new EventSource(`${BASE}/events`);
  let lastSnapshot = 0;
  const check = () => onStatus(lastSnapshot > 0 && performance.now() - lastSnapshot < staleAfterMs);
  source.addEventListener('snapshot', (event) => {
    lastSnapshot = performance.now();
    onStatus(true);
    onSnapshot(JSON.parse((event as MessageEvent<string>).data) as Snapshot);
  });
  source.addEventListener('unavailable', () => onStatus(false));
  source.onerror = check;
  const timer = setInterval(check, 1_000);
  return () => {
    clearInterval(timer);
    source.close();
  };
}
