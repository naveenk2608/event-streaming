import type { Group, GroupLag, Message, Partition, Snapshot, Topic } from './types.js';

/** The dashboard reaches the admin API under /api (Vite and nginx proxy it and drop the prefix). */
const BASE = '/api';

async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${BASE}${path}`);
  if (!res.ok) throw new Error(`${path}: ${res.status}`);
  return (await res.json()) as T;
}

export const api = {
  topics: () => get<Topic[]>('/topics'),
  partitions: (topic: string) => get<Partition[]>(`/topics/${encodeURIComponent(topic)}/partitions`),
  messages: (topic: string, partition: number, offset: number, limit: number) =>
    get<Message[]>(
      `/topics/${encodeURIComponent(topic)}/messages?partition=${partition}&offset=${offset}&limit=${limit}`,
    ),
  groups: () => get<Group[]>('/groups'),
  groupLag: (groupId: string) => get<GroupLag[]>(`/groups/${encodeURIComponent(groupId)}/lag`),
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
