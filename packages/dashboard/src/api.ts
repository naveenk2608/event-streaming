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

/** Live cluster snapshots from GET /events; EventSource reconnects by itself after an error. */
export function subscribe(onSnapshot: (s: Snapshot) => void, onStatus: (live: boolean) => void): () => void {
  const source = new EventSource(`${BASE}/events`);
  source.addEventListener('snapshot', (event) => {
    onStatus(true);
    onSnapshot(JSON.parse((event as MessageEvent<string>).data) as Snapshot);
  });
  source.addEventListener('unavailable', () => onStatus(false));
  source.onerror = () => onStatus(false);
  return () => source.close();
}
