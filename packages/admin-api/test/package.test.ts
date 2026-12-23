import { describe, expect, it } from 'vitest';
import { decodeBytes, packageName, startAdminApi, type AdminApi } from '@tributary/admin-api';
import type { AdminClient } from '@tributary/client';

const metadata = [
  {
    name: 'orders',
    errorCode: 0,
    partitions: [
      { partition: 1, errorCode: 0, leader: -1, leaderEpoch: 2, replicas: [2, 3, 1], isr: [] },
      { partition: 0, errorCode: 0, leader: 1, leaderEpoch: 2, replicas: [1, 2, 3], isr: [1, 2] },
    ],
  },
];

/** An AdminClient stand-in: two brokers, one topic with an under-replicated and an offline partition. */
function fakeAdmin(): AdminClient & { created: unknown[] } {
  const created: unknown[] = [];
  return {
    created,
    describeCluster: async () => ({
      controllerId: 1,
      controllerEpoch: 4,
      brokers: [
        { brokerId: 2, host: '127.0.0.1', port: 9092 },
        { brokerId: 1, host: '127.0.0.1', port: 9091 },
      ],
    }),
    describeTopics: async (names?: string[]) =>
      names
        ? names.map((n) => metadata.find((t) => t.name === n) ?? { name: n, errorCode: 1, partitions: [] })
        : metadata,
    listOffset: async (_topic: string, _partition: number, which: 'earliest' | 'latest') =>
      which === 'earliest' ? 3 : 10,
    createTopic: async (topic: unknown) => {
      created.push(topic);
    },
    deleteTopics: async (names: string[]) =>
      names.map((name) => ({ name, errorCode: name === 'orders' ? 0 : 1, errorMessage: null })),
    describeGroups: async () => [
      {
        groupId: 'billing',
        state: 'Stable',
        generation: 3,
        members: [{ memberId: 'm-1', clientId: 'c', assignment: [{ topic: 'orders', partitions: [0] }] }],
      },
    ],
    groupLag: async () => [{ topic: 'orders', partition: 0, committed: 7, highWatermark: 10, lag: 3 }],
    close: async () => undefined,
  } as unknown as AdminClient & { created: unknown[] };
}

async function withApi(run: (url: string, api: AdminApi) => Promise<void>): Promise<void> {
  const api = await startAdminApi({ bootstrap: '127.0.0.1:9091', port: 0, admin: fakeAdmin() });
  try {
    const address = api.app.server.address();
    if (!address || typeof address === 'string') throw new Error('admin API did not listen');
    await run(`http://127.0.0.1:${address.port}`, api);
  } finally {
    await api.close();
  }
}

describe('@tributary/admin-api', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/admin-api');
  });

  it('serves brokers with the controller marked, and topics with health counts', async () => {
    await withApi(async (url) => {
      expect(await (await fetch(`${url}/health`)).json()).toEqual({ ok: true });
      expect(await (await fetch(`${url}/brokers`)).json()).toEqual({
        controllerId: 1,
        controllerEpoch: 4,
        brokers: [
          { brokerId: 1, host: '127.0.0.1', port: 9091, controller: true, live: true },
          { brokerId: 2, host: '127.0.0.1', port: 9092, controller: false, live: true },
        ],
      });
      expect(await (await fetch(`${url}/topics`)).json()).toEqual([
        { name: 'orders', partitions: 2, replicationFactor: 3, config: {}, underReplicated: 1, offline: 1 },
      ]);
    });
  });

  it('serves partitions with offsets, and no offsets for an offline partition', async () => {
    await withApi(async (url) => {
      expect(await (await fetch(`${url}/topics/orders/partitions`)).json()).toEqual([
        {
          partition: 0,
          leader: 1,
          leaderEpoch: 2,
          replicas: [1, 2, 3],
          isr: [1, 2],
          logStartOffset: 3,
          highWatermark: 10,
        },
        {
          partition: 1,
          leader: -1,
          leaderEpoch: 2,
          replicas: [2, 3, 1],
          isr: [],
          logStartOffset: null,
          highWatermark: null,
        },
      ]);
      expect((await fetch(`${url}/topics/missing/partitions`)).status).toBe(404);
      expect((await fetch(`${url}/topics/missing/messages?partition=0`)).status).toBe(404);
      expect((await fetch(`${url}/topics/orders/messages?partition=9`)).status).toBe(404);
      expect((await fetch(`${url}/topics/orders/messages?partition=-1`)).status).toBe(400);
    });
  });

  it('creates and deletes topics, validating the body', async () => {
    await withApi(async (url) => {
      const created = await fetch(`${url}/topics`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name: 'payments', partitions: 3, replicationFactor: 2 }),
      });
      expect(created.status).toBe(201);
      const invalid = await fetch(`${url}/topics`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name: 'bad name', partitions: 0 }),
      });
      expect(invalid.status).toBe(400);
      expect((await fetch(`${url}/topics/orders`, { method: 'DELETE' })).status).toBe(204);
      expect((await fetch(`${url}/topics/missing`, { method: 'DELETE' })).status).toBe(404);
    });
  });

  it('serves groups, group lag and the consumer lag metric', async () => {
    await withApi(async (url) => {
      const groups = (await (await fetch(`${url}/groups`)).json()) as {
        groupId: string;
        generation: number;
      }[];
      expect(groups.map((g) => [g.groupId, g.generation])).toEqual([['billing', 3]]);
      expect(await (await fetch(`${url}/groups/billing/lag`)).json()).toEqual([
        { topic: 'orders', partition: 0, committed: 7, highWatermark: 10, lag: 3 },
      ]);
      const metrics = await (await fetch(`${url}/metrics`)).text();
      expect(metrics).toContain('trib_consumer_group_lag{group="billing",topic="orders",partition="0"} 3');
    });
  });

  it('streams a snapshot as soon as a client connects', async () => {
    await withApi(async (url) => {
      const controller = new AbortController();
      const res = await fetch(`${url}/events`, { signal: controller.signal });
      expect(res.headers.get('content-type')).toContain('text/event-stream');
      const reader = res.body!.getReader();
      let text = '';
      while (!text.includes('\n\n')) text += new TextDecoder().decode((await reader.read()).value);
      controller.abort();
      expect(text).toMatch(/^event: snapshot\n/);
      const data = JSON.parse(text.split('\n')[1]!.slice('data: '.length)) as {
        cluster: { underReplicated: number; offline: number; brokers: unknown[] };
        groups: unknown[];
      };
      expect(data.cluster).toMatchObject({ underReplicated: 1, offline: 1 });
      expect(data.cluster.brokers).toHaveLength(2);
      expect(data.groups).toHaveLength(1);
    });
  });

  it('decodes message bytes as JSON, UTF-8 or base64', () => {
    expect(decodeBytes(null)).toBeNull();
    expect(decodeBytes(Buffer.from('{"total":1299}'))).toEqual({ encoding: 'json', data: { total: 1299 } });
    expect(decodeBytes(Buffer.from('hello'))).toEqual({ encoding: 'utf8', data: 'hello' });
    expect(decodeBytes(Buffer.from('{not json'))).toEqual({ encoding: 'utf8', data: '{not json' });
    expect(decodeBytes(Buffer.from([0xff, 0x00, 0x01]))).toEqual({ encoding: 'base64', data: '/wAB' });
    expect(decodeBytes(Buffer.from([0x01, 0x02]))).toEqual({ encoding: 'base64', data: 'AQI=' });
  });
});
