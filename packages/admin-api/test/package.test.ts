import { describe, expect, it } from 'vitest';
import { startAdminApi, packageName } from '@tributary/admin-api';
import type { AdminClient } from '@tributary/client';

describe('@tributary/admin-api', () => {
  it('resolves from source through the workspace alias', () => {
    expect(packageName).toBe('@tributary/admin-api');
  });

  it('serves cluster and topic snapshots', async () => {
    const admin = {
      describeCluster: async () => ({
        controllerId: 1,
        controllerEpoch: 4,
        brokers: [
          { brokerId: 1, host: '127.0.0.1', port: 9091 },
          { brokerId: 2, host: '127.0.0.1', port: 9092 },
        ],
      }),
      describeTopics: async () => [
        {
          name: 'orders',
          errorCode: 0,
          partitions: [
            { partition: 0, errorCode: 0, leader: 1, leaderEpoch: 2, replicas: [1, 2, 3], isr: [1, 2] },
            { partition: 1, errorCode: 0, leader: -1, leaderEpoch: 2, replicas: [2, 3, 1], isr: [] },
          ],
        },
      ],
      close: async () => undefined,
    } as unknown as AdminClient;

    const api = await startAdminApi({ bootstrap: '127.0.0.1:9091', port: 0, admin });
    try {
      const address = api.app.server.address();
      if (!address || typeof address === 'string') throw new Error('admin API did not listen');

      const health = await fetch(`http://127.0.0.1:${address.port}/health`);
      expect(await health.json()).toEqual({ ok: true });

      const cluster = await fetch(`http://127.0.0.1:${address.port}/api/cluster`);
      expect(await cluster.json()).toEqual({
        controllerId: 1,
        controllerEpoch: 4,
        brokers: [
          { brokerId: 1, host: '127.0.0.1', port: 9091 },
          { brokerId: 2, host: '127.0.0.1', port: 9092 },
        ],
        underReplicated: 1,
        offline: 1,
      });

      const topics = await fetch(`http://127.0.0.1:${address.port}/api/topics`);
      expect(((await topics.json()) as { name: string }[])[0]?.name).toBe('orders');
    } finally {
      await api.close();
    }
  });
});
