import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient, ClusterClient } from '@tributary/client';
import { DEFAULT_CONTROLLER_TIMINGS } from '@tributary/controller';
import { ApiKey, createTopicsResponseSchema, decodeJson, encodeJson, ErrorCode } from '@tributary/protocol';
import { DockerCluster } from './helpers/docker-cluster.js';

/**
 * Phase 3 "Done when", with real processes: a killed controller is replaced within the lease period, and a
 * controller frozen with `docker pause` past its lease has its requests rejected when it wakes up.
 */
describe('controller under real kills and pauses (containers)', () => {
  const PAUSE_POINT_MS = 4_000;
  const dc = new DockerCluster('trib-chaos-controller', {
    TRIB_TEST_PAUSE_ACTION: 'createTopic',
    TRIB_TEST_PAUSE_MS: String(PAUSE_POINT_MS),
  });
  let client: ClusterClient | undefined;

  /** Cluster view from any broker other than `except` that answers. */
  async function view(except?: number) {
    for (const id of [1, 2, 3]) {
      if (id === except) continue;
      const meta = await dc.metadataFrom(id);
      if (meta) return meta;
    }
    return undefined;
  }

  async function formed(timeoutMs = 120_000) {
    return waitFor(
      async () => {
        const metas = await Promise.all([1, 2, 3].map((id) => dc.metadataFrom(id)));
        if (metas.some((m) => !m || m.brokers.length !== 3 || m.controllerId < 0)) return undefined;
        const controllers = new Set(metas.map((m) => `${m!.controllerId}/${m!.controllerEpoch}`));
        return controllers.size === 1 ? metas[0] : undefined;
      },
      { timeoutMs, intervalMs: 250, message: 'three brokers agreeing on one controller' },
    );
  }

  beforeAll(async () => {
    await dc.up();
    await formed();
    client = new ClusterClient({
      bootstrap: dc.bootstrap,
      requestTimeoutMs: 90_000,
      metadataTimeoutMs: 2_000,
    });
  }, 1_200_000);

  afterAll(async () => {
    await client?.close();
    await dc.down();
  }, 300_000);

  it('rejects the requests of a controller paused past its lease and then resumed', async () => {
    const before = (await formed())!;
    const oldId = before.controllerId;
    const oldService = `broker-${oldId}`;

    // Ask the controller to create a topic. It passes its lease check, reaches the pause point and is
    // frozen there by `docker pause`, exactly like a stop-the-world pause in the middle of an action.
    const stalled = client!.send(
      oldId,
      ApiKey.CreateTopics,
      encodeJson({ topics: [{ name: 'from-the-past', partitions: 1, replicationFactor: 1 }] }),
      { timeoutMs: 120_000 },
    );
    await waitFor(async () => (await dc.logs(oldService)).some((l) => l.msg === 'test pause point reached'), {
      timeoutMs: 30_000,
      intervalMs: 100,
    });
    await dc.pause(oldService);

    let newId: number | undefined;
    try {
      const next = await waitFor(
        async () => {
          const m = await view(oldId);
          return m &&
            m.controllerId > 0 &&
            m.controllerId !== oldId &&
            m.controllerEpoch > before.controllerEpoch
            ? m
            : undefined;
        },
        { timeoutMs: 60_000, intervalMs: 250, message: 'a new controller while the old one is frozen' },
      );
      newId = next.controllerId;
      // The new controller works normally meanwhile.
      const admin = new AdminClient(
        new ClusterClient({ bootstrap: `127.0.0.1:${9090 + newId}`, metadataTimeoutMs: 2_000 }),
      );
      try {
        await admin.createTopic({ name: 'while-paused', partitions: 2, replicationFactor: 2 });
      } finally {
        await admin.close();
      }
    } finally {
      await dc.unpause(oldService);
    }

    // The old controller wakes up and finishes its action under the old epoch: it is rejected.
    const response = decodeJson(createTopicsResponseSchema, await stalled, 'CreateTopics response');
    expect(response.errorCode).toBe(ErrorCode.NOT_CONTROLLER);
    const oldLogs = await dc.logs(oldService);
    expect(oldLogs.some((l) => l.msg === 'PostgreSQL rejected a write from a stale controller epoch')).toBe(
      true,
    );
    expect(oldLogs.some((l) => l.msg === 'stopped being controller')).toBe(true);

    // It rejoins as an ordinary broker; the new controller keeps its role and nothing stale was written.
    const after = await formed(60_000);
    expect(after!.controllerId).toBe(newId);
    const names = after!.topics.map((t) => t.name);
    expect(names).toContain('while-paused');
    expect(names).not.toContain('from-the-past');
  }, 300_000);

  it('elects a new controller within the lease period after the controller is killed', async () => {
    const before = (await formed())!;
    const oldId = before.controllerId;
    const killedAt = performance.now();
    await dc.kill(`broker-${oldId}`);
    const next = await waitFor(
      async () => {
        const m = await view(oldId);
        return m && m.controllerId > 0 && m.controllerId !== oldId ? m : undefined;
      },
      { timeoutMs: 60_000, intervalMs: 100, message: 'a new controller after the kill' },
    );
    const elapsed = performance.now() - killedAt;
    expect(next.controllerEpoch).toBeGreaterThan(before.controllerEpoch);
    // The lease itself bounds the takeover; allow a little for metadata propagation and polling.
    expect(elapsed).toBeLessThanOrEqual(DEFAULT_CONTROLLER_TIMINGS.leaseMs + 1_500);

    await dc.start(`broker-${oldId}`);
    const healed = await formed(120_000);
    expect(healed!.controllerId).toBe(next.controllerId);
  }, 300_000);
});
