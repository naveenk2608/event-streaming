import { Writable } from 'node:stream';
import { afterEach, describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { AdminClient } from '@tributary/client';
import { run } from '@tributary/cli';
import { startAdminApi, type AdminApi, type BrokersView, type TopicView } from '@tributary/admin-api';
import { startCluster, type TestCluster } from '../helpers/cluster.js';

function capture() {
  const chunks: string[] = [];
  return {
    stream: new Writable({
      write(chunk: Buffer, _encoding, callback) {
        chunks.push(chunk.toString());
        callback();
      },
    }),
    text: () => chunks.join(''),
  };
}

/**
 * The admin API and the CLI on a Raft-mode cluster, where there is no PostgreSQL to list registered
 * brokers or topic config: both now come from the brokers' Metadata answers.
 */
describe('operations on a Raft-mode cluster', () => {
  let tc: TestCluster | undefined;
  let api: AdminApi | undefined;
  afterEach(async () => {
    await api?.close();
    await tc?.stop();
    api = undefined;
    tc = undefined;
  });

  const cli = async (args: string[]) => {
    const out = capture();
    const err = capture();
    const code = await run(args, {
      stdout: out.stream,
      stderr: err.stream,
      env: { TRIB_BOOTSTRAP: tc!.bootstrap },
    });
    return { code, stdout: out.text(), stderr: err.text() };
  };

  it(
    'shows a stopped broker as down and reports topic config, without PostgreSQL',
    { timeout: 90_000 },
    async () => {
      tc = await startCluster({ brokers: 3, controllerMode: 'raft' });
      await tc.waitForController();
      api = await startAdminApi({ bootstrap: tc.bootstrap, host: '127.0.0.1', port: 0, pollIntervalMs: 500 });
      const address = api.app.server.address();
      if (!address || typeof address === 'string') throw new Error('admin API did not listen');
      const url = `http://127.0.0.1:${address.port}`;
      const json = async <T>(path: string): Promise<T> => (await (await fetch(`${url}${path}`)).json()) as T;

      await new AdminClient({ bootstrap: tc.bootstrap }).createTopic({
        name: 'audit',
        partitions: 2,
        replicationFactor: 3,
        config: { 'retention.ms': 60000, 'cleanup.policy': 'compact' },
      });
      await tc.waitForTopic('audit', 2);
      const [audit] = await json<TopicView[]>('/topics');
      expect(audit).toMatchObject({
        name: 'audit',
        replicationFactor: 3,
        config: { 'retention.ms': 60000, 'cleanup.policy': 'compact' },
      });
      const produced = await fetch(`${url}/topics/audit/messages`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          key: 'k1',
          value: '{"total":1299}',
          partition: 1,
          headers: { source: 'dashboard' },
        }),
      });
      expect(produced.status).toBe(201);
      expect(await produced.json()).toMatchObject({ topic: 'audit', partition: 1, offset: 0 });
      const read = await json<{ key: unknown; value: unknown; headers: unknown[] }[]>(
        '/topics/audit/messages?partition=1&offset=0',
      );
      expect(read[0]).toMatchObject({
        key: { encoding: 'utf8', data: 'k1' },
        value: { encoding: 'json', data: { total: 1299 } },
        headers: [{ key: 'source', value: { encoding: 'utf8', data: 'dashboard' } }],
      });
      const missing = await fetch(`${url}/topics/nope/messages`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ value: 'x' }),
      });
      expect(missing.status).toBe(404);
      const badPartition = await fetch(`${url}/topics/audit/messages`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ value: 'x', partition: 9 }),
      });
      expect(badPartition.status).toBe(400);

      const described = await cli(['topics', 'describe', 'audit']);
      expect(described.stdout).toContain('Config: retention.ms=60000,cleanup.policy=compact');

      const victim = [...tc.brokers.keys()].find((id) => !tc!.broker(id).controller.isActive)!;
      await tc.stopBroker(victim);
      await waitFor(
        async () =>
          (await json<BrokersView>('/brokers')).brokers.find((b) => b.brokerId === victim)?.live === false,
        { timeoutMs: 15_000, message: `broker ${victim} to show as down` },
      );
      const listed = await cli(['brokers']);
      expect(listed.code).toBe(0);
      expect(listed.stdout).toMatch(new RegExp(`^${victim}\\t127\\.0\\.0\\.1:\\d+\\tdown$`, 'm'));
      expect(listed.stdout).toMatch(/\tcontroller$/m);

      await tc.startBroker(victim);
      await waitFor(
        async () =>
          (await json<BrokersView>('/brokers')).brokers.find((b) => b.brokerId === victim)?.live === true,
        { timeoutMs: 15_000, message: `broker ${victim} to show as up again` },
      );
    },
  );

  it(
    'rejects a malformed number on the command line before contacting the cluster',
    { timeout: 60_000 },
    async () => {
      tc = await startCluster({ brokers: 1, controllerMode: 'raft' });
      const result = await cli(['topics', 'create', 'orders', '--partitions', 'abc']);
      expect(result.code).not.toBe(0);
      expect(result.stderr).toContain('expected a whole number of at least 1, got "abc"');
      expect((await cli(['consume', 'orders', '--partition', '-1'])).stderr).toContain('at least 0');
    },
  );
});
