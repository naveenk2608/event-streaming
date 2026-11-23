import { afterEach, describe, expect, it, vi } from 'vitest';
import { createLogger, waitFor } from '@tributary/common';
import {
  ApiKey,
  ErrorCode,
  type FrameBody,
  type MetadataResponse,
  type PartitionMetadata,
} from '@tributary/protocol';
import {
  ClusterClient,
  ConnectionClosedError,
  Consumer,
  GroupMembership,
  type BrokerConnection,
} from '@tributary/client';

const logger = createLogger({ name: 'test', level: 'silent' });
const COORDINATOR = { brokerId: 1, host: '127.0.0.1', port: 1 };

interface Call {
  apiKey: number;
  body: Record<string, unknown>;
}
/** An answer object, an error to throw (a transport failure), or a promise of an answer (a held request). */
type Answer = object | Error | Promise<object>;

/**
 * A ClusterClient whose connections are all answered by `answer`, standing in for the coordinator. Every
 * partition is offline, so a consumer never fetches, and requests to partition leaders (ListOffsets for
 * auto.offset.reset) are recorded and fail.
 */
class FakeCluster extends ClusterClient {
  readonly calls: Call[] = [];
  private readonly conn: BrokerConnection;

  constructor(answer: (call: Call) => Answer) {
    super({ bootstrap: '127.0.0.1:1', logger });
    this.conn = {
      request: async (apiKey: number, body: FrameBody): Promise<Buffer> => {
        const call = {
          apiKey,
          body: JSON.parse((body as Buffer).toString('utf8')) as Record<string, unknown>,
        };
        this.calls.push(call);
        const res = answer(call);
        if (res instanceof Error) throw res;
        return Buffer.from(JSON.stringify(await res));
      },
    } as unknown as BrokerConnection;
  }

  override anyConnection(): Promise<BrokerConnection> {
    return Promise.resolve(this.conn);
  }

  override connectionToAddress(): Promise<BrokerConnection> {
    return Promise.resolve(this.conn);
  }

  override refreshMetadata(): Promise<MetadataResponse> {
    return Promise.reject(new Error('no metadata in this test'));
  }

  override partition(_topic: string, partition: number): Promise<PartitionMetadata> {
    return Promise.resolve({
      partition,
      errorCode: ErrorCode.NONE,
      leader: -1,
      leaderEpoch: -1,
      replicas: [],
      isr: [],
    });
  }

  override send(brokerId: number, apiKey: number, body: FrameBody): Promise<Buffer> {
    this.calls.push({
      apiKey,
      body: JSON.parse((body as Buffer).toString('utf8')) as Record<string, unknown>,
    });
    return Promise.reject(new Error(`unexpected request ${apiKey} to broker ${brokerId}`));
  }
}

const joined = (generation: number, assignment: { topic: string; partitions: number[] }[] = []) => ({
  errorCode: ErrorCode.NONE,
  generation,
  memberId: 'm1',
  members: ['m1'],
  assignment,
});

describe('GroupMembership heartbeats', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('ignores a heartbeat answer that comes back after a newer join', async () => {
    let heldHeartbeat: ((res: object) => void) | undefined;
    let joins = 0;
    const cluster = new FakeCluster(({ apiKey, body }) => {
      switch (apiKey) {
        case ApiKey.FindCoordinator:
          return { errorCode: ErrorCode.NONE, coordinator: COORDINATOR };
        case ApiKey.JoinGroup:
          joins += 1;
          return joined(joins);
        case ApiKey.Heartbeat:
          // Generation 1 heartbeats hang until the test answers them.
          if (body.generation === 1) return new Promise<object>((resolve) => (heldHeartbeat = resolve));
          return { errorCode: ErrorCode.NONE };
        default:
          return new Error(`unexpected api ${apiKey}`);
      }
    });
    const membership = new GroupMembership(cluster, ['t'], { groupId: 'g', heartbeatIntervalMs: 10 }, logger);
    await membership.join();
    await waitFor(() => heldHeartbeat);
    await membership.join();
    expect(membership.generation).toBe(2);

    // The generation-1 heartbeat now comes back saying the member is unknown (as from a coordinator that
    // has moved). It must not wipe the member id or ask for yet another rejoin.
    heldHeartbeat!({ errorCode: ErrorCode.UNKNOWN_MEMBER_ID });
    await waitFor(() => cluster.calls.some((c) => c.apiKey === ApiKey.Heartbeat && c.body.generation === 2));
    await new Promise((resolve) => setImmediate(resolve));
    expect(membership.memberId).toBe('m1');
    expect(membership.generation).toBe(2);
    expect(membership.needsRejoin).toBe(false);
    membership.stopHeartbeats();
  });

  it('keeps one heartbeat in flight at a time', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'setTimeout', 'clearTimeout'] });
    const held: ((res: object) => void)[] = [];
    const cluster = new FakeCluster(({ apiKey }) => {
      switch (apiKey) {
        case ApiKey.FindCoordinator:
          return { errorCode: ErrorCode.NONE, coordinator: COORDINATOR };
        case ApiKey.JoinGroup:
          return joined(1);
        case ApiKey.Heartbeat:
          return new Promise<object>((resolve) => held.push(resolve));
        default:
          return new Error(`unexpected api ${apiKey}`);
      }
    });
    const membership = new GroupMembership(
      cluster,
      ['t'],
      { groupId: 'g', heartbeatIntervalMs: 100 },
      logger,
    );
    await membership.join();
    await vi.advanceTimersByTimeAsync(1_000); // ten intervals while the first heartbeat hangs
    expect(held).toHaveLength(1);
    held[0]!({ errorCode: ErrorCode.NONE });
    await vi.advanceTimersByTimeAsync(100);
    expect(held).toHaveLength(2);
    membership.stopHeartbeats();
  });
});

describe('Consumer in a group', () => {
  it('retries loading committed offsets after a join instead of falling back to auto.offset.reset', async () => {
    let offsetFetches = 0;
    const cluster = new FakeCluster(({ apiKey }) => {
      switch (apiKey) {
        case ApiKey.FindCoordinator:
          return { errorCode: ErrorCode.NONE, coordinator: COORDINATOR };
        case ApiKey.JoinGroup:
          return joined(1, [{ topic: 't', partitions: [0] }]);
        case ApiKey.Heartbeat:
        case ApiKey.LeaveGroup:
          return { errorCode: ErrorCode.NONE };
        case ApiKey.OffsetFetch:
          offsetFetches += 1;
          // The first load fails (the coordinator went away right after the join).
          if (offsetFetches === 1) return new ConnectionClosedError('the coordinator');
          return {
            errorCode: ErrorCode.NONE,
            offsets: [{ topic: 't', partition: 0, offset: 5, metadata: null }],
          };
        default:
          return new Error(`unexpected api ${apiKey}`);
      }
    });
    const consumer = new Consumer(cluster, { autoOffsetReset: 'earliest' });
    consumer.subscribe(['t'], { groupId: 'g', autoCommit: false, heartbeatIntervalMs: 60_000 });

    await expect(consumer.poll(10)).rejects.toThrow(ConnectionClosedError);
    expect(await consumer.poll(10)).toEqual([]);
    expect(consumer.position('t', 0)).toBe(5);
    expect(offsetFetches).toBe(2);
    // Loading again needed neither another join (a needless rebalance) nor a reset to the earliest offset.
    expect(cluster.calls.filter((c) => c.apiKey === ApiKey.JoinGroup)).toHaveLength(1);
    expect(cluster.calls.some((c) => c.apiKey === ApiKey.ListOffsets)).toBe(false);
    await consumer.close();
  });
});
