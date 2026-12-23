import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createLogger } from '@tributary/common';
import { GroupCoordinator, type ControllerStore } from '@tributary/controller';
import { ErrorCode, type JoinGroupResponse } from '@tributary/protocol';

const SESSION_MS = 1_000;
const REBALANCE_MS = 2_000;

/** Membership never touches the store, so these tests need no database. */
function startCoordinator(): GroupCoordinator {
  const coordinator = new GroupCoordinator({
    store: {} as ControllerStore,
    logger: createLogger({ name: 'test', level: 'silent' }),
    partitionCount: (topic) => (topic === 'orders' ? 6 : undefined),
    controllerEpoch: () => 1,
    initialRebalanceDelayMs: 100,
    sessionCheckMs: 50,
    now: () => Date.now(),
  });
  coordinator.start();
  return coordinator;
}

const join = (c: GroupCoordinator, memberId = '', clientId = 'c'): Promise<JoinGroupResponse> =>
  c.joinGroup({
    groupId: 'g',
    memberId,
    clientId,
    sessionTimeoutMs: SESSION_MS,
    rebalanceTimeoutMs: REBALANCE_MS,
    topics: ['orders'],
    assignor: 'range',
  });

const partitions = (res: JoinGroupResponse): number[] => res.assignment.flatMap((a) => a.partitions);

describe('GroupCoordinator', () => {
  let coordinator: GroupCoordinator;
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] });
    coordinator = startCoordinator();
  });
  afterEach(() => {
    coordinator.stop();
    vi.useRealTimers();
  });

  /** Two members that joined together and hold generation 1, three partitions each. */
  async function stablePair(): Promise<[JoinGroupResponse, JoinGroupResponse]> {
    const joins = Promise.all([join(coordinator, '', 'a'), join(coordinator, '', 'b')]);
    await vi.advanceTimersByTimeAsync(100); // the initial rebalance delay
    const [a, b] = await joins;
    expect([a.generation, b.generation]).toEqual([1, 1]);
    expect([partitions(a).length, partitions(b).length]).toEqual([3, 3]);
    return [a, b];
  }

  it('drops a member that does not rejoin within the rebalance timeout; the rest move to the next generation', async () => {
    const [a, b] = await stablePair();
    const joiningC = join(coordinator, '', 'c');
    expect(coordinator.heartbeat({ groupId: 'g', memberId: a.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.REBALANCE_IN_PROGRESS,
    );
    const rejoiningA = join(coordinator, a.memberId);
    // b keeps heartbeating (so its session never expires) but never rejoins, like a consumer stuck in a
    // slow batch. a and c wait until the rebalance timeout, then b is dropped.
    for (let t = 0; t < 1_800; t += 300) {
      await vi.advanceTimersByTimeAsync(300);
      expect(coordinator.heartbeat({ groupId: 'g', memberId: b.memberId, generation: 1 }).errorCode).toBe(
        ErrorCode.REBALANCE_IN_PROGRESS,
      );
    }
    await vi.advanceTimersByTimeAsync(REBALANCE_MS - 1_800 - 1);
    expect(coordinator.describe('g')?.state).toBe('PreparingRebalance');
    await vi.advanceTimersByTimeAsync(1);
    const [a2, c] = await Promise.all([rejoiningA, joiningC]);
    expect([a2.errorCode, c.errorCode]).toEqual([ErrorCode.NONE, ErrorCode.NONE]);
    expect([a2.generation, c.generation]).toEqual([2, 2]);
    expect([...partitions(a2), ...partitions(c)].sort()).toEqual([0, 1, 2, 3, 4, 5]);

    // The dropped member is fenced everywhere.
    expect(coordinator.heartbeat({ groupId: 'g', memberId: b.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.UNKNOWN_MEMBER_ID,
    );
    const commit = await coordinator.commitOffsets({
      groupId: 'g',
      memberId: b.memberId,
      generation: 1,
      offsets: [{ topic: 'orders', partition: 0, offset: 1, metadata: null }],
    });
    expect(commit.errorCode).toBe(ErrorCode.UNKNOWN_MEMBER_ID);
    // A member of the group with an old generation gets ILLEGAL_GENERATION.
    expect(coordinator.heartbeat({ groupId: 'g', memberId: a.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.ILLEGAL_GENERATION,
    );
  });

  it('evicts a member silent for the session timeout and tells the others to rejoin', async () => {
    const [a, b] = await stablePair();
    // Only a heartbeats, every 300 ms.
    let answer: number = ErrorCode.NONE;
    for (let t = 0; t < SESSION_MS + 300 && answer === ErrorCode.NONE; t += 300) {
      await vi.advanceTimersByTimeAsync(300);
      answer = coordinator.heartbeat({ groupId: 'g', memberId: a.memberId, generation: 1 }).errorCode;
    }
    expect(answer).toBe(ErrorCode.REBALANCE_IN_PROGRESS);
    expect(coordinator.describe('g')?.members.map((m) => m.memberId)).toEqual([a.memberId]);
    expect(coordinator.heartbeat({ groupId: 'g', memberId: b.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.UNKNOWN_MEMBER_ID,
    );

    // a rejoins and, alone now, gets every partition at once (no initial delay outside an empty group).
    const a2 = await join(coordinator, a.memberId);
    expect(a2.generation).toBe(2);
    expect(partitions(a2)).toEqual([0, 1, 2, 3, 4, 5]);
  });

  it('moves partitions at once when a member leaves', async () => {
    const [a, b] = await stablePair();
    expect(coordinator.leaveGroup({ groupId: 'g', memberId: b.memberId }).errorCode).toBe(ErrorCode.NONE);
    expect(coordinator.heartbeat({ groupId: 'g', memberId: a.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.REBALANCE_IN_PROGRESS,
    );
    const a2 = await join(coordinator, a.memberId);
    expect([a2.generation, partitions(a2)]).toEqual([2, [0, 1, 2, 3, 4, 5]]);
  });

  it('answers waiting joins with NOT_COORDINATOR when it stops, and refuses new requests', async () => {
    const [a] = await stablePair();
    const rejoin = join(coordinator, a.memberId); // waits for b, which never comes
    coordinator.stop();
    expect((await rejoin).errorCode).toBe(ErrorCode.NOT_COORDINATOR);
    expect((await join(coordinator)).errorCode).toBe(ErrorCode.NOT_COORDINATOR);
    expect(coordinator.heartbeat({ groupId: 'g', memberId: a.memberId, generation: 1 }).errorCode).toBe(
      ErrorCode.NOT_COORDINATOR,
    );
  });

  it('describes live groups and groups known only from committed offsets', async () => {
    const [a, b] = await stablePair();
    const withOffsets = new GroupCoordinator({
      store: { listGroups: async () => ['billing', 'g'] } as unknown as ControllerStore,
      logger: createLogger({ name: 'test', level: 'silent' }),
      partitionCount: () => undefined,
      controllerEpoch: () => 1,
    });
    expect((await withOffsets.describeGroups(null)).groups).toEqual([
      { groupId: 'billing', state: 'Empty', generation: 0, members: [] },
      { groupId: 'g', state: 'Empty', generation: 0, members: [] },
    ]);
    withOffsets.stop();
    expect((await withOffsets.describeGroups(null)).errorCode).toBe(ErrorCode.NOT_COORDINATOR);

    const [g] = (await coordinator.describeGroups(['g'])).groups;
    expect(g?.state).toBe('Stable');
    expect(g?.generation).toBe(1);
    expect(g?.members.map((m) => m.memberId).sort()).toEqual([a.memberId, b.memberId].sort());
    expect(g?.members.flatMap((m) => m.assignment.flatMap((x) => x.partitions)).sort()).toEqual([
      0, 1, 2, 3, 4, 5,
    ]);
  });
});
