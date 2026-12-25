import { describe, expect, it } from 'vitest';
import { encodeJson, ErrorCode } from '@tributary/protocol';
import { AdminClient } from '../src/admin.js';
import { ClusterClient } from '../src/cluster.js';

/** A cluster client whose controller answers NOT_CONTROLLER a few times before it takes the request. */
function cluster(notControllerAnswers: number) {
  const c = new ClusterClient({ bootstrap: '127.0.0.1:1' });
  const calls: number[] = [];
  Object.assign(c, {
    sendToController: async () => {
      calls.push(performance.now());
      const errorCode = calls.length <= notControllerAnswers ? ErrorCode.NOT_CONTROLLER : ErrorCode.NONE;
      return encodeJson({
        errorCode,
        topics: [{ name: 't', errorCode: ErrorCode.NONE, errorMessage: null }],
      });
    },
    refreshMetadata: async () => undefined,
  });
  return { c, calls };
}

describe('AdminClient', () => {
  it('waits out a controller change instead of failing within the same instant', async () => {
    const { c, calls } = cluster(4);
    await new AdminClient(c).createTopic({ name: 't', partitions: 1 });
    expect(calls).toHaveLength(5);
    // 100 + 200 + 400 + 800 ms of backoff before the fifth try.
    expect(calls[4]! - calls[0]!).toBeGreaterThan(1_400);
  });

  it('gives up with NOT_CONTROLLER once the retries run out', async () => {
    const { c, calls } = cluster(100);
    await expect(new AdminClient(c).createTopic({ name: 't', partitions: 1 })).rejects.toMatchObject({
      code: ErrorCode.NOT_CONTROLLER,
    });
    expect(calls).toHaveLength(7);
  }, 10_000);
});
