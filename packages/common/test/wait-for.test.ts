import { describe, expect, it } from 'vitest';
import { delay, waitFor } from '@tributary/common';

describe('waitFor', () => {
  it('resolves with the first truthy value', async () => {
    let calls = 0;
    const value = await waitFor(() => (++calls >= 3 ? `ready after ${calls}` : undefined), { intervalMs: 1 });
    expect(value).toBe('ready after 3');
  });

  it('keeps polling while the condition throws, and supports async conditions', async () => {
    let calls = 0;
    const value = await waitFor(
      async () => {
        calls += 1;
        if (calls < 3) throw new Error('not yet');
        return 42;
      },
      { intervalMs: 1 },
    );
    expect(value).toBe(42);
  });

  it('times out with the message and the last error', async () => {
    await expect(
      waitFor(
        () => {
          throw new Error('broker 2 still down');
        },
        { timeoutMs: 30, intervalMs: 5, message: 'cluster to heal' },
      ),
    ).rejects.toThrow(/cluster to heal.*30 ms.*broker 2 still down/s);
  });
});

describe('delay', () => {
  it('rejects early when aborted', async () => {
    const controller = new AbortController();
    const pending = delay(10_000, controller.signal);
    controller.abort();
    await expect(pending).rejects.toThrow(/abort/i);
  });
});
