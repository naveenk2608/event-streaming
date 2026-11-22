import { describe, expect, it } from 'vitest';
import { delay, SerialQueue } from '@tributary/common';

describe('SerialQueue', () => {
  it('runs tasks one at a time in submission order', async () => {
    const q = new SerialQueue();
    const events: string[] = [];
    const task = (name: string, ms: number) => async () => {
      events.push(`start ${name}`);
      await delay(ms);
      events.push(`end ${name}`);
      return name;
    };
    const results = await Promise.all([q.run(task('a', 15)), q.run(task('b', 1)), q.run(task('c', 5))]);
    expect(results).toEqual(['a', 'b', 'c']);
    expect(events).toEqual(['start a', 'end a', 'start b', 'end b', 'start c', 'end c']);
  });

  it('keeps going after a task fails and reports pending work', async () => {
    const q = new SerialQueue();
    const failed = q.run(async () => {
      throw new Error('boom');
    });
    const next = q.run(() => 'ok');
    expect(q.size).toBe(2);
    await expect(failed).rejects.toThrow('boom');
    await expect(next).resolves.toBe('ok');
    await q.drain();
    expect(q.size).toBe(0);
  });
});
