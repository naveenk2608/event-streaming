import { describe, expect, it } from 'vitest';
import { waitFor } from '@tributary/common';
import { DelayedOperation, Purgatory } from '../src/purgatory.js';

class Op extends DelayedOperation {
  results: Array<{ expired: boolean }> = [];
  checks = 0;
  constructor(public ready: () => boolean | Promise<boolean>) {
    super();
  }
  protected canComplete(): boolean | Promise<boolean> {
    this.checks += 1;
    return this.ready();
  }
  protected onComplete(expired: boolean): void {
    this.results.push({ expired });
  }
}

describe('Purgatory', () => {
  it('completes at once when the condition already holds', async () => {
    const p = new Purgatory();
    const op = new Op(() => true);
    await p.tryCompleteElseWatch(op, ['a'], 10_000);
    expect(op.results).toEqual([{ expired: false }]);
    expect(p.size).toBe(0);
  });

  it('parks, then completes when an event on a watched key makes it ready', async () => {
    const p = new Purgatory();
    let ready = false;
    const op = new Op(() => ready);
    await p.tryCompleteElseWatch(op, ['orders:0', 'orders:1'], 10_000);
    expect(p.size).toBe(1);
    p.checkAndComplete('orders:1'); // not ready yet
    await waitFor(() => op.checks >= 2);
    expect(op.results).toEqual([]);
    ready = true;
    p.checkAndComplete('orders:0');
    await waitFor(() => op.results.length === 1);
    expect(op.results).toEqual([{ expired: false }]);
    expect(p.size).toBe(0);
  });

  it('expires at the deadline exactly once', async () => {
    const p = new Purgatory();
    const op = new Op(() => false);
    const start = performance.now();
    await p.tryCompleteElseWatch(op, ['k'], 50);
    await waitFor(() => op.results.length === 1);
    expect(performance.now() - start).toBeGreaterThanOrEqual(45);
    expect(op.results).toEqual([{ expired: true }]);
    p.checkAndComplete('k');
    expect(op.forceComplete()).toBe(false);
    expect(op.results).toHaveLength(1);
  });

  it('does not lose a wake-up that arrives while a slow check is running', async () => {
    const p = new Purgatory();
    let ready = false;
    let release: () => void = () => {};
    const slow = new Promise<void>((r) => (release = r));
    let first = true;
    const op = new Op(async () => {
      if (first) {
        first = false;
        await slow; // the event below lands while this check is in flight
        return false;
      }
      return ready;
    });
    const parked = p.tryCompleteElseWatch(op, ['k'], 10_000);
    ready = true;
    p.checkAndComplete('k');
    release();
    await parked;
    await waitFor(() => op.results.length === 1);
    expect(op.results).toEqual([{ expired: false }]);
  });

  it('completes everything on shutdown', async () => {
    const p = new Purgatory();
    const ops = [new Op(() => false), new Op(() => false)];
    for (const op of ops) await p.tryCompleteElseWatch(op, ['x'], 10_000);
    p.completeAll();
    expect(ops.map((o) => o.results)).toEqual([[{ expired: true }], [{ expired: true }]]);
    expect(p.size).toBe(0);
  });
});
