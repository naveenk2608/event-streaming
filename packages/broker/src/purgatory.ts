/**
 * Delayed operations (docs/PLAN.md, "Wire protocol"): a Fetch that cannot meet minBytes, or an acks=all
 * Produce waiting for the high watermark, parks here under one or more keys. Events on a key (an append,
 * an HW advance) re-check the operations watching it, and a timer completes each one at its deadline.
 */
export abstract class DelayedOperation {
  private completed = false;
  private checking = false;
  private recheck = false;
  private timer: NodeJS.Timeout | undefined;
  /** Set by the purgatory so a completed operation can unregister itself. */
  onDone: (() => void) | undefined;

  get isCompleted(): boolean {
    return this.completed;
  }

  /** Returns true when the operation can complete now. Must not respond; completion calls onComplete. */
  protected abstract canComplete(): boolean | Promise<boolean>;

  /** Sends the response. `expired` is true when the deadline, not an event, completed the operation. */
  protected abstract onComplete(expired: boolean): void | Promise<void>;

  /** Reports errors thrown by onComplete; the default rethrows asynchronously. */
  protected onError(err: unknown): void {
    queueMicrotask(() => {
      throw err;
    });
  }

  /** Completes the operation once; later calls do nothing. Returns whether this call completed it. */
  forceComplete(expired = false): boolean {
    if (this.completed) return false;
    this.completed = true;
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    this.onDone?.();
    try {
      const result = this.onComplete(expired);
      if (result instanceof Promise) result.catch((err: unknown) => this.onError(err));
    } catch (err) {
      this.onError(err);
    }
    return true;
  }

  /**
   * Checks the condition and completes if it holds. Concurrent checks collapse into one, with a re-check
   * afterwards if another event arrived meanwhile, so no wake-up is lost.
   */
  async tryComplete(): Promise<boolean> {
    if (this.completed) return true;
    if (this.checking) {
      this.recheck = true;
      return false;
    }
    this.checking = true;
    try {
      do {
        this.recheck = false;
        let ok: boolean;
        try {
          ok = await this.canComplete();
        } catch (err) {
          this.onError(err);
          ok = true;
        }
        if (this.completed) return true;
        if (ok) return this.forceComplete(false);
      } while (this.recheck);
      return false;
    } finally {
      this.checking = false;
    }
  }

  /** @internal */
  startTimer(timeoutMs: number): void {
    if (this.completed) return;
    this.timer = setTimeout(() => this.forceComplete(true), Math.max(0, timeoutMs));
  }
}

export class Purgatory {
  private readonly watchers = new Map<string, Set<DelayedOperation>>();

  /** Operations currently parked. */
  get size(): number {
    const all = new Set<DelayedOperation>();
    for (const set of this.watchers.values()) for (const op of set) all.add(op);
    return all.size;
  }

  /**
   * Parks `op` under `keys` with a deadline, then tries it once. Watching before trying means an event
   * that lands between the two still wakes the operation.
   */
  async tryCompleteElseWatch(
    op: DelayedOperation,
    keys: readonly string[],
    timeoutMs: number,
  ): Promise<void> {
    for (const key of keys) {
      let set = this.watchers.get(key);
      if (!set) {
        set = new Set();
        this.watchers.set(key, set);
      }
      set.add(op);
    }
    op.onDone = () => {
      for (const key of keys) {
        const set = this.watchers.get(key);
        if (!set) continue;
        set.delete(op);
        if (set.size === 0) this.watchers.delete(key);
      }
    };
    op.startTimer(timeoutMs);
    await op.tryComplete();
  }

  /** Re-checks every operation watching `key`. */
  checkAndComplete(key: string): void {
    const set = this.watchers.get(key);
    if (!set) return;
    for (const op of [...set]) void op.tryComplete();
  }

  /** Completes every parked operation now, as if it expired (used on shutdown). */
  completeAll(): void {
    const all = new Set<DelayedOperation>();
    for (const set of this.watchers.values()) for (const op of set) all.add(op);
    for (const op of all) op.forceComplete(true);
  }
}
