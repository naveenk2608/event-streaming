/**
 * Runs async tasks one at a time, in submission order. A failed task does not stop later ones.
 * Used for the per-partition append queue and anything else that must not interleave.
 */
export class SerialQueue {
  private tail: Promise<unknown> = Promise.resolve();
  private pending = 0;

  /** Tasks submitted but not yet finished. */
  get size(): number {
    return this.pending;
  }

  run<T>(task: () => Promise<T> | T): Promise<T> {
    this.pending += 1;
    const result = this.tail.then(() => task());
    this.tail = result.then(
      () => {
        this.pending -= 1;
      },
      () => {
        this.pending -= 1;
      },
    );
    return result;
  }

  /** Resolves once every task submitted so far has finished. */
  async drain(): Promise<void> {
    await this.tail;
  }
}
