import type { Redis } from 'ioredis';

/** Extends the TTL only while the value is still the caller's id: compare-and-set renewal. */
const RENEW_SCRIPT = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end`;
/** Deletes the key only if the caller still holds it. */
const RELEASE_SCRIPT = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end`;

/**
 * The controller lease: `SET <key> <id> NX PX <leaseMs>`, renewed with a compare-and-set Lua script.
 *
 * The holder tracks its own deadline on a monotonic clock, measured from just before it sent the command
 * that granted or extended the lease, so its deadline is never later than the key's real expiry. A
 * controller must call `isHeld()` before every action and stop at once when it returns false.
 */
export class ControllerLease {
  private deadline = 0;

  constructor(
    private readonly redis: Redis,
    readonly key: string,
    readonly holderId: string,
    readonly leaseMs: number,
    /** Stop acting this long before the deadline, to cover clock-rate differences and slow commands. */
    readonly safetyMarginMs = Math.min(1000, Math.floor(leaseMs / 10)),
    private readonly now: () => number = () => performance.now(),
  ) {}

  /** Tries to take the lease; true if this caller now holds it. */
  async tryAcquire(): Promise<boolean> {
    const sentAt = this.now();
    const result = await this.redis.set(this.key, this.holderId, 'PX', this.leaseMs, 'NX');
    if (result !== 'OK') return false;
    this.deadline = sentAt + this.leaseMs;
    return true;
  }

  /** Extends the lease if this caller still holds it. False means the lease is gone. */
  async renew(): Promise<boolean> {
    const sentAt = this.now();
    const result = await this.redis.eval(RENEW_SCRIPT, 1, this.key, this.holderId, String(this.leaseMs));
    if (result === 1) {
      this.deadline = sentAt + this.leaseMs;
      return true;
    }
    this.deadline = 0;
    return false;
  }

  /** Gives the lease up early (graceful shutdown), so another broker can take over at once. */
  async release(): Promise<void> {
    this.deadline = 0;
    await this.redis.eval(RELEASE_SCRIPT, 1, this.key, this.holderId);
  }

  /** Forgets the lease locally without touching Redis. */
  forget(): void {
    this.deadline = 0;
  }

  /** Whether this process may still act as controller, by its own monotonic clock. */
  isHeld(): boolean {
    return this.now() < this.deadline - this.safetyMarginMs;
  }

  /** Milliseconds of safe lease left (0 when not held). */
  remainingMs(): number {
    return Math.max(0, this.deadline - this.safetyMarginMs - this.now());
  }

  /** Who holds the lease in Redis right now, or null. */
  async holder(): Promise<string | null> {
    return this.redis.get(this.key);
  }

  /** Milliseconds until the current lease key expires; negative when there is none. */
  async keyTtlMs(): Promise<number> {
    return this.redis.pttl(this.key);
  }
}
