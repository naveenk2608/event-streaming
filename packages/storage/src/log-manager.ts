import { mkdir, open, readdir, rm, stat } from 'node:fs/promises';
import { join } from 'node:path';
import type { Logger } from '@tributary/common';
import { resolveLogConfig, type LogConfig } from './config.js';
import { PartitionLog } from './partition-log.js';

/** Written on graceful stop; its absence at startup triggers recovery of every active segment. */
export const CLEAN_SHUTDOWN_FILE = '.clean-shutdown';

const TOPIC_PATTERN = /^[a-zA-Z0-9._-]{1,200}$/;

export function partitionDirName(topic: string, partition: number): string {
  if (!TOPIC_PATTERN.test(topic)) throw new RangeError(`Invalid topic name "${topic}"`);
  if (!Number.isInteger(partition) || partition < 0) throw new RangeError(`Invalid partition ${partition}`);
  return `${topic}-${partition}`;
}

export function parsePartitionDirName(name: string): { topic: string; partition: number } | undefined {
  const m = /^(.+)-(\d+)$/.exec(name);
  if (!m || !TOPIC_PATTERN.test(m[1] as string)) return undefined;
  return { topic: m[1] as string, partition: Number(m[2]) };
}

export interface LogManagerOptions {
  /** Defaults for every partition; topics can override through getOrCreate and updateConfig. */
  config?: Partial<LogConfig>;
  logger?: Logger;
  clock?: () => number;
}

const key = (topic: string, partition: number): string => `${topic}\u0000${partition}`;

/** All partition logs in one broker data directory, plus the clean-shutdown marker and retention task. */
export class LogManager {
  private readonly logs = new Map<string, PartitionLog>();
  private retentionTimer: NodeJS.Timeout | undefined;
  private retentionRunning = false;
  private closed = false;

  private constructor(
    readonly dataDir: string,
    private readonly defaults: LogConfig,
    /** Whether the previous run stopped cleanly; false means recovery ran. */
    readonly cleanShutdown: boolean,
    private readonly logger: Logger | undefined,
    private readonly clock: (() => number) | undefined,
  ) {}

  static async open(dataDir: string, options: LogManagerOptions = {}): Promise<LogManager> {
    await mkdir(dataDir, { recursive: true });
    const marker = join(dataDir, CLEAN_SHUTDOWN_FILE);
    const cleanShutdown = await stat(marker).then(
      () => true,
      () => false,
    );
    // Remove the marker before touching any log, so a crash from here on is detected next time.
    await rm(marker, { force: true });
    const manager = new LogManager(
      dataDir,
      resolveLogConfig(options.config),
      cleanShutdown,
      options.logger,
      options.clock,
    );
    for (const entry of await readdir(dataDir, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const parsed = parsePartitionDirName(entry.name);
      if (!parsed) continue;
      const log = await PartitionLog.open(join(dataDir, entry.name), {
        config: manager.defaults,
        recover: !cleanShutdown,
        logger: options.logger?.child({ topic: parsed.topic, partition: parsed.partition }),
        clock: options.clock,
      });
      manager.logs.set(key(parsed.topic, parsed.partition), log);
    }
    options.logger?.info(
      { dataDir, partitions: manager.logs.size, cleanShutdown },
      cleanShutdown ? 'opened logs after a clean shutdown' : 'opened logs with crash recovery',
    );
    return manager;
  }

  get(topic: string, partition: number): PartitionLog | undefined {
    return this.logs.get(key(topic, partition));
  }

  /** Returns the partition's log, creating an empty one (starting at `initialOffset`) if needed. */
  async getOrCreate(
    topic: string,
    partition: number,
    config: Partial<LogConfig> = {},
    initialOffset = 0,
  ): Promise<PartitionLog> {
    const existing = this.get(topic, partition);
    if (existing) {
      if (Object.keys(config).length > 0) existing.updateConfig(config);
      return existing;
    }
    const log = await PartitionLog.open(join(this.dataDir, partitionDirName(topic, partition)), {
      config: { ...this.defaults, ...config },
      logger: this.logger?.child({ topic, partition }),
      clock: this.clock,
      initialOffset,
    });
    this.logs.set(key(topic, partition), log);
    return log;
  }

  /** Every open partition as [topic, partition, log]. */
  *entries(): Generator<[string, number, PartitionLog]> {
    for (const [k, log] of this.logs) {
      const [topic, partition] = k.split('\u0000') as [string, string];
      yield [topic, Number(partition), log];
    }
  }

  /** Closes the partition's log and deletes its data. */
  async delete(topic: string, partition: number): Promise<void> {
    const log = this.get(topic, partition);
    if (log) {
      this.logs.delete(key(topic, partition));
      await log.delete();
    } else {
      await rm(join(this.dataDir, partitionDirName(topic, partition)), { recursive: true, force: true });
    }
  }

  /**
   * Where compaction may work up to, per partition: the broker sets this to the high watermark, so only
   * committed records decide which values survive. Without it, compaction never runs.
   */
  cleanableOffset: ((topic: string, partition: number) => number | undefined) | undefined;

  /** Runs retention, and compaction on compacted topics, on every partition once. */
  async runRetention(): Promise<number> {
    if (this.retentionRunning) return 0;
    this.retentionRunning = true;
    let deleted = 0;
    try {
      for (const [topic, partition, log] of this.entries()) {
        try {
          deleted += await log.deleteRetainedSegments();
        } catch (err) {
          this.logger?.error({ err, topic, partition }, 'retention failed');
        }
        const cleanable = log.currentConfig.cleanupPolicy.startsWith('compact')
          ? this.cleanableOffset?.(topic, partition)
          : undefined;
        if (cleanable !== undefined) {
          try {
            await log.compact(cleanable);
          } catch (err) {
            this.logger?.error({ err, topic, partition }, 'compaction failed');
          }
        }
      }
    } finally {
      this.retentionRunning = false;
    }
    return deleted;
  }

  /** Starts the background retention task (every retention.check.interval.ms). */
  startRetention(): void {
    if (this.retentionTimer || this.closed) return;
    this.retentionTimer = setInterval(() => {
      void this.runRetention();
    }, this.defaults.retentionCheckIntervalMs);
    this.retentionTimer.unref();
  }

  /**
   * Flushes and closes every log, then writes the clean-shutdown marker. With `clean: false` (simulated
   * crashes in tests) the marker is not written, so the next open runs recovery.
   */
  async close(options: { clean?: boolean } = {}): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.retentionTimer) clearInterval(this.retentionTimer);
    for (const log of this.logs.values()) await log.close();
    this.logs.clear();
    if (options.clean === false) return;
    const marker = await open(join(this.dataDir, CLEAN_SHUTDOWN_FILE), 'w');
    await marker.sync();
    await marker.close();
  }
}
