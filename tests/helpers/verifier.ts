import { delay, waitFor } from '@tributary/common';
import { AdminClient, ClusterClient, Consumer, Producer, type ConsumerRecord } from '@tributary/client';

/** A small seeded PRNG (mulberry32), so a failing chaos run can be replayed exactly. */
export function seededRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export interface VerifierOptions {
  /** Bootstrap list for the clients. */
  bootstrap: string;
  topic: string;
  partitions: number;
  /** Keys written concurrently, each with one record in flight. Default 12. */
  keys?: number;
  /** delivery.timeout.ms for the producer. Default 30 000. */
  deliveryTimeoutMs?: number;
}

export interface VerifierReport {
  acked: number;
  failed: number;
  observed: number;
  finalRecords: number;
  duplicates: number;
  lost: string[];
  outOfOrder: string[];
  vanished: string[];
}

interface Observation {
  partition: number;
  offset: number;
  value: string;
}

/**
 * The chaos verifier (docs/PLAN.md, "Chaos tests"): produces numbered records per key with acks=all while
 * chaos happens, watches with a consumer, then consumes everything and checks three things: every
 * acknowledged record is present, per-key order holds, and no consumer saw a record that later vanished.
 */
export class ChaosVerifier {
  private readonly acked = new Map<string, number[]>();
  private failed = 0;
  private readonly observations: Observation[] = [];
  private stopping = false;
  private writers: Promise<void>[] = [];
  private observer: Promise<void> | undefined;
  private readonly producerClient: ClusterClient;
  private readonly observerClient: ClusterClient;

  constructor(private readonly options: VerifierOptions) {
    const common = { bootstrap: options.bootstrap, metadataTimeoutMs: 1_000, requestTimeoutMs: 5_000 };
    this.producerClient = new ClusterClient({ ...common, clientId: 'verifier-producer' });
    this.observerClient = new ClusterClient({ ...common, clientId: 'verifier-observer' });
  }

  get ackedCount(): number {
    let n = 0;
    for (const list of this.acked.values()) n += list.length;
    return n;
  }

  /** Starts one writer per key and the observing consumer. */
  start(): void {
    const producer = new Producer(this.producerClient, {
      acks: 'all',
      timeoutMs: 5_000,
      deliveryTimeoutMs: this.options.deliveryTimeoutMs ?? 30_000,
    });
    for (let k = 0; k < (this.options.keys ?? 12); k++) {
      const key = `key-${k}`;
      this.acked.set(key, []);
      this.writers.push(
        (async () => {
          for (let seq = 0; !this.stopping; seq++) {
            try {
              await producer.send({ topic: this.options.topic, key, value: `${key}:${seq}` });
              this.acked.get(key)!.push(seq);
            } catch {
              this.failed += 1;
            }
          }
        })(),
      );
    }
    const consumer = new Consumer(this.observerClient, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 200 });
    consumer.assign(
      Array.from({ length: this.options.partitions }, (_, partition) => ({
        topic: this.options.topic,
        partition,
      })),
    );
    this.observer = (async () => {
      while (!this.stopping) {
        try {
          for (const r of await consumer.poll(200)) {
            this.observations.push({ partition: r.partition, offset: r.offset, value: r.value!.toString() });
          }
        } catch {
          await delay(100);
        }
      }
    })();
  }

  /** Waits until at least `count` records are acknowledged. */
  async waitForAcks(count: number, timeoutMs = 30_000): Promise<void> {
    await waitFor(() => this.ackedCount >= count, { timeoutMs, message: `${count} acknowledged records` });
  }

  async stop(): Promise<void> {
    this.stopping = true;
    await Promise.all(this.writers);
    await this.observer;
    await this.producerClient.close();
    await this.observerClient.close();
  }

  /** Consumes every partition up to its high watermark and checks the three properties. */
  async verify(bootstrap = this.options.bootstrap, timeoutMs = 60_000): Promise<VerifierReport> {
    const client = new ClusterClient({ bootstrap, metadataTimeoutMs: 1_000, clientId: 'verifier-check' });
    try {
      const admin = new AdminClient(client);
      const ends = new Map<number, number>();
      for (let p = 0; p < this.options.partitions; p++) {
        // Wrapped, because an empty partition's high watermark is 0, which waitFor would keep waiting on.
        const { end } = await waitFor(
          async () => ({ end: await admin.listOffset(this.options.topic, p, 'latest') }),
          { timeoutMs },
        );
        ends.set(p, end);
      }
      const consumer = new Consumer(client, { autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
      consumer.assign([...ends.keys()].map((partition) => ({ topic: this.options.topic, partition })));
      const records: ConsumerRecord[] = [];
      await waitFor(
        async () => {
          records.push(...(await consumer.poll(100)));
          return [...ends].every(([p, end]) => (consumer.position(this.options.topic, p) ?? 0) >= end);
        },
        { timeoutMs, message: 'reading every partition to its high watermark' },
      );
      return this.check(records);
    } finally {
      await client.close();
    }
  }

  private check(records: ConsumerRecord[]): VerifierReport {
    const byOffset = new Map<string, string>();
    const perKey = new Map<string, number[]>();
    for (const r of records) {
      const value = r.value!.toString();
      byOffset.set(`${r.partition}@${r.offset}`, value);
      const [key, seq] = value.split(':') as [string, string];
      perKey.set(key, [...(perKey.get(key) ?? []), Number(seq)]);
    }
    const lost: string[] = [];
    const outOfOrder: string[] = [];
    let duplicates = 0;
    for (const [key, seqs] of perKey) {
      const deduped: number[] = [];
      for (const s of seqs) {
        if (deduped[deduped.length - 1] === s) duplicates += 1;
        else deduped.push(s);
      }
      for (let i = 1; i < deduped.length; i++) {
        if (deduped[i]! <= deduped[i - 1]!) outOfOrder.push(`${key}: ${deduped[i - 1]} then ${deduped[i]}`);
      }
    }
    for (const [key, seqs] of this.acked) {
      const present = new Set(perKey.get(key) ?? []);
      for (const s of seqs) if (!present.has(s)) lost.push(`${key}:${s}`);
    }
    const vanished = this.observations
      .filter((o) => byOffset.get(`${o.partition}@${o.offset}`) !== o.value)
      .map((o) => `${o.value} at ${o.partition}@${o.offset}`);
    return {
      acked: this.ackedCount,
      failed: this.failed,
      observed: this.observations.length,
      finalRecords: records.length,
      duplicates,
      lost,
      outOfOrder,
      vanished,
    };
  }
}
