import type pg from 'pg';
import type { BrokerInfo } from '@tributary/protocol';
import type { TopicConfig } from './topic-config.js';

/** A controller transaction found a newer controller epoch in PostgreSQL: this controller is stale. */
export class StaleControllerEpochError extends Error {
  constructor(
    readonly ownEpoch: number,
    readonly currentEpoch: number,
  ) {
    super(`Controller epoch ${ownEpoch} is stale; PostgreSQL has ${currentEpoch}`);
    this.name = 'StaleControllerEpochError';
  }
}

export interface TopicRow {
  name: string;
  topicId: string;
  partitionCount: number;
  replicationFactor: number;
  config: TopicConfig;
}

export interface PartitionRow {
  topic: string;
  partition: number;
  /** Preferred leader first. */
  replicas: number[];
  /** −1 while offline. */
  leader: number;
  leaderEpoch: number;
  isr: number[];
  partitionEpoch: number;
}

export interface ClusterState {
  topics: TopicRow[];
  partitions: PartitionRow[];
}

type Queryable = pg.Pool | pg.PoolClient;

/** Durable cluster metadata in PostgreSQL (docs/PLAN.md, "Schema"). */
export class MetadataStore {
  constructor(readonly pool: pg.Pool) {}

  async registerBroker(brokerId: number, host: string, port: number): Promise<void> {
    await this.pool.query(
      `INSERT INTO brokers (broker_id, host, port) VALUES ($1, $2, $3)
       ON CONFLICT (broker_id) DO UPDATE SET host = EXCLUDED.host, port = EXCLUDED.port, registered_at = now()`,
      [brokerId, host, port],
    );
  }

  async listBrokers(): Promise<BrokerInfo[]> {
    const res = await this.pool.query<{ broker_id: number; host: string; port: number }>(
      'SELECT broker_id, host, port FROM brokers ORDER BY broker_id',
    );
    return res.rows.map((r) => ({ brokerId: r.broker_id, host: r.host, port: r.port }));
  }

  async controllerEpoch(): Promise<number> {
    const res = await this.pool.query<{ controller_epoch: string }>(
      'SELECT controller_epoch FROM cluster WHERE id = 1',
    );
    return Number(res.rows[0]?.controller_epoch ?? 0);
  }

  /** Called by a broker that just won the lease: returns its new, unique controller epoch. */
  async bumpControllerEpoch(): Promise<number> {
    const res = await this.pool.query<{ controller_epoch: string }>(
      'UPDATE cluster SET controller_epoch = controller_epoch + 1 WHERE id = 1 RETURNING controller_epoch',
    );
    return Number(res.rows[0]?.controller_epoch);
  }

  /**
   * Runs `fn` in a transaction that first locks the cluster row and aborts unless controller_epoch still
   * equals `epoch`. A paused old controller that wakes up therefore cannot change anything.
   */
  async withControllerEpoch<T>(epoch: number, fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const res = await client.query<{ controller_epoch: string }>(
        'SELECT controller_epoch FROM cluster WHERE id = 1 FOR UPDATE',
      );
      const current = Number(res.rows[0]?.controller_epoch);
      if (current !== epoch) throw new StaleControllerEpochError(epoch, current);
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  async loadState(db: Queryable = this.pool): Promise<ClusterState> {
    const topics = await db.query<{
      name: string;
      topic_id: string;
      partition_count: number;
      replication_factor: number;
      config: TopicConfig;
    }>('SELECT name, topic_id, partition_count, replication_factor, config FROM topics ORDER BY name');
    const partitions = await db.query<{
      topic: string;
      partition: number;
      replicas: number[];
      leader: number | null;
      leader_epoch: number;
      isr: number[];
      partition_epoch: number;
    }>(
      'SELECT topic, partition, replicas, leader, leader_epoch, isr, partition_epoch FROM partitions ORDER BY topic, partition',
    );
    return {
      topics: topics.rows.map((r) => ({
        name: r.name,
        topicId: r.topic_id,
        partitionCount: r.partition_count,
        replicationFactor: r.replication_factor,
        config: r.config,
      })),
      partitions: partitions.rows.map((r) => ({
        topic: r.topic,
        partition: r.partition,
        replicas: r.replicas,
        leader: r.leader ?? -1,
        leaderEpoch: r.leader_epoch,
        isr: r.isr,
        partitionEpoch: r.partition_epoch,
      })),
    };
  }

  async insertTopic(client: pg.PoolClient, topic: TopicRow, partitions: PartitionRow[]): Promise<void> {
    await client.query(
      `INSERT INTO topics (name, topic_id, partition_count, replication_factor, config) VALUES ($1, $2, $3, $4, $5)`,
      [
        topic.name,
        topic.topicId,
        topic.partitionCount,
        topic.replicationFactor,
        JSON.stringify(topic.config),
      ],
    );
    for (const p of partitions) {
      await client.query(
        `INSERT INTO partitions (topic, partition, replicas, leader, leader_epoch, isr, partition_epoch)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [
          p.topic,
          p.partition,
          p.replicas,
          p.leader < 0 ? null : p.leader,
          p.leaderEpoch,
          p.isr,
          p.partitionEpoch,
        ],
      );
    }
  }

  async deleteTopic(client: pg.PoolClient, name: string): Promise<boolean> {
    const res = await client.query('DELETE FROM topics WHERE name = $1', [name]);
    await client.query('DELETE FROM consumer_offsets WHERE topic = $1', [name]);
    return (res.rowCount ?? 0) > 0;
  }

  /**
   * Writes a partition's new leader/ISR state, but only if its partition epoch is still `expectedEpoch`.
   * Returns false when someone else changed it first.
   */
  async updatePartition(client: pg.PoolClient, row: PartitionRow, expectedEpoch: number): Promise<boolean> {
    const res = await client.query(
      `UPDATE partitions SET leader = $3, leader_epoch = $4, isr = $5, partition_epoch = $6
       WHERE topic = $1 AND partition = $2 AND partition_epoch = $7`,
      [
        row.topic,
        row.partition,
        row.leader < 0 ? null : row.leader,
        row.leaderEpoch,
        row.isr,
        row.partitionEpoch,
        expectedEpoch,
      ],
    );
    return (res.rowCount ?? 0) === 1;
  }

  /** Upserts committed offsets (the next offset to read) for a group. */
  async commitOffsets(
    client: pg.PoolClient,
    groupId: string,
    offsets: readonly { topic: string; partition: number; offset: number; metadata: string | null }[],
  ): Promise<void> {
    for (const o of offsets) {
      await client.query(
        `INSERT INTO consumer_offsets (group_id, topic, partition, committed, metadata, committed_at)
         VALUES ($1, $2, $3, $4, $5, now())
         ON CONFLICT (group_id, topic, partition)
         DO UPDATE SET committed = EXCLUDED.committed, metadata = EXCLUDED.metadata, committed_at = now()`,
        [groupId, o.topic, o.partition, o.offset, o.metadata],
      );
    }
  }

  /** Committed offsets of a group: every partition, or just the ones asked for. */
  async fetchOffsets(
    groupId: string,
    partitions: readonly { topic: string; partition: number }[] | null,
  ): Promise<{ topic: string; partition: number; offset: number; metadata: string | null }[]> {
    const res = await this.pool.query<{
      topic: string;
      partition: number;
      committed: string;
      metadata: string | null;
    }>(
      'SELECT topic, partition, committed, metadata FROM consumer_offsets WHERE group_id = $1 ORDER BY topic, partition',
      [groupId],
    );
    const rows = res.rows.map((r) => ({
      topic: r.topic,
      partition: r.partition,
      offset: Number(r.committed),
      metadata: r.metadata,
    }));
    if (partitions === null) return rows;
    return partitions.map(
      (p) =>
        rows.find((r) => r.topic === p.topic && r.partition === p.partition) ?? {
          topic: p.topic,
          partition: p.partition,
          offset: -1,
          metadata: null,
        },
    );
  }

  /** The next idempotent-producer id. Sequences never repeat, so no epoch fence is needed. */
  async nextProducerId(): Promise<number> {
    const res = await this.pool.query<{ id: string }>("SELECT nextval('producer_id_seq') AS id");
    return Number(res.rows[0]?.id);
  }

  /** Every group that has committed an offset. */
  async listGroups(): Promise<string[]> {
    const res = await this.pool.query<{ group_id: string }>(
      'SELECT DISTINCT group_id FROM consumer_offsets ORDER BY group_id',
    );
    return res.rows.map((r) => r.group_id);
  }
}
