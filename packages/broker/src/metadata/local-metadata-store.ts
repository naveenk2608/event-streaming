import { randomUUID } from 'node:crypto';
import { open, readFile, rename } from 'node:fs/promises';
import { join } from 'node:path';
import type { TopicConfig } from '../topic-config.js';

/** Phase 2 keeps topic metadata in the broker's own data directory; Phase 3 moves it to PostgreSQL. */
export const LOCAL_METADATA_FILE = '__metadata.json';

export interface StoredTopic {
  name: string;
  topicId: string;
  partitionCount: number;
  replicationFactor: number;
  config: TopicConfig;
}

interface FileShape {
  version: 1;
  topics: StoredTopic[];
}

/** Topics for a single broker, persisted atomically as JSON. */
export class LocalMetadataStore {
  private constructor(
    private readonly path: string,
    private readonly topicMap: Map<string, StoredTopic>,
  ) {}

  static async open(dataDir: string): Promise<LocalMetadataStore> {
    const path = join(dataDir, LOCAL_METADATA_FILE);
    let topics: StoredTopic[] = [];
    try {
      const parsed = JSON.parse(await readFile(path, 'utf8')) as FileShape;
      topics = parsed.topics;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    }
    return new LocalMetadataStore(path, new Map(topics.map((t) => [t.name, t])));
  }

  topics(): StoredTopic[] {
    return [...this.topicMap.values()];
  }

  get(name: string): StoredTopic | undefined {
    return this.topicMap.get(name);
  }

  async create(topic: Omit<StoredTopic, 'topicId'>): Promise<StoredTopic> {
    if (this.topicMap.has(topic.name)) throw new Error(`Topic ${topic.name} already exists`);
    const stored = { ...topic, topicId: randomUUID() };
    this.topicMap.set(topic.name, stored);
    await this.persist();
    return stored;
  }

  async delete(name: string): Promise<boolean> {
    const existed = this.topicMap.delete(name);
    if (existed) await this.persist();
    return existed;
  }

  private async persist(): Promise<void> {
    const body: FileShape = { version: 1, topics: this.topics() };
    const tmp = `${this.path}.tmp`;
    const handle = await open(tmp, 'w');
    try {
      await handle.writeFile(JSON.stringify(body, null, 2), 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tmp, this.path);
  }
}
