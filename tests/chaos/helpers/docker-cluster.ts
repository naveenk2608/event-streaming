import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { BrokerConnection } from '@tributary/client';
import { waitFor } from '@tributary/common';
import {
  ApiKey,
  decodeJson,
  encodeJson,
  metadataResponseSchema,
  type MetadataResponse,
} from '@tributary/protocol';

const execFileAsync = promisify(execFile);
const COMPOSE_FILE = fileURLToPath(new URL('../../../docker/docker-compose.yml', import.meta.url));

/** Broker N listens on 909N (docs/PLAN.md, "Architecture"). */
export const brokerPort = (id: number): number => 9090 + id;

export interface LogLine {
  msg?: string;
  level?: number;
  [key: string]: unknown;
}

/**
 * A 3-broker cluster in Docker Compose for chaos tests (ADR 0003). Brokers are real processes in their
 * own containers, so `docker kill` is a crash and `docker pause` freezes a broker the way a long GC pause
 * or a sleeping laptop would. Linux CI runs these; they work on Docker Desktop too.
 */
export class DockerCluster {
  constructor(
    readonly project = 'trib-chaos',
    private readonly env: Record<string, string> = {},
  ) {}

  get bootstrap(): string {
    return [1, 2, 3].map((id) => `127.0.0.1:${brokerPort(id)}`).join(',');
  }

  private async run(cmd: string, args: string[], timeoutMs = 120_000): Promise<string> {
    const { stdout } = await execFileAsync(cmd, args, {
      timeout: timeoutMs,
      maxBuffer: 64 * 1024 * 1024,
      env: {
        ...process.env,
        // Keep the chaos stack's databases off the ports a dev stack may already use.
        TRIB_PG_PUBLISH_PORT: '15432',
        TRIB_REDIS_PUBLISH_PORT: '16379',
        ...this.env,
      },
    });
    return stdout;
  }

  compose(args: string[], timeoutMs?: number): Promise<string> {
    return this.run(
      'docker',
      ['compose', '-p', this.project, '-f', COMPOSE_FILE, '--profile', 'cluster', ...args],
      timeoutMs,
    );
  }

  /** Builds the broker image and starts a fresh cluster (old volumes removed). */
  async up(): Promise<void> {
    await this.down();
    await this.compose(['build'], 900_000);
    await this.compose(['up', '-d', '--wait'], 300_000);
  }

  async down(): Promise<void> {
    await this.compose(['down', '-v', '--remove-orphans'], 180_000);
  }

  async containerId(service: string): Promise<string> {
    const id = (await this.compose(['ps', '-a', '-q', service])).trim();
    if (!id) throw new Error(`No container for ${service}`);
    return id;
  }

  async pause(service: string): Promise<void> {
    await this.run('docker', ['pause', await this.containerId(service)]);
  }

  async unpause(service: string): Promise<void> {
    await this.run('docker', ['unpause', await this.containerId(service)]);
  }

  /** SIGKILL the broker process: no clean shutdown, no lease release. */
  async kill(service: string): Promise<void> {
    await this.run('docker', ['kill', '--signal', 'KILL', await this.containerId(service)]);
  }

  async start(service: string): Promise<void> {
    await this.compose(['start', service]);
  }

  async logs(service: string): Promise<LogLine[]> {
    const out = await this.compose(['logs', '--no-color', '--no-log-prefix', service]);
    return out
      .split('\n')
      .filter((l) => l.startsWith('{'))
      .flatMap((l) => {
        try {
          return [JSON.parse(l) as LogLine];
        } catch {
          return [];
        }
      });
  }

  /** Metadata straight from one broker, with a short timeout (a paused broker never answers). */
  async metadataFrom(brokerId: number, timeoutMs = 2_000): Promise<MetadataResponse | undefined> {
    let conn: BrokerConnection | undefined;
    try {
      conn = await BrokerConnection.connect({
        host: '127.0.0.1',
        port: brokerPort(brokerId),
        clientId: 'chaos-probe',
        connectTimeoutMs: timeoutMs,
      });
      const body = await conn.request(ApiKey.Metadata, encodeJson({ topics: null }), { timeoutMs });
      return decodeJson(metadataResponseSchema, body, 'Metadata response');
    } catch {
      return undefined;
    } finally {
      conn?.close();
    }
  }

  /**
   * Waits until every broker answers and all of them agree on one controller (same epoch) and on three
   * live brokers, which only happens once the controller has seen everyone and pushed its metadata.
   */
  async waitForCluster(timeoutMs = 120_000): Promise<MetadataResponse> {
    return waitFor(
      async () => {
        const metas = await Promise.all([1, 2, 3].map((id) => this.metadataFrom(id)));
        if (metas.some((m) => !m || m.brokers.length !== 3 || m.controllerId < 0)) return undefined;
        const controllers = new Set(metas.map((m) => `${m!.controllerId}/${m!.controllerEpoch}`));
        return controllers.size === 1 ? metas[0] : undefined;
      },
      { timeoutMs, intervalMs: 250, message: 'three brokers agreeing on one controller' },
    );
  }
}
