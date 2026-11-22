import { z } from 'zod';
import { envInt } from '@tributary/common';
import { DEFAULT_MAX_FRAME_BYTES } from '@tributary/protocol';
import { logConfigSchema } from '@tributary/storage';

/** Broker settings, loaded from TRIB_* environment variables (see loadConfig) or passed in by tests. */
export const brokerConfigSchema = z.object({
  brokerId: envInt.min(0).default(1),
  /** Address to bind; 0.0.0.0 inside containers. */
  host: z.string().default('127.0.0.1'),
  /** Client port; broker N uses 909N in Docker Compose. 0 picks a random free port. */
  port: envInt.min(0).max(65535).default(9091),
  /** Address clients should use to reach this broker; defaults to host. */
  advertisedHost: z.string().optional(),
  dataDir: z.string().default('./data/broker-1'),
  /** socket.request.max.bytes */
  socketRequestMaxBytes: envInt.positive().default(DEFAULT_MAX_FRAME_BYTES),
  /** Requests read from one connection but not yet answered before the broker stops reading. */
  maxInflightRequestsPerConnection: envInt.positive().default(100),
  /** default.replication.factor */
  defaultReplicationFactor: envInt.positive().default(3),
  /** Defaults for every partition log; topics override them with their own config. */
  log: logConfigSchema.default(logConfigSchema.parse({})),
});

export type BrokerConfig = z.output<typeof brokerConfigSchema>;
export type BrokerConfigInput = z.input<typeof brokerConfigSchema>;
