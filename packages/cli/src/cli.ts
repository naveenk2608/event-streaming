import { createInterface } from 'node:readline';
import type { Readable, Writable } from 'node:stream';
import { Command, CommanderError, InvalidArgumentError, Option } from 'commander';
import { createLogger } from '@tributary/common';
import {
  AdminClient,
  ClusterClient,
  Consumer,
  Producer,
  type ConsumerRecord,
  type TopicPartition,
} from '@tributary/client';
import { errorCodeName, ErrorCode } from '@tributary/protocol';

export interface CliIo {
  stdout: Writable;
  stderr: Writable;
  stdin?: Readable;
  env?: NodeJS.ProcessEnv;
}

const DEFAULT_BOOTSTRAP = 'localhost:9091';

function parseKeyValues(pairs: string[] | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const pair of pairs ?? []) {
    const i = pair.indexOf('=');
    if (i <= 0) throw new Error(`Expected key=value, got "${pair}"`);
    out[pair.slice(0, i)] = pair.slice(i + 1);
  }
  return out;
}

const collect = (value: string, previous: string[] = []): string[] => [...previous, value];

/** Parses a whole number option, so `-p abc` fails here with a clear message instead of at the broker. */
const wholeNumber =
  (min: number) =>
  (value: string): number => {
    const n = Number(value);
    if (!/^-?\d+$/.test(value.trim()) || !Number.isSafeInteger(n) || n < min) {
      throw new InvalidArgumentError(`expected a whole number of at least ${min}, got "${value}"`);
    }
    return n;
  };

function formatRecord(r: ConsumerRecord, format: string): string {
  if (format === 'json') {
    return JSON.stringify({
      partition: r.partition,
      offset: r.offset,
      timestamp: r.timestamp,
      key: r.key?.toString('utf8') ?? null,
      value: r.value?.toString('utf8') ?? null,
      headers: Object.fromEntries(r.headers.map((h) => [h.key, h.value?.toString('utf8') ?? null])),
    });
  }
  if (format === 'value') return r.value?.toString('utf8') ?? '';
  return `${r.partition}\t${r.offset}\t${r.key?.toString('utf8') ?? ''}\t${r.value?.toString('utf8') ?? ''}`;
}

/**
 * Runs the `trib` command with the given arguments and streams. Returns the process exit code, so tests
 * can call it in-process.
 */
export async function run(argv: string[], io: CliIo): Promise<number> {
  const env = io.env ?? process.env;
  const out = (line: string): void => {
    io.stdout.write(`${line}\n`);
  };
  const logger = createLogger({ name: 'trib', level: env.TRIB_LOG_LEVEL ?? 'warn' });
  const clients: Array<{ close: () => Promise<void> }> = [];
  const cluster = (opts: { bootstrap: string }): ClusterClient => {
    const c = new ClusterClient({ bootstrap: opts.bootstrap, clientId: 'trib-cli', logger });
    clients.push(c);
    return c;
  };

  const program = new Command('trib')
    .description('Tributary command-line tool')
    .exitOverride()
    .configureOutput({
      writeOut: (s) => io.stdout.write(s),
      writeErr: (s) => io.stderr.write(s),
    })
    .addOption(
      new Option('-b, --bootstrap <servers>', 'comma-separated host:port list').default(
        env.TRIB_BOOTSTRAP ?? DEFAULT_BOOTSTRAP,
      ),
    );

  const topics = program.command('topics').description('create, describe, list and delete topics');

  topics
    .command('create <name>')
    .requiredOption('-p, --partitions <n>', 'number of partitions', wholeNumber(1))
    .option('-r, --replication-factor <n>', 'replicas per partition', wholeNumber(1))
    .option('-c, --config <key=value>', 'topic setting (repeatable)', collect)
    .action(
      async (name: string, opts: { partitions: number; replicationFactor?: number; config?: string[] }) => {
        const admin = new AdminClient(cluster(program.opts()));
        await admin.createTopic({
          name,
          partitions: opts.partitions,
          replicationFactor: opts.replicationFactor,
          config: parseKeyValues(opts.config),
        });
        out(`Created topic ${name} with ${opts.partitions} partition(s)`);
      },
    );

  topics.command('describe <name>').action(async (name: string) => {
    const admin = new AdminClient(cluster(program.opts()));
    const [topic] = await admin.describeTopics([name]);
    if (!topic || topic.errorCode !== ErrorCode.NONE) {
      throw new Error(
        `Topic ${name}: ${errorCodeName(topic?.errorCode ?? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)}`,
      );
    }
    const config = Object.entries(topic.config ?? {});
    out(
      `Topic: ${topic.name}\tPartitions: ${topic.partitions.length}` +
        (config.length > 0 ? `\tConfig: ${config.map(([k, v]) => `${k}=${String(v)}`).join(',')}` : ''),
    );
    for (const p of topic.partitions) {
      out(
        `  Partition: ${p.partition}\tLeader: ${p.leader}\tEpoch: ${p.leaderEpoch}\tReplicas: ${p.replicas.join(',')}\tIsr: ${p.isr.join(',')}`,
      );
    }
  });

  topics.command('list').action(async () => {
    const admin = new AdminClient(cluster(program.opts()));
    for (const t of await admin.describeTopics()) out(t.name);
  });

  topics.command('delete <name>').action(async (name: string) => {
    const admin = new AdminClient(cluster(program.opts()));
    const [result] = await admin.deleteTopics([name]);
    if (!result || result.errorCode !== ErrorCode.NONE) {
      throw new Error(
        `Topic ${name}: ${errorCodeName(result?.errorCode ?? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)}`,
      );
    }
    out(`Deleted topic ${name}`);
  });

  program
    .command('produce <topic>')
    .description('send one record, or one record per stdin line when --value is omitted')
    .option('-k, --key <key>', 'record key')
    .option('-v, --value <value>', 'record value')
    .option('-p, --partition <n>', 'explicit partition', wholeNumber(0))
    .option('-H, --header <key=value>', 'record header (repeatable)', collect)
    .addOption(new Option('-a, --acks <acks>', 'acknowledgements').choices(['0', '1', 'all']).default('all'))
    .action(
      async (
        topic: string,
        opts: { key?: string; value?: string; partition?: number; header?: string[]; acks: string },
      ) => {
        const acks = opts.acks === 'all' ? 'all' : (Number(opts.acks) as 0 | 1);
        const producer = new Producer(cluster(program.opts()), { acks });
        const headers = parseKeyValues(opts.header);
        const send = async (value: string): Promise<void> => {
          const meta = await producer.send({
            topic,
            key: opts.key ?? null,
            value,
            headers,
            partition: opts.partition,
          });
          out(`${meta.topic}-${meta.partition}@${meta.offset}`);
        };
        if (opts.value !== undefined) {
          await send(opts.value);
          return;
        }
        if (!io.stdin) throw new Error('--value is required when there is no stdin');
        for await (const line of createInterface({ input: io.stdin, crlfDelay: Infinity })) {
          if (line.length > 0) await send(line);
        }
      },
    );

  program
    .command('consume <topic>')
    .description('print records from a topic')
    .addOption(
      new Option('--from <position>', 'start position').choices(['earliest', 'latest']).default('latest'),
    )
    .option('-p, --partition <n>', 'only this partition', wholeNumber(0))
    .option('-g, --group <group>', 'consume as a member of this consumer group')
    .option('-n, --max-messages <n>', 'stop after this many records', wholeNumber(1))
    .option('-t, --timeout-ms <ms>', 'stop after this long without new records', wholeNumber(0))
    .addOption(
      new Option('-f, --format <format>', 'output format').choices(['text', 'json', 'value']).default('text'),
    )
    .action(
      async (
        topic: string,
        opts: {
          from: 'earliest' | 'latest';
          partition?: number;
          group?: string;
          maxMessages?: number;
          timeoutMs?: number;
          format: string;
        },
      ) => {
        const c = cluster(program.opts());
        if (opts.group !== undefined && opts.partition !== undefined) {
          throw new Error('--partition cannot be combined with --group (the group assigns partitions)');
        }
        const consumer = new Consumer(c, { autoOffsetReset: opts.from });
        if (opts.group !== undefined) {
          consumer.subscribe([topic], { groupId: opts.group });
        } else {
          const meta = await c.topic(topic);
          const assignment: TopicPartition[] =
            opts.partition !== undefined
              ? [{ topic, partition: opts.partition }]
              : meta.partitions.map((p) => ({ topic, partition: p.partition }));
          consumer.assign(assignment);
        }
        let count = 0;
        let idleSince = Date.now();
        try {
          for (;;) {
            const records = await consumer.poll(500);
            for (const [i, r] of records.entries()) {
              out(formatRecord(r, opts.format));
              count += 1;
              if (opts.maxMessages !== undefined && count >= opts.maxMessages) {
                if (opts.group !== undefined) {
                  // A poll can return more than was printed: rewind each partition to its first unprinted
                  // record, so the commit covers exactly what was printed and the next member starts there.
                  const rewound = new Set<number>();
                  for (const rest of records.slice(i + 1)) {
                    if (rewound.has(rest.partition)) continue;
                    consumer.seek(rest.topic, rest.partition, rest.offset);
                    rewound.add(rest.partition);
                  }
                  await consumer.commitSync();
                }
                return;
              }
            }
            if (records.length > 0) idleSince = Date.now();
            else if (opts.timeoutMs !== undefined && Date.now() - idleSince >= opts.timeoutMs) return;
          }
        } finally {
          await consumer.close();
        }
      },
    );

  program
    .command('brokers')
    .description('every registered broker, whether it is up, and which one is the controller')
    .action(async () => {
      const admin = new AdminClient(cluster(program.opts()));
      const info = await admin.describeCluster();
      const rows = [
        ...info.brokers.map((b) => ({ ...b, state: b.brokerId === info.controllerId ? 'controller' : 'up' })),
        ...info.offlineBrokers.map((b) => ({ ...b, state: 'down' })),
      ].sort((a, b) => a.brokerId - b.brokerId);
      out('ID\tADDRESS\tSTATE');
      for (const b of rows) out(`${b.brokerId}\t${b.host}:${b.port}\t${b.state}`);
      out(`Controller epoch: ${info.controllerEpoch}`);
    });

  const groups = program.command('groups').description('inspect consumer groups');
  groups
    .command('lag <group>')
    .description('committed offset, high watermark and lag per partition')
    .action(async (group: string) => {
      const admin = new AdminClient(cluster(program.opts()));
      const rows = await admin.groupLag(group);
      if (rows.length === 0) {
        out(`Group ${group} has no committed offsets`);
        return;
      }
      out('TOPIC	PARTITION	COMMITTED	HIGH-WATERMARK	LAG');
      for (const r of rows) out(`${r.topic}	${r.partition}	${r.committed}	${r.highWatermark}	${r.lag}`);
      out(`Total lag: ${rows.reduce((n, r) => n + r.lag, 0)}`);
    });

  try {
    await program.parseAsync(argv, { from: 'user' });
    return 0;
  } catch (err) {
    if (err instanceof CommanderError) {
      return err.code === 'commander.helpDisplayed' || err.code === 'commander.version'
        ? 0
        : err.exitCode || 1;
    }
    io.stderr.write(`error: ${(err as Error).message}\n`);
    return 1;
  } finally {
    for (const c of clients) await c.close();
  }
}
