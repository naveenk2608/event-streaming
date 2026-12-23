// Demo traffic for the single-container deployment (docker/Dockerfile.render): creates an `orders`
// topic, produces about two records a second, and runs an `order-processor` consumer group that reads
// a little slower than that in bursts, so the dashboard shows offsets moving and some consumer lag.
import { AdminClient, ClusterClient, Consumer, Producer } from '@tributary/client';

const bootstrap = process.env.TRIB_BOOTSTRAP ?? '127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093';
const topic = process.env.TRIB_DEMO_TOPIC ?? 'orders';
const group = process.env.TRIB_DEMO_GROUP ?? 'order-processor';
const produceEveryMs = Number(process.env.TRIB_DEMO_PRODUCE_MS ?? 500);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const log = (msg, extra = {}) =>
  console.log(JSON.stringify({ time: new Date().toISOString(), name: 'demo-traffic', msg, ...extra }));

async function ensureTopic() {
  for (let attempt = 1; ; attempt++) {
    const client = new ClusterClient({ bootstrap, clientId: 'demo-admin' });
    try {
      const admin = new AdminClient(client);
      const existing = await admin.describeTopics();
      if (!existing.some((t) => t.name === topic && t.errorCode === 0)) {
        await admin.createTopic({ name: topic, partitions: 3, replicationFactor: 3 });
        log('created topic', { topic });
      }
      return;
    } catch (err) {
      if (attempt % 10 === 1) log('cluster not ready yet', { attempt, error: String(err) });
      await sleep(2_000);
    } finally {
      await client.close?.();
    }
  }
}

const items = ['coffee', 'bagel', 'tea', 'muffin', 'juice', 'sandwich'];

async function produceForever() {
  const producer = new Producer(new ClusterClient({ bootstrap, clientId: 'demo-producer' }), { acks: 'all' });
  let n = 0;
  for (;;) {
    const order = { id: ++n, item: items[n % items.length], qty: 1 + (n % 3), at: new Date().toISOString() };
    try {
      await producer.send({ topic, key: `customer-${n % 20}`, value: JSON.stringify(order) });
    } catch (err) {
      log('produce failed', { error: String(err) });
      await sleep(2_000);
    }
    await sleep(produceEveryMs);
  }
}

async function consumeForever() {
  const consumer = new Consumer(new ClusterClient({ bootstrap, clientId: 'demo-consumer' }), {
    autoOffsetReset: 'earliest',
  });
  consumer.subscribe([topic], { groupId: group });
  for (;;) {
    try {
      await consumer.poll(500);
    } catch (err) {
      log('consume failed', { error: String(err) });
      await sleep(2_000);
    }
    // Read in bursts so the group falls a little behind between them.
    await sleep(3_000);
  }
}

await ensureTopic();
log('demo traffic running', { topic, group });
await Promise.all([produceForever(), consumeForever()]);
