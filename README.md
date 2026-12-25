# Tributary

Tributary is a Kafka-style event streaming platform written in TypeScript: partitioned logs on disk, leader and follower replication with an in-sync replica set, a controller that runs either on a Redis lease with PostgreSQL or on its own Raft quorum, consumer groups, batching idempotent producers, log compaction, a CLI and a live dashboard.

## Quick start

Prerequisites: Docker Desktop or Docker Engine, Node.js 22, and npm.

```bash
npm ci
npm run demo:cluster
```

That command starts the three-broker cluster, PostgreSQL, Redis, Prometheus and Grafana, waits for services, and applies database migrations.

Open:

- Dashboard: http://127.0.0.1:5173
- Grafana: http://127.0.0.1:3000
- Prometheus: http://127.0.0.1:9090
- Admin API: http://127.0.0.1:8080/health
- Broker metrics: http://127.0.0.1:9401/metrics, http://127.0.0.1:9402/metrics, http://127.0.0.1:9403/metrics

The dashboard shows:

- **Cluster overview:** brokers, the controller, under-replicated and offline partitions, and a replica map with one row per partition and one column per broker. Topics can be created here.
- **Topic detail:** leader, replicas, in-sync replicas, offsets and records per second for each partition, the topic's config, and a delete button that asks twice.
- **Consumer groups:** members, their assignment, and lag per partition with a line of recent total lag.
- **Message browser:** reads any partition from any offset and decodes JSON and text. It can send a test record, and its position is in the URL, so a view can be bookmarked.

Stop a broker (`docker stop tributary-broker-2-1`) and it shows as down on the dashboard and in Grafana within seconds, with its partitions under-replicated; start it again and both clear. This works in Raft mode too, where the admin API has no PostgreSQL to read.

Stop and remove the demo stack:

```bash
npm run demo:cluster:down
```

## Failover demo

`npm run demo:failover` kills a broker during a live `acks=all` load, restarts it, and has the chaos verifier check that nothing acknowledged was lost. It needs only PostgreSQL and Redis (`docker compose -f docker/docker-compose.yml up -d --wait postgres redis`). A recorded run is in [docs/demo/failover.md](./docs/demo/failover.md).

## Architecture

```mermaid
flowchart LR
  Producers --> Brokers
  Consumers --> Brokers
  Brokers --> PostgreSQL
  Brokers --> Redis
  Prometheus --> Brokers
  Grafana --> Prometheus
  AdminAPI --> Brokers
  Dashboard --> AdminAPI
```

The brokers hold the partition logs and replicate them. PostgreSQL keeps cluster metadata and committed consumer offsets, and Redis holds the controller lease and broker heartbeats (Raft mode needs neither). Prometheus scrapes the brokers and Grafana graphs availability and replication health. The dashboard reads everything through the Fastify admin API.

## Raft controller mode

By default, one broker at a time holds a controller lease in Redis and writes metadata to PostgreSQL. In Raft mode the brokers need neither. The controller voters replicate every metadata change, committed offset and producer-id allocation through an embedded Raft log, and the quorum leader acts as the controller (Phase 9, [ADR 0006](./docs/decisions/0006-raft-controller-quorum.md)). Give every broker the same voter list:

```bash
TRIB_CONTROLLER_MODE=raft \
TRIB_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9091,2@127.0.0.1:9092,3@127.0.0.1:9093 \
TRIB_BROKER_ID=1 TRIB_PORT=9091 TRIB_DATA_DIR=./data/broker-1 \
node packages/broker/dist/bin/broker.js
```

With Docker Compose, start the cluster with `TRIB_CONTROLLER_MODE=raft TRIB_ADMIN_USE_STORES=false`. Quorum timings are under `TRIB_RAFT__*` (for example `TRIB_RAFT__ELECTION_MIN_MS`). Three voters survive the loss of one. A broker cannot switch modes once it has data, because each mode keeps metadata in a different place.

## Common commands

```bash
npm run build
npm run typecheck
npm run lint
npm test
npm run test:integration
npm run test:integration:raft
npm run test:chaos
npm run test:dashboard
npm run bench
npm run bench:e2e
npm run demo:failover
```

Benchmark baselines are in [bench/results.md](./bench/results.md) and [bench/e2e-results.md](./bench/e2e-results.md), and the profiling pass is in [docs/profiling.md](./docs/profiling.md).

Create or inspect cluster state with the CLI:

```bash
npm run trib -- topics
npm run trib -- topics create orders --partitions 3 --replication-factor 3
npm run trib -- produce orders --partition 0 --value hello
npm run trib -- consume orders --partition 0 --from earliest --max-messages 10
npm run trib -- brokers
```

`trib topics describe` prints each topic's config, and `trib brokers` lists every registered broker as controller, up or down.
