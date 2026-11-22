# 0003: Chaos tests run brokers in containers and freeze them with `docker pause`

- Date: 2026-11-23
- Status: Accepted

## Context

PLAN.md's chaos tests run brokers as child processes and freeze them with SIGSTOP to mimic a long GC pause. Development happens on Windows, which has no SIGSTOP. The user asked for pause tests to use `docker pause` inside containers and to run in GitHub Actions on Linux.

A Compose cluster also needs addresses that work both from the host (tests, CLI) and between brokers. Each broker advertises a single address.

## Decision

- Chaos tests start the 3-broker cluster from `docker/docker-compose.yml` (profile `cluster`) and act on real broker processes. `docker kill --signal KILL` is a crash, `docker pause` freezes a broker (the cgroup freezer, the container equivalent of SIGSTOP), and `docker unpause` resumes it. The harness is `tests/chaos/helpers/docker-cluster.ts`.
- The chaos suite runs in the GitHub Actions `chaos` job on Linux, nightly and on demand (`workflow_dispatch`). It also works on Docker Desktop.
- Broker containers share one network namespace (a `netns` service that publishes 9091-9093 and 9401-9403). Broker N listens on 909N and advertises `127.0.0.1:909N`, and that one address works from the host and from the other brokers.
- To pause a controller in the middle of an action deterministically, a test-only broker setting (`TRIB_TEST_PAUSE_ACTION`, `TRIB_TEST_PAUSE_MS`) makes the controller log "test pause point reached" just after its lease check and wait. The test then freezes it there with `docker pause`. The setting is off by default.
- Deterministic in-process tests (`tests/integration/cluster.test.ts`) also cover the same fencing paths with a fault-injection hook, so a normal CI run proves them on every push.

## Consequences

- Chaos tests need Docker and build the broker image (`docker/Dockerfile`). They do not run in the per-push CI jobs, only in the nightly and on-demand job.
- Network-fault tests through Toxiproxy (Phase 6 and 8) will place Toxiproxy in the same shared namespace and route broker traffic through its ports.
