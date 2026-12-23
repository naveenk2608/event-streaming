# Demo: killing a broker during a live load

Recorded with `npm run demo:failover -- --record` on 2026-12-23, Node v22.24.0. Three brokers run in one process with the producer and the verifier; the killed broker gets no clean shutdown, so its lease and heartbeat expire on their own.

```text
[  0.5 s] 3 brokers up, controller is broker 1; topic demo: p0→2 p1→3 p2→1 p3→2 p4→3 p5→1
[  0.5 s] producing numbered records on 12 keys with acks=all
[  1.5 s] acked   1042 (+1042/s)
[  2.5 s] acked   2226 (+1184/s)
[  3.5 s] acked   3407 (+1181/s)
[  3.5 s] killing broker 2 (leader of p0) with no clean shutdown
[  4.5 s] acked   3407 (+0/s)
[  5.5 s] acked   3822 (+415/s)
[  6.5 s] acked   5006 (+1184/s)
[  7.5 s] acked   6292 (+1286/s)
[  8.5 s] acked   7672 (+1380/s)
[  9.5 s] acked   9014 (+1342/s)
[  9.5 s] leaders now: p0→3 p1→3 p2→1 p3→3 p4→3 p5→1
[  9.5 s] restarting broker 2
[ 10.5 s] acked  10117 (+1103/s)
[ 11.5 s] acked  11220 (+1103/s)
[ 12.5 s] acked  12347 (+1127/s)
[ 13.5 s] acked  13521 (+1174/s)
[ 14.5 s] acked  14669 (+1148/s)
[ 14.5 s] leaders now: p0→3 p1→3 p2→1 p3→3 p4→3 p5→1
[ 14.6 s] verifier: 14681 acknowledged, 0 sends failed, 14681 records in the log, 0 duplicates
[ 14.6 s] lost acknowledged records: 0, out of order: 0, seen then vanished: 0
```
