# Calibration baseline — local

First calibration run, against the null sink. Recorded because the method matters more than the
numbers: the same procedure re-run on AKS produces the figures that go in the report, and this
is what it looks like when it works.

**These numbers are not the answer.** They come from a laptop running the brokers, both
mediators, both sinks and the load generator on the same 12 cores, with RabbitMQ inside a Docker
VM. They establish the shape of the system and prove the harness end to end. They do not
establish what a pod does on AKS against IBM MQ.

## Setup

| | |
|---|---|
| Host | Apple M4 Pro, 12 logical cores |
| Brokers | RabbitMQ 4 and Redis 7, docker-compose |
| Far side | null sink, `PayloadBytes=1500`, `DelayMs=0` |
| Request | MT padded into the 1500-byte tier, unique UETR per request |
| Backplane | Redis pub/sub |
| Method | ramp connection concurrency, 12 s per level, measure end to end from the client |

Concurrency ramp rather than a fixed rate: the ceiling shows up as the point where throughput
stops rising while latency keeps climbing, which is the number we are looking for.

## One instance

| conns | rate/s | p50 ms | p95 ms | p99 ms | max ms | errors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 776 | 1.26 | 1.41 | 1.71 | 6.98 | 0 |
| 2 | 1266 | 1.53 | 1.79 | 2.24 | 16.59 | 0 |
| 4 | 1273 | 3.07 | 3.36 | 4.10 | 12.97 | 0 |
| 8 | 1274 | 6.16 | 6.64 | 8.19 | 16.19 | 0 |
| 16 | 1273 | 12.30 | 14.49 | 16.52 | 21.37 | 0 |
| 32 | 1276 | 24.67 | 26.50 | 31.41 | 40.80 | 0 |
| 64 | 1283 | 49.30 | 52.33 | 61.85 | 76.11 | 0 |
| 128 | 1273 | 99.16 | 105.41 | 119.61 | 130.56 | 0 |
| 192 | 1279 | 147.17 | 161.37 | 182.34 | 190.04 | 0 |
| 256 | 1286 | 195.94 | 208.91 | 239.48 | 251.99 | 0 |

Throughput is flat at roughly **1,275 msg/s** from two connections onward, and latency is
exactly `connections x 0.78 ms` at every level — 256 x 0.78 = 200 ms against a measured 196 ms.

That linearity is the whole story. It is not saturation, where latency curves upward and errors
appear; it is pure queueing behind a stage that serialises. Every additional connection waits
its turn and adds one service time. The system is well behaved right up to 256 concurrent
requests: no errors, no timeouts, no variance blow-up, just a queue.

## Two instances, two sinks

| conns | rate/s | p50 ms | p95 ms | p99 ms | max ms | errors |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 1781 | 4.51 | 6.46 | 7.36 | 11.13 | 0 |
| 16 | 1810 | 8.67 | 13.51 | 15.50 | 19.73 | 0 |
| 32 | 1809 | 17.51 | 28.63 | 31.45 | 46.71 | 0 |
| 64 | 1808 | 34.97 | 51.68 | 58.57 | 68.44 | 0 |

**1,808 msg/s against 1,275 — a factor of 1.42, not 2.** So scaling out helps, and the ceiling
is partly per instance, but something shared saturates as well. On this host that is almost
certainly RabbitMQ in the Docker VM competing with everything else for the same cores. On AKS,
with the broker on its own hosts, the split will be different — which is exactly why this has to
be re-run there.

The run also proves the two claims the architecture rests on. The sinks split the work evenly —
50,152 and 50,151 messages — so competing consumers on the shared capture queue behave. And with
two mediators and two sinks, any sink could capture a reply belonging to either mediator, yet
21,885 requests completed with zero errors. That only works if the Redis completion backplane is
routing every completion to the instance holding the request.

## What this gives us

**A provisional per-pod figure.** Usable capacity is about 1,270 msg/s at p99 ≈ 4 ms, at four
concurrent connections. Past that, throughput does not improve and latency simply queues.

**A provisional threshold.** 60% of 1,270 is roughly **760 msg/s per pod**. Against the 5,000
that was hard-coded before, that is not a tweak — it is a different order of magnitude, and it
came from the design target rather than from a measurement.

**Confirmation of the earlier arithmetic.** The profile peaks at 292 msg/s in Scenario 1 and
around 875 in Scenario 2. Even at 760 per pod, two pods carry Scenario 2 at 57% utilisation, so
the autoscaler still does not fire. One laptop instance already covers Scenario 1 four times
over. Whatever the AKS numbers turn out to be, the conclusion in `autoscaling.md` holds: pin the
replicas, and treat autoscaling as a break-test facility rather than a headline.

**A pinned replica count to start from.** Two covers Scenario 2 with margin; three keeps every
pod under 40% and leaves room for the break test. Start at three, confirm on AKS, record it.

## Re-running this on AKS

Same procedure, one thing to change: the far side. Run the null sink in the cluster against the
real broker, not RabbitMQ in a VM, and put the load generator on the injector scale set rather
than on the same host as everything else. Then take the per-pod ceiling from the one-instance
run, set `KEDA_THRESHOLD` to 60% of it, and pin the replica count from the aggregate.

The scripts are `tools/NullSink` and whichever generator ends up chosen. Nothing else changes.
