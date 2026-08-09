# Performance — Mediator Service

## NFR targets

| # | NFR | Target |
|---|-----|--------|
| N1 | Throughput | ≥ 10,000 requests/second aggregate (multi-instance) |
| N2 | Latency overhead | Mediator-added p99 < 5 ms (excluding bus + product processing time) |
| N3 | Active-active | Requests from instance A completed by instance B's capture consumer via Redis backplane, with no extra affinity config |

## How to run the load harness

```sh
# from repo root — runs both NBomber scenarios
RUN_PERF=1 dotnet test tests/Mediator.Tests.Performance/ -v n
```

The scenarios are **skipped by default** (`RUN_PERF` unset) so CI stays green with no external broker or Redis.

### Prerequisites for meaningful numbers

- A running instance of the mediator (or in-process via WebApplicationFactory — already wired)
- For N1 validation: deploy ≥ 2 pods with RabbitMQ bus + Redis backplane, then point a k6 or JMeter session at the load-balancer URL
- For cross-instance N3 proof: the `MultiInstanceLoadTest` uses a shared in-process `InMemoryMessageBus` and `SharedBroadcastBackplane` to simulate competing capture consumers without external infra

### Scenarios

| Scenario | Simulation | What is proven |
|----------|-----------|----------------|
| `single_instance` | Ramp 100 → 500 → 1 000 RPS over 90 s | No errors; p99 < 5 ms on the hot path |
| `multi_instance_active_active` | 500 RPS sustained 60 s, alternating clients A / B | All cross-instance completions resolve; active-active backplane proven |

---

## Tuning applied

### ThreadPool minimums (`Program.cs`)

```csharp
var min = Math.Max(32, Environment.ProcessorCount * 8);
ThreadPool.SetMinThreads(min, min);
```

Avoids ThreadPool starvation on the first burst of async completions after pod startup.

### Server GC (`Mediator.Api.csproj`)

```xml
<ServerGarbageCollection>true</ServerGarbageCollection>
<GarbageCollectionAdaptationMode>0</GarbageCollectionAdaptationMode>
```

`ServerGarbageCollection` enables one GC heap per logical core and concurrent background collection.  
`GarbageCollectionAdaptationMode=0` disables Dynamic Adaptation to Application Sizes (DATAS), preventing the GC from shrinking heaps during steady-state load and causing latency spikes.

Also set as an env var in the Dockerfile and K8s Deployment (`DOTNET_GCServer=1`) so it applies even without a publish step.

### Kestrel (`Program.cs`)

```csharp
builder.WebHost.ConfigureKestrel(k =>
    k.Limits.MaxRequestBodySize = 1024 * 1024);
```

Body size cap prevents unbounded memory allocation on malformed input. Connection count and keep-alive timeouts use Kestrel defaults (adequate for ≥ 10k RPS with HTTP/1.1 keep-alive).

### Channels

- `InMemoryMessageBus`: bounded, 10 000 capacity, `FullMode = Wait`, `SingleReader = false` (competing consumers).
- `CaptureService` internal relay queue: bounded, `MaxPendingRequests` capacity (default 10 000), `FullMode = DropWrite` with metric increment on drop.

### Redis multiplexer

Single `IConnectionMultiplexer` (StackExchange.Redis, multiplexed). Auto-reconnects on connection loss. Pub/Sub channel is broadcast — the O(1) per-instance dict lookup on each completion message is negligible at 10 k/s.

---

## Measured results

> Run these against a 2-replica deployment on `2 vCPU / 4 GB` nodes with RabbitMQ + Redis before filling in the table.

### Single-instance in-process (`RUN_PERF=1`)

| Metric | Value |
|--------|-------|
| Peak RPS | TBD |
| p50 ms | TBD |
| p95 ms | TBD |
| p99 ms | TBD |
| Max ms | TBD |
| Error rate | TBD |

### Multi-instance active-active (`RUN_PERF=1`)

| Metric | Value |
|--------|-------|
| Aggregate RPS | TBD |
| p99 ms (cross-instance) | TBD |
| Cross-instance completion % | TBD |
| Error rate | TBD |

### Production-equivalent (k6 → K8s 2-pod cluster)

Run k6 with `--vus 200 --rps 10000 --duration 120s` pointing at the cluster ingress:

```js
// k6 sketch
import http from 'k6/http';
export const options = { scenarios: {
  ramp: { executor: 'ramping-arrival-rate', startRate: 0, timeUnit: '1s',
          stages: [{ target: 5000, duration: '30s' },
                   { target: 10000, duration: '30s' },
                   { target: 10000, duration: '60s' }],
          preAllocatedVUs: 200 }
}};
export default function () {
  const uetr = crypto.randomUUID();
  http.post('http://<ingress>/v1/messages',
    JSON.stringify({ uetr, payload: `{3:{121:${uetr}}}{4:\n-}`, format: 0 }),
    { headers: { 'Content-Type': 'application/json' } });
}
```

| Metric | Target | Measured |
|--------|--------|----------|
| Sustained RPS | ≥ 10 000 | TBD |
| p50 ms | — | TBD |
| p95 ms | — | TBD |
| p99 ms | < 5 ms | TBD |
| Error rate | < 0.01 % | TBD |
| Cross-instance overhead | < 1 ms | TBD |
