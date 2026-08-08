# Build Prompt for Claude Code — High-Performance Async Request/Reply Mediator (.NET / C#)

> **Paste this entire document to Claude Code as the master brief.**
> Build it **strictly step by step**. **After each step: stop, summarise what changed and why, propose an atomic git commit message, and WAIT for my explicit approval before committing and starting the next step.** This lets me review, approve, commit, and revert per step.

---

## 1. Context & Purpose

I am building a **performance-test harness** for SWIFT financial-messaging vendor products (e.g. CGI GMM, SWIFT AMH, Intercope Box). These products receive an inbound payment message (MT format) on a message queue, **validate and transform it (MT → MX / ISO 20022)**, and emit the transformed message onward to a fixed outbound destination (normally SWIFT Alliance Gateway).

This application is a **lightweight, ultra-low-latency mediator microservice** that lets any HTTP-capable load tool (k6, JMeter, Gatling) drive that async product and measure true end-to-end processing latency. It implements the **async request/reply pattern** over a message bus.

**End-to-end flow for one request:**
1. Receive HTTP `POST` (JSON body) from the load tool.
2. Take the caller-supplied **UETR** (see §3) — this is the correlation key. Build the outbound MT message containing that UETR in Block 3 Field 121.
3. Register an in-memory pending-request entry keyed by the UETR.
4. Publish the MT message to the product's **inbound "inject" queue** (non-blocking).
5. Asynchronously await the correlated captured reply (with timeout) — **without blocking any thread**.
6. A capture consumer reads the product's **outbound "capture" queue**, extracts the UETR from the MX message, and signals completion.
7. Map the captured reply to an HTTP JSON response; return it (with latency headers).

### CRITICAL domain constraint (drives the whole design)
The vendor product is a **transformer/forwarder, NOT an RPC responder.** It does **not** honour any messaging `reply-to` header or preserve any broker-level correlation ID — it constructs a brand-new MX message and sends it to a **single fixed outbound queue**. Therefore:
- **Broker-native reply-to and messaging correlation IDs CANNOT be used** for correlation. They will be dropped during MT→MX transformation.
- **Correlation MUST be on a business field embedded in the payload that survives MT→MX transformation.** That field is the **UETR** (see §3).
- Because the product emits to **one shared capture queue**, multiple mediator instances act as **competing consumers**, so a reply to a request published by instance A may be captured by instance B. Instance affinity is therefore solved by a **Redis Pub/Sub completion backplane** (see §4), NOT by broker reply-to.

---

## 2. Non-Functional Requirements (NFRs)

| # | NFR | Target / Rule |
|---|-----|---------------|
| N1 | Throughput | Sustain **≥ 10,000 requests/second** aggregate; millions/day. |
| N2 | Latency overhead | Mediator's own added latency (excluding bus + product) **p99 < 5 ms**. |
| N3 | Non-blocking | **Zero** blocking on the hot path: no `.Result`, `.Wait()`, `.GetAwaiter().GetResult()`, no `lock` on the hot path, no sync-over-async, no `Task.Run` to fake async. |
| N4 | Active-active scale-out | Runs as **N identical replicas** behind a load balancer; **Kubernetes HPA** on CPU + custom RPS metric. Adding/removing replicas requires **no reconfiguration** and no partition/affinity juggling. |
| N5 | Correlation state | **In-memory only** (`ConcurrentDictionary<uetr, PendingRequest>`) per instance. **Never** stored in Redis/DB on the hot path. |
| N6 | Instance affinity | Solved by a **Redis Pub/Sub completion backplane** keyed by UETR — the `TaskCompletionSource` always lives in-memory on the owning instance; Redis only relays the *completion signal* to whichever instance owns the pending request. |
| N7 | HA & resilience | Auto-reconnect to bus and Redis; graceful shutdown draining in-flight; single-pod restart loses only its own in-flight requests (client retries on timeout). |
| N8 | Bounded memory | No unbounded growth: pending-request entries **always** removed (success, timeout, error, cancel, shutdown); bounded channels for backpressure. |
| N9 | Pluggable bus | `IMessageBus` abstraction, swappable by config: **InMemory** (tests), **RabbitMQ** (dev/CI), **IBM MQ** (production target). **Kafka is explicitly out of scope** but the abstraction must not preclude a future adapter. No broker types leak into API/domain layers. |
| N10 | Pluggable backplane | `ICompletionBackplane` abstraction: **InProcess** (single-instance/tests, no Redis) and **Redis Pub/Sub** (scale-out). Swappable by config. |
| N11 | Observability | Structured logs, OpenTelemetry traces + metrics (RPS, in-flight gauge, latency histogram, timeouts, reconnects, backplane relay count), Prometheus `/metrics`, UETR propagated on logs/traces. |
| N12 | Config | Options pattern, env-var driven, **validated at startup (fail fast)**. No secrets in code. TLS-capable bus + Redis connections. |
| N13 | Security baseline | Runs **non-root** in container; request body size limits; no unbounded bodies. |
| N14 | Testability | Unit + integration tests; deterministic; **CI runs green with NO external broker/Redis** (InMemory bus + InProcess backplane). |

---

## 3. Correlation Key — UETR (Unique End-to-end Transaction Reference)

- The **UETR is the correlation key.** It is a **UUID v4**, 36 chars, format `xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx` (y ∈ {8,9,a,b}).
- It is **mandated by SWIFT to survive MT→MX transformation unchanged** — this is why it is the reliable correlation key.
- **MT location:** Block 3 (User Header), **Field 121**, e.g. `{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}`.
- **MX location:** `<UETR>` element inside the `PmtId` (Payment Identification) block of e.g. pacs.008.
- **The caller ALWAYS supplies the UETR** in the HTTP request. The mediator never relies on the vendor to auto-generate it. This keeps correlation deterministic. Validate it is a well-formed UUID v4 on input; reject with `400` if not.
- The mediator must be able to **extract the UETR from BOTH formats** on the capture side:
  - **MT parser:** locate Block 3 → Field 121 value. Must tolerate real MT block structure `{1:...}{2:...}{3:...{121:UETR}...}{4:...}`. Do NOT build a full MT parser — a targeted, robust Field-121 extractor is sufficient (regex or block-scan), with unit tests over representative samples.
  - **MX parser:** extract the `UETR` element via namespace-agnostic XML lookup (local-name match), robust to the ISO 20022 namespace. Do NOT fully validate the schema — just reliably pull the UETR.
- Correlation must be **case-insensitive-safe**: normalise UETR to lowercase before dictionary keys and backplane channels (UUID hex is defined lowercase).

**Provide an abstraction** `IUetrExtractor` with `TryExtract(ReadOnlySpan<byte> message, MessageFormat format, out string uetr)` and implementations for MT and MX, so the capture side is format-agnostic and testable.

---

## 4. Instance-Affinity Solution — Redis Pub/Sub Completion Backplane

**The problem:** the product emits to one shared capture queue; competing consumers mean a reply for instance A's request may be captured by instance B.

**The solution (do NOT deviate without asking):**
1. The `TaskCompletionSource` for a request **always lives in the in-memory `ConcurrentDictionary` of the instance that received the HTTP request.** No external store holds it.
2. The **capture consumer** (on any instance) reads a message from the shared capture queue, extracts the UETR, and **publishes a small completion message** `{uetr, capturedUtcTicks, optional payload/ref}` to the completion backplane.
3. **Every instance subscribes** to the backplane. On receiving a completion, it checks *"is this UETR in MY local dictionary?"* — if yes, `TryComplete` the local TCS (HTTP response fires); if no, ignore.

**Backplane mechanism: Redis Pub/Sub** (broadcast).
- Rationale: sub-millisecond relay; a lost completion simply becomes a client-side timeout+retry, which is acceptable for a performance test. At 10k/s the per-instance O(1) dictionary filter is trivial.
- Use **`StackExchange.Redis`** (multiplexed, async).
- Channel: a single broadcast channel (e.g. `mediator:completions`) is the default.
- **Optional fan-out reduction (config switch, implement the seam now, wire fully later):** support a per-instance channel mode `mediator:completions:{instanceId}` where the publishing captor targets only the owning instance. To enable this, record `uetr → owningInstanceId` in Redis at publish time (short TTL) OR embed owning-instance-id in a payload field. **Default = broadcast; per-instance is an opt-in optimisation for very high N.** Do not over-engineer this in v1 — just leave the `ICompletionBackplane` seam clean so it can be added without a rewrite.
- **Do NOT use Redis Streams or a database (CosmosDB) for this** — Pub/Sub is the correct low-latency relay. Streams only if durability is later required (out of scope now).

**Single-instance / test mode:** `InProcessCompletionBackplane` completes locally with no Redis dependency, so unit/integration tests and single-instance deployments need no Redis.

---

## 5. Mandatory Technical Rules (do NOT deviate without asking)

**MUST DO**
- `TaskCompletionSource<T>` **MUST** be constructed with `TaskCreationOptions.RunContinuationsAsynchronously`. (Prevents the awaiting HTTP continuation running inline on the bus/backplane dispatch thread — the single most important correctness/perf rule.)
- Use `TrySetResult` / `TrySetException` / `TrySetCanceled` only (never non-`Try` variants) to avoid races with the timeout path.
- Timeout via `CancellationTokenSource(timeout)` registered to `TrySetCanceled`; dispose the CTS.
- Pending requests in `ConcurrentDictionary<string, PendingRequest>` keyed by normalised UETR; entry **always removed in `finally`** (success, timeout, exception, shutdown). No leaks.
- Bus publish and backplane publish are **async and non-blocking**.
- The **capture consumer callback and backplane subscriber callback do minimal work**: extract UETR / dictionary lookup / `TryComplete` / publish. **No CPU-bound or synchronous IO on those threads.** If heavier work is ever needed, hand off via a **bounded** `System.Threading.Channel`.
- Long-lived, pooled bus connections/sessions and a single multiplexed Redis connection with auto-recovery. **Never** open/close a connection per request.
- Minimal APIs, typed results, RFC-7807 `ProblemDetails` for errors, minimal middleware on the hot path.
- Async all the way; `ConfigureAwait(false)` in library/infrastructure code.
- `System.Text.Json` **source generation**; minimise hot-path allocations (`ArrayPool`, `ReadOnlyMemory<byte>`/`ReadOnlySpan<byte>` for message bodies, no LINQ in hot loops).
- Server GC + concurrent GC; configure `ThreadPool` minimums.
- Separate health endpoints: `/health/live` (liveness — no dependencies) and `/health/ready` (readiness — bus + Redis connectivity + intake capacity).
- Graceful shutdown via `IHostApplicationLifetime`: stop accepting new requests, drain in-flight to a deadline, then close bus + Redis.
- `LoggerMessage` source-gen for hot-path logging; no per-request `Information` logs on the hot path.
- Every instance has a stable unique `InstanceId` (e.g. env `POD_NAME` or generated GUID) used for backplane per-instance channels and observability.

**MUST AVOID**
- Default `TaskCompletionSource` (inline continuations).
- Any blocking / sync-over-async on the hot path.
- Per-request connection or channel creation.
- Heavy work on capture-consumer / backplane-subscriber threads.
- Storing the `TaskCompletionSource` or correlation map in Redis/DB.
- Relying on broker `reply-to` or messaging correlation ID for correlation (the vendor drops them).
- Unbounded channels/collections without a documented reason.
- Broker- or Redis-specific types appearing in the API or domain layer.

---

## 6. Technology Choices

- **.NET** — confirm version with me before Step 1 (prefer **.NET 8 LTS** unless I say .NET 10).
- **ASP.NET Core Minimal APIs** (Kestrel).
- **System.Threading.Channels** for bounded backpressure.
- **System.Text.Json** (source-gen).
- **StackExchange.Redis** for the Redis Pub/Sub backplane.
- **OpenTelemetry** (.NET SDK) + **Prometheus** exporter.
- Built-in `Microsoft.Extensions.Logging` (structured) or Serilog.
- Bus clients (added in their steps): custom InMemory; **RabbitMQ.Client v7+** (async); **IBMXMSDotnetClient** (XMS .NET — note single-thread-per-session; scale reply consumption with multiple sessions).
- **Testing:** xUnit + FluentAssertions; **NBomber** (or k6) for load.
- **Container:** multi-stage Dockerfile, non-root, `mcr.microsoft.com/dotnet/aspnet` runtime.

---

## 7. Target Architecture

```
                        ┌──────────── Load Balancer ────────────┐
                        │                                        │
                ┌───────▼─────────┐                    ┌─────────▼───────┐
                │  Mediator inst. A│         ...        │ Mediator inst. N │   (HPA-scaled)
                │  InstanceId=A    │                    │  InstanceId=N    │
                │                  │                    │                  │
                │ POST /v1/messages│                    │ POST /v1/messages│
                │  • validate UETR │                    │                  │
                │  • register TCS  │  in-memory          │                  │
                │    (UETR→TCS)    │  ConcurrentDict     │                  │
                │  • publish MT    │                    │                  │
                │  • await TCS     │                    │                  │
                └───┬───────┬──────┘                    └───┬───────┬──────┘
     publish (inject)│      │subscribe                       │       │
                     ▼      │ backplane                       ▼       │
             ┌──────────────┐   ▲                    ┌──────────────┐ ▲
             │ INJECT queue │   │                    │ INJECT queue │ │
             │  → VENDOR    │   │                    │  → VENDOR    │ │
             └──────────────┘   │ Redis Pub/Sub      └──────────────┘ │
                     ▲          │ completion channel          ▲       │
     VENDOR emits MX │   ┌──────┴──────────────────────────────┐     │
                     │   │  ICompletionBackplane (Redis Pub/Sub)│     │
             ┌───────┴───┴──┐  broadcast {uetr, ts}            │◄────┘
             │ CAPTURE queue │  every instance filters by      │
             │ (shared)      │  local dict → TryComplete       │
             └───────┬───────┘                                 │
                     │ capture consumer(s): extract UETR (MT/MX)│
                     └── publish completion ────────────────────┘
```

Layers: `Mediator.Api` (host) · `Mediator.Core` (domain, abstractions, correlator, UETR extractors) · `Mediator.Infrastructure` (bus adapters, Redis backplane) · tests.

---

## 8. Incremental Build Plan (one step at a time — pause for review after each)

> Each step: implement → build → tests green → summarise changes/decisions/deviations → propose an atomic commit message → **STOP and wait for my approval.**

### Step 0 — Scaffolding
- Solution + projects: `Mediator.Api`, `Mediator.Core`, `Mediator.Infrastructure`, `Mediator.Tests`, `Mediator.IntegrationTests`.
- `.gitignore`, `.editorconfig`, `Directory.Build.props` (nullable enable, warnings-as-errors, latest C#, deterministic), `global.json` pinning SDK.
- README with architecture summary + NFRs + the domain constraint (§1) + UETR correlation (§3) + backplane design (§4).
- Commit: `chore: scaffold solution structure and build config`.

### Step 1 — Domain, abstractions, UETR extractors + unit tests
- DTOs: `MediationRequest` (payload, UETR, timeout), `MediationResponse` (payload, UETR, latency).
- Abstractions: `IMessageBus` (`PublishAsync(BusMessage, ct)`, exposes inject destination config), `ICompletionBackplane` (`PublishCompletionAsync`, `SubscribeAsync(handler)`), `IUetrExtractor` (+ `MtUetrExtractor`, `MxUetrExtractor`), `MessageFormat` enum.
- **UETR extractors** with thorough unit tests over representative MT (Block 3 / Field 121) and MX (`PmtId/UETR`, namespaced) samples, including malformed/missing cases.
- UETR validation helper (UUID v4 + normalise lowercase).
- Commit: `feat(core): domain model, bus/backplane abstractions, MT+MX UETR extractors`.

### Step 2 — Correlator + InProcess backplane + unit tests
- `IRequestReplyCorrelator`:
  - `ConcurrentDictionary<string, PendingRequest>` keyed by normalised UETR.
  - `RegisterAsync(uetr, timeout, ct)` → TCS with `RunContinuationsAsynchronously`, `CancellationTokenSource(timeout)`→`TrySetCanceled`, returns `Task<CapturedReply>`; cleanup in `finally`.
  - `TryComplete(uetr, reply)` → `TryRemove` + `TrySetResult`.
- `InProcessCompletionBackplane` (no Redis) → directly invokes correlator.
- Unit tests: happy path, timeout, cancellation, unknown UETR, concurrent completion race, no dictionary leak per outcome, 10k concurrent pending without deadlock.
- Commit: `feat(core): request/reply correlator and in-process completion backplane`.

### Step 3 — InMemory bus + end-to-end integration test (single instance)
- `InMemoryMessageBus` simulating the vendor: consumes inject queue, transforms MT→MX (minimal stub that preserves/echoes the UETR), emits to capture queue via bounded channel.
- Capture consumer wired: extract UETR → backplane completion → correlator completes.
- Integration test: full round trip incl. 10k concurrent in-flight, no leak/deadlock; timeout path.
- Commit: `feat(infra): in-memory vendor-simulating bus and end-to-end round-trip`.

### Step 4 — Minimal API host (against InMemory bus + InProcess backplane)
- `POST /v1/messages`: bind DTO (max body size), validate UETR, register, publish MT, await, map captured MX→response, set `X-Correlation-UETR` and latency headers.
- Errors: timeout→`504`; invalid UETR/body→`400`; bus/backplane down→`503`; saturation→`429`.
- `MediatorOptions` (timeout, max in-flight, inject/capture destinations, instanceId source) validated at startup.
- Integration test via `WebApplicationFactory` end-to-end.
- Commit: `feat(api): minimal API endpoint with async UETR-correlated request/reply`.

### Step 5 — Redis Pub/Sub completion backplane (enables active-active scale-out)
- `RedisCompletionBackplane` (StackExchange.Redis): publish `{uetr, capturedUtcTicks}` to broadcast channel; subscribe and route to correlator (filter by local dict).
- Config selects backplane: `Backplane:Provider = InProcess | Redis`.
- **Multi-instance integration test:** spin up 2+ in-proc host instances sharing one InMemory bus (shared capture queue) + a Redis (Testcontainers or a shared in-proc fake implementing the same channel semantics); assert requests published by instance A but captured by instance B still complete on A. Prove no split-brain.
- Leave the **per-instance-channel optimisation seam** in place (config flag `Backplane:PerInstanceChannel=false` default), documented but broadcast by default.
- Commit: `feat(infra): Redis pub/sub completion backplane for active-active scale-out`.

### Step 6 — RabbitMQ bus adapter (dev/CI)
- `RabbitMqMessageBus` (RabbitMQ.Client v7 async): long-lived connection/channel pool, publisher confirms, auto-recovery. Publishes MT to inject queue; capture consumer(s) on the shared capture queue.
- Config `Bus:Provider = InMemory | RabbitMq`. `docker-compose.yml` (RabbitMQ + Redis) for local. Integration test (skippable if broker absent).
- Commit: `feat(infra): RabbitMQ bus adapter (inject + shared capture queue)`.

### Step 7 — Resilience, backpressure, graceful shutdown
- Bounded `Channel` capping in-flight (N8); `429`/`503` on saturation (never block).
- Reconnect/backoff for bus + Redis; readiness flips unhealthy while disconnected.
- Graceful shutdown: stop intake, drain in-flight to deadline, close connections.
- Chaos tests: bus drop/reconnect, Redis drop/reconnect, shutdown under load, timeout storms.
- Commit: `feat: backpressure, reconnection, graceful shutdown`.

### Step 8 — Observability
- Health: `/health/live` (trivial), `/health/ready` (bus + Redis + capacity).
- OpenTelemetry: span per request (UETR + InstanceId tags), metrics (RPS, in-flight gauge, latency histogram, timeouts, reconnects, backplane relays, cross-instance completions), Prometheus `/metrics`.
- `LoggerMessage` source-gen; structured logs with UETR + InstanceId.
- Commit: `feat: health checks, OpenTelemetry metrics/traces, structured logging`.

### Step 9 — Containerisation & Kubernetes
- Multi-stage `Dockerfile` (non-root, Server GC env), `.dockerignore`.
- K8s manifests: `Deployment` (resource requests/limits; liveness/readiness/startup probes; env incl. `POD_NAME`→InstanceId), `Service`, `HorizontalPodAutoscaler` (CPU + custom RPS), `PodDisruptionBudget`, `ConfigMap`/`Secret` templates, Redis dependency documented.
- Commit: `chore: Dockerfile and Kubernetes manifests with HPA and probes`.

### Step 10 — Load/performance test & tuning
- **NBomber** (or k6) scenario driving `POST /v1/messages` at **ramping arrival rate (open model, not closed-loop)** to validate N1/N2; run multi-instance to validate active-active + backplane.
- Tune Kestrel, ThreadPool mins, GC, channel capacities, Redis multiplexer; document p50/p95/p99, max sustained RPS, cross-instance completion overhead in `PERFORMANCE.md`.
- Commit: `test(perf): load harness and tuning to sustain 10k rps active-active`.

### Step 11 — IBM MQ bus adapter (production target)
- `IbmMqMessageBus` (IBMXMSDotnetClient) behind the same `IMessageBus`: long-lived pooled connections; **multiple sessions** for capture consumption (respect XMS single-thread-per-session); publish MT to inject queue; consume shared capture queue.
- **Per-instance QM pinning note:** each instance pins to a specific queue manager for its connections; HA via multiple pinned instances (not QSG-dependent reply path). Document config for QM/queue names.
- Config `Bus:Provider = ... | IbmMq`. Integration test against IBM MQ (Testcontainers `icr.io/ibm-messaging/mq` or a provided dev QM; skippable in CI).
- Commit: `feat(infra): IBM MQ (XMS) bus adapter behind IMessageBus`.

---

## 9. Deliverables per step
- Building code, tests green.
- Short changelog: what/why, key decisions, **any deviation flagged and justified**.
- Proposed atomic git commit message.
- **Then stop and wait for my approval.**

## 10. Definition of Done
- All NFRs (§2) demonstrably met; performance documented in `PERFORMANCE.md`.
- All mandatory rules (§5) satisfied; no hot-path blocking; every TCS uses `RunContinuationsAsynchronously`; correlation state in-memory only.
- UETR correlation working for MT-in / MX-out; extractors covered by tests.
- Active-active scale-out proven via the multi-instance + Redis backplane test (split-brain prevented).
- Swappable bus proven by ≥ 3 adapters (InMemory, RabbitMQ, IBM MQ); swappable backplane (InProcess, Redis). Kafka intentionally out of scope.
- Container + K8s + HPA + probes.
- CI runs unit + integration (InMemory bus + InProcess backplane) with **no external dependencies**.

---

## 11. First action for Claude Code
Do **Step 0 only**. Propose the exact solution/project layout and the contents of `Directory.Build.props`, `.editorconfig`, and `global.json`, and **confirm the .NET version** with me. Then stop for my review.
