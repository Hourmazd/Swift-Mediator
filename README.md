# Swift Mediator

A **lightweight, ultra-low-latency mediator microservice** that bridges HTTP-based load tools (k6, JMeter, Gatling) to async SWIFT financial-messaging vendor products, enabling true end-to-end latency measurement.

---

## Domain Constraint — Why This Design Exists

The vendor product under test (e.g. CGI GMM, SWIFT AMH, Intercope Box) is a **transformer/forwarder, not an RPC responder**. It:

- Receives an inbound **MT** message on a message queue
- Validates and transforms it to **MX (ISO 20022)**
- Emits the result to a **single fixed outbound queue**

It **does not** honour messaging `reply-to` headers and **does not** preserve any broker-level correlation ID. The transformation constructs an entirely new message.

**Consequence:** broker-native reply-to and correlation IDs cannot be used. Correlation must be on a business field that **survives MT→MX transformation unchanged**: the **UETR**.

---

## End-to-End Request Flow

```
Load tool (k6/JMeter)
    │  POST /v1/messages  { uetr, payload, timeoutMs }
    ▼
Mediator.Api
    │  1. Validate UETR (UUID v4)
    │  2. Register TCS in ConcurrentDictionary<uetr, PendingRequest>
    │  3. Build MT message embedding UETR in Block 3 Field 121
    │  4. Publish MT → INJECT queue (non-blocking)
    │  5. await TCS (with timeout)
    │
    │                VENDOR PRODUCT
    │              (MT → MX transform)
    │
    ▼
Capture consumer (any mediator instance)
    │  6. Read MX from shared CAPTURE queue
    │  7. Extract UETR from <PmtId><UETR> element
    │  8. Publish completion signal to backplane
    │
    ▼
Redis Pub/Sub completion backplane (broadcast)
    │  9. Every instance receives signal
    │  10. Each checks local dict: "is this UETR mine?"
    │  11. Owner instance: TrySetResult → HTTP response fires
    │
    ▼
Load tool receives JSON response with X-Mediator-Latency-Ms header
```

---

## UETR Correlation

The **UETR (Unique End-to-end Transaction Reference)** is the correlation key. It is a UUID v4 mandated by SWIFT to survive MT→MX transformation unchanged.

| Format | Location |
|--------|----------|
| **MT** | Block 3, Field 121: `{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}` |
| **MX** | `<PmtId><UETR>` element (namespace-agnostic local-name match) |

Rules:
- **Caller always supplies the UETR.** Never rely on the vendor to generate it.
- Validated as UUID v4 on input; `400` if malformed.
- Normalised to lowercase before use as dictionary key or backplane channel.
- Extracted via `IUetrExtractor` (MT and MX implementations), with unit tests over valid, malformed, and missing samples.

---

## Instance-Affinity — Redis Pub/Sub Completion Backplane

**Problem:** the vendor emits to one shared capture queue. Competing consumers mean a reply for instance A may be captured by instance B.

**Solution:**

```
┌──────────── Load Balancer ────────────┐
│                                        │
┌───────▼─────────┐            ┌─────────▼───────┐
│  Mediator inst A │            │  Mediator inst N │
│                  │            │                  │
│  ConcurrentDict  │            │  ConcurrentDict  │
│  { uetr → TCS }  │            │  { uetr → TCS }  │
│                  │            │                  │
└────────┬─────────┘            └─────────┬────────┘
         │ publish MT                     │ publish MT
         ▼                               ▼
    INJECT queue ──── VENDOR ──── CAPTURE queue (shared)
                                         │
                              capture consumer (any instance)
                              extracts UETR → publishes completion
                                         │
                                         ▼
                         Redis Pub/Sub — mediator:completions
                         (broadcast to all instances)
                                /               \
                    instance A:                  instance N:
                    UETR in my dict?             UETR in my dict?
                    YES → TrySetResult           NO → ignore
```

- `TaskCompletionSource` always lives **in-memory** on the instance that received the HTTP request.
- Redis relays only the **completion signal** (UETR + timestamp). No correlation state is stored externally.
- `InProcessCompletionBackplane` available for single-instance and CI (no Redis required).

---

## Non-Functional Requirements

| # | NFR | Target |
|---|-----|--------|
| N1 | Throughput | ≥ 10,000 req/s aggregate |
| N2 | Latency overhead | Mediator p99 < 5 ms (excluding bus + vendor) |
| N3 | Non-blocking | Zero blocking on hot path |
| N4 | Active-active | N identical replicas, no reconfiguration on scale |
| N5 | Correlation state | In-memory only per instance |
| N6 | Instance affinity | Redis Pub/Sub backplane |
| N7 | HA & resilience | Auto-reconnect; graceful shutdown; pod restart loses only own in-flight |
| N8 | Bounded memory | Pending entries always removed (success/timeout/error/cancel/shutdown) |
| N9 | Pluggable bus | InMemory · RabbitMQ · IBM MQ (no broker types in API/domain) |
| N10 | Pluggable backplane | InProcess · Redis Pub/Sub |
| N11 | Observability | OpenTelemetry traces + metrics, Prometheus `/metrics`, structured logs |
| N12 | Config | Options pattern, env-var driven, validated at startup |
| N13 | Security | Non-root container, request body size limits |
| N14 | Testability | CI green with no external broker/Redis (InMemory + InProcess) |

---

## Project Structure

```
Swift-Mediator/
├── src/
│   ├── Mediator.Api/               # ASP.NET Core Minimal API host
│   ├── Mediator.Core/              # Domain model, abstractions, UETR extractors, correlator
│   └── Mediator.Infrastructure/    # Bus adapters (InMemory, RabbitMQ, IBM MQ), Redis backplane
├── tests/
│   ├── Mediator.Tests/             # Unit tests (no external deps)
│   └── Mediator.Tests.Integration/ # Integration tests (InMemory + InProcess backplane)
├── Directory.Build.props           # Shared: nullable, warnings-as-errors, C# latest, deterministic
├── global.json                     # SDK pin (10.0.302)
└── Mediator.sln
```

### Layer rules
- `Mediator.Core` — zero infrastructure dependencies; no broker or Redis types.
- `Mediator.Infrastructure` → `Mediator.Core`; all external system adapters live here.
- `Mediator.Api` → `Mediator.Core` + `Mediator.Infrastructure`; no direct broker/Redis types.
- Tests reference only the layers they exercise.

---

## Key Abstractions

| Interface | Implementations |
|-----------|----------------|
| `IMessageBus` | `InMemoryMessageBus` · `RabbitMqMessageBus` · `IbmMqMessageBus` |
| `ICompletionBackplane` | `InProcessCompletionBackplane` · `RedisCompletionBackplane` |
| `IUetrExtractor` | `MtUetrExtractor` · `MxUetrExtractor` |
| `IRequestReplyCorrelator` | `RequestReplyCorrelator` |

---

## Mandatory Technical Rules (summary)

- Every `TaskCompletionSource` created with `TaskCreationOptions.RunContinuationsAsynchronously`.
- Only `TrySetResult` / `TrySetException` / `TrySetCanceled` — never the non-`Try` variants.
- Pending dict entries **always removed in `finally`** — zero leaks.
- Capture consumer and backplane subscriber do **minimal work only** (extract / lookup / complete / publish).
- Long-lived pooled connections; **never** per-request connections.
- `ConfigureAwait(false)` in all Core/Infrastructure async code.
- `System.Text.Json` source generation; `LoggerMessage` source generation for hot-path logs.

---

## Quick Start

```bash
# Build
dotnet build

# Unit tests (no external deps)
dotnet test tests/Mediator.Tests

# Integration tests (no external deps — InMemory bus + InProcess backplane)
dotnet test tests/Mediator.Tests.Integration

# Run API (InMemory bus, single instance)
dotnet run --project src/Mediator.Api
```

### With Docker (RabbitMQ + Redis)
```bash
docker compose up -d
ASPNETCORE_ENVIRONMENT=Development dotnet run --project src/Mediator.Api
```

---

## Build Plan

Each step: implement → build → tests green → summarise → propose commit message → **stop for approval**.

| Step | Description |
|------|-------------|
| 0 | Scaffolding (this step) |
| 1 | Domain model, abstractions, UETR extractors + unit tests |
| 2 | Correlator + InProcess backplane + unit tests |
| 3 | InMemory bus + end-to-end integration test |
| 4 | Minimal API host |
| 5 | Redis Pub/Sub completion backplane (active-active scale-out) |
| 6 | RabbitMQ bus adapter |
| 7 | Resilience, backpressure, graceful shutdown |
| 8 | Observability (OpenTelemetry, Prometheus, health checks) |
| 9 | Containerisation & Kubernetes |
| 10 | Load/performance test & tuning (≥ 10k RPS) |
| 11 | IBM MQ bus adapter |
