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
    │  POST /v1/messages  { uetr, payload, format, timeout }
    ▼
Mediator.Api
    │  1. Validate UETR (UUID v4)
    │  2. Register TCS in ConcurrentDictionary<uetr, PendingRequest>
    │  3. Publish caller-supplied MT/MX payload → INJECT queue (non-blocking)
    │  4. await TCS (with timeout)
    │
    │                VENDOR PRODUCT
    │              (MT → MX transform)
    │
    ▼
Capture consumer (any mediator instance)
    │  5. Read MX from shared CAPTURE queue
    │  6. Extract UETR from <PmtId><UETR> element
    │  7. Publish completion signal to backplane
    │
    ▼
Redis Pub/Sub completion backplane (broadcast)
    │  8. Every instance receives signal
    │  9. Each checks local dict: "is this UETR mine?"
    │  10. Owner instance: TrySetResult → HTTP response fires
    │
    ▼
Load tool receives JSON response + X-Correlation-UETR / X-Processing-Time-Ms headers
```

> **The caller always supplies the pre-built MT or MX payload.** The mediator never constructs or modifies the message body — it injects it verbatim and awaits the vendor's reply.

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
│   ├── Mediator.Tests.Integration/ # Integration tests (InMemory + InProcess backplane)
│   └── Mediator.Tests.Performance/ # Load tests via NBomber (gated by RUN_PERF=1)
├── tools/
│   ├── SwiftMessagingHubSimulator/ # Vendor hub simulator — see tools/SwiftMessagingHubSimulator/README.md
│   └── NullSink/                   # Zero-latency calibration sink — see tools/NullSink/README.md
├── k8s/                            # Kubernetes manifests (Deployment, HPA, PDB, ConfigMap, KEDA)
├── docs/                           # Deployment and operational guides
├── k6/                             # k6 load test script
├── Directory.Build.props           # Shared: nullable, warnings-as-errors, C# latest, deterministic
├── global.json                     # SDK pin (10.0.302)
└── Mediator.slnx
```

### Layer rules
- `Mediator.Core` — zero infrastructure dependencies; no broker or Redis types.
- `Mediator.Infrastructure` → `Mediator.Core`; all external system adapters live here.
- `Mediator.Api` → `Mediator.Core` + `Mediator.Infrastructure`; no direct broker/Redis types.
- Tests reference only the layers they exercise.

---

## Tools

### [SwiftMessagingHubSimulator](tools/SwiftMessagingHubSimulator/README.md)

Simulates a SWIFT vendor messaging hub. Reads MT messages from the inject queue,
applies a configurable per-message latency (`MinLatencyMs`–`MaxLatencyMs`), and
writes replies carrying the same UETR to the capture queue. Use this for realistic
load test runs where you want a stand-in vendor with variable response time.

### [NullSink](tools/NullSink/README.md)

Zero-latency calibration sink. Reads from the inject queue, immediately echoes an MX
reply to the capture queue. Use this to isolate and measure the mediator's own
overhead before comparing against a real vendor.

---

## Key Abstractions

| Interface | Implementations |
|-----------|----------------|
| `IMessageBus` | `InMemoryMessageBus` · `RabbitMqMessageBus` · `IbmMqMessageBus` |
| `ICompletionBackplane` | `InProcessCompletionBackplane` · `RedisCompletionBackplane` |
| `IUetrExtractor` | `MtUetrExtractor` · `MxUetrExtractor` |
| `IRequestReplyCorrelator` | `RequestReplyCorrelator` |

---

## API

### `POST /v1/messages`

Request body:
```json
{
  "uetr": "e23a4928-879e-4e44-b049-59eb16361a49",
  "payload": "{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}{4:\n:20:REF001\n-}",
  "format": 0,
  "timeout": "00:00:05"
}
```

| Field | Type | Description |
|-------|------|-------------|
| `uetr` | string | UUID v4 — must match the UETR embedded in `payload`. Required. |
| `payload` | string | Pre-built MT or MX message body. The mediator injects it verbatim. Required. |
| `format` | int | `0` = MT (default), `1` = MX. |
| `timeout` | TimeSpan | Per-request timeout override (e.g. `"00:00:05"`). Optional; defaults to `Mediator:DefaultTimeoutMs`. |

Response headers: `X-Correlation-UETR`, `X-Processing-Time-Ms`

| Status | Meaning |
|--------|---------|
| 200 | Vendor reply captured and returned |
| 400 | Malformed UETR or missing payload |
| 429 | Instance at capacity (`MaxPendingRequests` reached) |
| 503 | Bus or backplane unavailable |
| 504 | Vendor did not reply within the timeout |

### Other endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /scalar/v1` | Interactive API documentation (Development environment only) |
| `GET /openapi/v1.json` | Raw OpenAPI spec (Development environment only) |
| `GET /health/live` | Liveness probe — no dependencies checked |
| `GET /health/ready` | Readiness probe — bus + backplane + capacity |
| `GET /metrics` | Prometheus metrics scraping endpoint |

---

## Configuration

Configuration is loaded from `appsettings.json` then `appsettings.{ASPNETCORE_ENVIRONMENT}.json`. All deployment-time values are supplied via environment variables using the double-underscore separator (e.g. `Bus__IbmMq__Password=secret`). `appsettings.Production.json` contains only log-level overrides — no bus or backplane config is baked into the image.

| `Bus:Provider` | `Backplane:Provider` | Typical use |
|---|---|---|
| `InMemory` | `InProcess` | Local dev, CI, initial deployment smoke test |
| `RabbitMq` | `Redis` | Test VM with co-located simulator |
| `IbmMq` | `Redis` | Vendor VM against real SWIFT vendor product |

Key configuration sections (full reference with all options in `appsettings.json`):

```
Mediator:DefaultTimeoutMs      # Default reply timeout (ms)
Mediator:MaxPendingRequests    # In-flight cap per instance (429 above this)
Bus:Provider                   # InMemory | RabbitMq | IbmMq
Bus:ConnectionString           # RabbitMQ AMQP URI
Bus:InjectQueue / CaptureQueue # Queue names
Bus:IbmMq:Host|Port|Channel|QueueManager|UserId|Password
Backplane:Provider             # InProcess | Redis
Backplane:ConnectionString     # Redis connection string
```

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

# Run API (InMemory bus, InProcess backplane — Development environment)
dotnet run --project src/Mediator.Api
# Navigate to https://localhost:<port>/ → redirects to Scalar UI
```

### With Docker Compose (RabbitMQ + Redis + Simulator)

Start the brokers, then run the mediator and simulator side by side:

```bash
# Start RabbitMQ + Redis (local dev infra only)
docker compose up -d

# Terminal 1 — mediator (RabbitMQ bus, Redis backplane)
Bus__Provider=RabbitMq Backplane__Provider=Redis dotnet run --project src/Mediator.Api

# Terminal 2 — vendor hub simulator (configurable latency, multiple consumers)
dotnet run --project tools/SwiftMessagingHubSimulator -c Release
```

For the zero-latency NullSink instead (calibration only):

```bash
docker compose --profile sink up -d --build
```

### k6 load test

```bash
k6 run \
  -e BASE_URL=http://localhost:5000 \
  -e TARGET_RPS=500 \
  -e WARMUP_DURATION=30s \
  -e SUSTAIN_DURATION=60s \
  k6/load-test.js
```

### Performance tests (requires RUN_PERF=1)
```bash
RUN_PERF=1 dotnet test tests/Mediator.Tests.Performance
```

See `PERFORMANCE.md` for NFR targets, tuning applied, and instructions for the full k8s load run.

---

## Deployment

The mediator runs as Docker Compose on VM hosts. Two compose templates exist under `deploy/`:

| Template | Target | Stack |
|---|---|---|
| `deploy/docker-compose.test.yml` | Test VM | 3 mediators + 3 simulators + RabbitMQ + Redis + nginx |
| `deploy/docker-compose.vendor.yml` | Vendor VMs (swift, intercope, cgi) | 3 mediators + Redis + nginx; connects to vendor IBM MQ |

Both templates put nginx in front of the three mediator instances. Redis provides the cross-instance completion backplane. The vendor compose has no RabbitMQ or simulator — the vendor product running on a separate resource group acts as the message processor.

**CI/CD overview:**

- `build` workflow — triggers on push to `main`; runs tests, builds and pushes `swift-mediator:<sha>` and `swift-simulator:<sha>` to ACR.
- `deploy` workflow — manual; takes an environment list and image tag; SSHes into the target VM via a self-hosted runner; selects the right compose template automatically based on the environment name.
- `preflight` workflow — run once before the first deploy to any host; checks tooling, credentials, and port availability without changing anything.

See [`docs/ci-cd.md`](docs/ci-cd.md) for full setup instructions, GitHub Environment configuration, and the vendor deployment progression (InMemory → RabbitMq → IbmMq).

> The Kubernetes manifests under `k8s/` are kept for reference and are correct, but the lab
> environment currently runs on Docker Compose hosts.
