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
├── global.json                     # SDK pin (10.0.400)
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
Bus:InjectQueue                # Inject queue name
Bus:CaptureQueue               # Capture queue name(s) — comma-separated for multiple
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

---

## Observability

All environments ship metrics and structured logs to a single central **InfluxDB + Grafana** instance that lives outside any environment. Each environment runs a **Telegraf sidecar** that pulls metrics from local services and pushes everything — tagged with the environment name — to the central store.

### Architecture

```
env-test VM                  env-swift VM               Monitoring host
──────────────────           ──────────────────          ──────────────────
mediator  ─┐                 mediator  ─┐                InfluxDB  (port 8086)
simulator ─┤─► :8080/metrics simulator ─┤                Grafana   (port 3000)
           │   :9091/metrics            │
     Telegraf ──── push ──────── Telegraf ──── push ────► InfluxDB
       tags: environment=env-test   tags: environment=env-swift
```

Every metric and log record carries an `environment` tag so a single Grafana dashboard can show all environments side-by-side or filter to one.

### Metrics catalogue

| Metric | Type | Tags | Description |
|--------|------|------|-------------|
| `mediator.requests.started` | counter | — | Requests received |
| `mediator.requests.succeeded` | counter | — | Successful replies returned |
| `mediator.requests.timedout` | counter | — | Vendor reply not received within timeout |
| `mediator.requests.failed` | counter | — | Internal errors |
| `mediator.requests.rejected` | counter | `reason` | Rejected before processing (see reasons below) |
| `mediator.requests.latency.ms` | histogram | `outcome` | End-to-end latency (success/timeout/error) |
| `mediator.requests.inflight` | gauge | — | Currently pending requests per instance |
| `mediator.backplane.relays` | counter | — | Completion signals published to backplane |
| `mediator.backplane.relay.failed` | counter | — | Failed backplane publish attempts |
| `mediator.backplane.completions.received` | counter | — | Completion signals received from backplane |
| `mediator.backplane.completions.local` | counter | — | Completions resolved on this instance |
| `mediator.captures.dropped` | counter | — | Messages dropped due to full capture channel |
| `mediator.captures.extraction_failed` | counter | — | Messages discarded due to missing UETR |
| `mediator.bus.reconnects` | counter | — | Bus connection recovery events |
| `simulator.messages.received` | counter | — | MT messages consumed from inject queue |
| `simulator.messages.forwarded` | counter | — | MX replies published to capture queue |
| `simulator.messages.failed` | counter | — | Extraction or processing failures |
| `simulator.processing.latency.ms` | histogram | — | Simulated per-message processing delay |
| `simulator.bus.reconnects` | counter | — | Simulator bus recovery events |

**Rejection reasons** (`mediator.requests.rejected` tag `reason`): `invalid_uetr`, `empty_payload`, `duplicate_uetr`, `shutting_down`, `bus_unavailable`, `saturated`.

### Logs

Serilog writes structured JSON to stdout. Every log line carries `InstanceId` and `Environment` properties. All log lines within a request additionally carry `Uetr` (via log scope). Telegraf ships container logs to InfluxDB via `inputs.docker_log`; the Grafana Logs panel can filter by `environment`, `container_name`, or any structured field.

Hot-path simulator events (`Received`, `Forwarded`) are at `Debug` level and suppressed by the default `Information` minimum — the counters carry that signal.

### Setting up the monitoring host

1. Copy `deploy/docker-compose.monitoring.yml` and `deploy/.env.monitoring` to a dedicated host.
2. Edit `.env.monitoring` — set `INFLUXDB_ADMIN_PASSWORD`, `INFLUXDB_TOKEN` (generate with `openssl rand -hex 32`), and `GRAFANA_ADMIN_PASSWORD`.
3. Start the stack:
   ```bash
   docker compose -f docker-compose.monitoring.yml --env-file .env.monitoring up -d
   ```
4. Grafana is available at `http://<host>:3000` (default credentials from `.env.monitoring`). The InfluxDB datasource and Swift Mediator dashboard are provisioned automatically.

### Connecting each environment

Add the following GitHub **org-level secrets** (shared across all environments):

| Secret | Value |
|--------|-------|
| `INFLUXDB_URL` | `http://<monitoring-host>:8086` |
| `INFLUXDB_TOKEN` | Token from `.env.monitoring` |

Add the following GitHub **org-level variables** (or per-environment if you use separate buckets):

| Variable | Default |
|----------|---------|
| `INFLUXDB_ORG` | `swift-mediator` |
| `INFLUXDB_BUCKET` | `mediator` |

The deploy workflow writes these into each environment's `.env` file. Telegraf picks them up on the next `docker compose up`.

### Docker socket permissions

The Telegraf container mounts `/var/run/docker.sock` to read container logs. On some hosts the docker socket is owned by a group other than `docker` (GID 999). If Telegraf cannot connect, add `group_add: ["<docker-gid>"]` to the telegraf service in the compose file, replacing `<docker-gid>` with the output of `stat -c '%g' /var/run/docker.sock` on the target host.

### Grafana dashboard

The provisioned **Swift Mediator** dashboard includes:

- Request rate and in-flight gauge
- Latency histogram p50/p95/p99 by outcome (success/timeout/error)
- Rejection rate broken down by reason
- Cross-instance completion ratio (measures active-active effectiveness)
- Bus reconnects, backplane relay failures, capture drops
- Simulator message rate and processing latency

All panels have an `environment` template variable — select one or multiple environments to compare them side-by-side.
