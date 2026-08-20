# Swift Mediator

A **lightweight, ultra-low-latency mediator microservice** that bridges HTTP-based load testing tools (k6, JMeter, Gatling) to asynchronous SWIFT financial-messaging vendor products, enabling true end-to-end latency and throughput measurement.

---

## Table of Contents

1. [Why This Exists — The Problem](#1-why-this-exists--the-problem)
2. [Domain Context — SWIFT, MT, MX, UETR](#2-domain-context--swift-mt-mx-uetr)
3. [Architecture Overview](#3-architecture-overview)
4. [End-to-End Request Flow](#4-end-to-end-request-flow)
5. [UETR Correlation — Why Not Broker Correlation IDs?](#5-uetr-correlation--why-not-broker-correlation-ids)
6. [Instance Affinity — The Multi-Instance Problem and Solution](#6-instance-affinity--the-multi-instance-problem-and-solution)
7. [Multiple Capture Queues](#7-multiple-capture-queues)
8. [Project Structure](#8-project-structure)
9. [Key Abstractions](#9-key-abstractions)
10. [Bus Providers](#10-bus-providers)
11. [Backplane Providers](#11-backplane-providers)
12. [SwiftMessagingHubSimulator](#12-swiftmessaginghubsimulator)
13. [API Reference](#13-api-reference)
14. [Configuration Reference](#14-configuration-reference)
15. [Observability](#15-observability)
16. [Local Development Quick Start](#16-local-development-quick-start)
17. [Deployment](#17-deployment)
18. [Performance](#18-performance)
19. [Design Decisions and Hard Rules](#19-design-decisions-and-hard-rules)

---

## 1. Why This Exists — The Problem

SWIFT vendor products (CGI GMM, SWIFT AMH, Intercope Box, etc.) are **asynchronous message-bus systems**: they receive a payment message on a queue, process it, and emit the result onto a different queue. They expose no HTTP API and no synchronous call/response interface.

Load testing tools like k6, JMeter, and Gatling speak HTTP. They need a synchronous call/response: send a request, receive a reply, measure the time. There is no built-in way to send a message to a queue, wait for a reply on a different queue, and tie them together — especially across multiple load-generator connections hitting multiple mediator instances.

**Swift Mediator solves this:** it exposes a single HTTP endpoint that accepts a payment message, injects it onto the vendor's inbound queue, waits for the vendor's reply on the capture queue, and returns the reply over HTTP with full latency measurement. From the load tool's perspective it is a normal HTTP call. Internally it is an async request/reply round-trip over a message bus, correlated by the UETR field that SWIFT mandates survives message transformation.

---

## 2. Domain Context — SWIFT, MT, MX, UETR

### MT and MX formats

SWIFT defines two message formats:

- **MT (Message Type)** — the legacy ISO 15022 format. Structured text blocks, e.g. `{3:{121:<uetr>}}{4:\n:20:REF001\n-}`. Used by older systems and still prevalent in production.
- **MX (Message XML)** — the modern ISO 20022 format. XML-based, namespace-qualified, e.g. pacs.008 for credit transfers. Mandated by SWIFT for new implementations.

The vendor products under test receive an inbound MT message, validate and transform it to MX, then emit the transformed MX message onto an outbound queue. This is the core business function being performance-tested.

### UETR — Unique End-to-end Transaction Reference

The **UETR** is a UUID v4 that SWIFT mandates on every payment. It is embedded in the MT message (Block 3, Field 121) and must survive transformation unchanged into the MX message (`<PmtId><UETR>` element).

| Format | Location | Example |
|--------|----------|---------|
| **MT** | Block 3, Field 121 | `{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}` |
| **MX** | `<PmtId><UETR>` (any namespace) | `<UETR>e23a4928-879e-4e44-b049-59eb16361a49</UETR>` |

The UETR is the **only** business-level field guaranteed to survive MT→MX transformation. It is therefore the only viable correlation key across the request/reply boundary.

### The Vendor Constraint

The vendor product being tested is a **transformer/forwarder, not an RPC responder**. It:

- Does **not** honour the messaging `reply-to` header
- Does **not** preserve broker-level correlation IDs
- Emits the transformed message to a **fixed pre-configured outbound queue** (or queues) regardless of where the inbound message came from

This constraint drives the entire architecture.

---

## 3. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        Load Testing Tool                        │
│                  (k6 / JMeter / Gatling / curl)                 │
└───────────────────────────┬─────────────────────────────────────┘
                            │  POST /v1/messages
                            │  { correlationKey, payload, format, timeout }
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                          nginx (load balancer)                  │
└──────┬──────────────────────┬──────────────────────┬────────────┘
       │                      │                      │
       ▼                      ▼                      ▼
┌────────────┐        ┌────────────┐        ┌────────────┐
│ Mediator 1 │        │ Mediator 2 │        │ Mediator 3 │
│            │        │            │        │            │
│ pending    │        │ pending    │        │ pending    │
│ { key→TCS} │        │ { key→TCS} │        │ { key→TCS} │
└─────┬──────┘        └─────┬──────┘        └─────┬──────┘
      │ publish              │ publish              │ publish
      ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                     INJECT QUEUE (shared)                       │
│          (RabbitMQ / IBM MQ — all instances publish here)       │
└─────────────────────────────────────┬───────────────────────────┘
                                      │
                                      ▼
                          ┌───────────────────────┐
                          │    VENDOR PRODUCT      │
                          │  (MT → MX transform)   │
                          │  CGI GMM / SWIFT AMH   │
                          │  Intercope Box / etc.  │
                          └──────────┬────────────┘
                                     │ emits MX reply
                                     ▼
┌─────────────────────────────────────────────────────────────────┐
│               CAPTURE QUEUE(S) (shared across all instances)    │
│         One queue or multiple if vendor routes by message type  │
└─────┬──────────────────────┬──────────────────────┬────────────┘
      │                      │                      │
      ▼  (any instance may   ▼  capture any reply)  ▼
┌────────────┐        ┌────────────┐        ┌────────────┐
│ Mediator 1 │        │ Mediator 2 │        │ Mediator 3 │
│ CaptureService: extract key → publish completion        │
└─────┬──────┘        └─────┬──────┘        └─────┬──────┘
      │                      │                      │
      └──────────────────────┼──────────────────────┘
                             │ Redis Pub/Sub broadcast
                             ▼
                    ┌─────────────────┐
                    │      Redis      │
                    │   (backplane)   │
                    └────────┬────────┘
         ┌──────────────────┼──────────────────┐
         ▼                  ▼                  ▼
   Mediator 1         Mediator 2         Mediator 3
   key mine?          key mine?          key mine?
   YES→complete       NO→ignore          NO→ignore
         │
         ▼
   HTTP 200 response
   { correlationKey, payload, latency }
```

---

## 4. End-to-End Request Flow

A single request passes through these steps in sequence:

**Step 1 — HTTP ingress**
The load tool posts to `POST /v1/messages` on the nginx load balancer. nginx routes to one of the mediator instances (round-robin or least-connections).

**Step 2 — Validation**
The mediator validates that `correlationKey` is non-empty and normalises it to lowercase. Returns `400` if empty or whitespace. The caller must embed this same key inside the payload so the extractor can recover it from the vendor's reply.

**Step 3 — Register pending request**
The mediator creates a `TaskCompletionSource<CapturedReply>` (always with `RunContinuationsAsynchronously`) and inserts it into a `ConcurrentDictionary<string, PendingRequest>` keyed by the correlation key. This is **in-memory only** — never stored in Redis or any external store.

**Step 4 — Inject**
The mediator publishes the caller-supplied MT or MX payload verbatim onto the inject queue. It does not modify, wrap, or re-encode the payload in any way.

**Step 5 — Await**
The mediator awaits the `TaskCompletionSource` with a timeout derived from the request or the configured default. The calling HTTP thread is returned to the thread pool — this is fully async, no thread is blocked.

**Step 6 — Vendor processes**
The vendor product reads the MT message from the inject queue, transforms it to MX (ISO 20022), and publishes the MX reply to the capture queue. The vendor does not know or care which mediator instance injected the message.

**Step 7 — Capture**
One of the mediator instances (not necessarily the one that injected) reads the MX reply from the capture queue. The `CaptureService` extracts the correlation key from the payload using the configured extractor (e.g. the `<UETR>` XML element by default, or a custom MT Block 3 field tag).

**Step 8 — Backplane publish**
The capturing instance publishes a `CompletionMessage { correlationKey, payload, capturedUtcTicks }` to the Redis Pub/Sub backplane channel. This is a **broadcast** — every mediator instance receives it.

**Step 9 — Backplane receive**
Every mediator instance receives the completion signal. Each checks its own in-memory pending dictionary: "is this key mine?" The owning instance finds the `TaskCompletionSource`, calls `TrySetResult`, and the awaiting HTTP handler resumes.

**Step 10 — HTTP response**
The mediator returns HTTP 200 with the MX payload, the correlation key, and the measured latency. Headers `X-Correlation-Key` and `X-Processing-Time-Ms` are also set.

---

## 5. UETR Correlation — Why Not Broker Correlation IDs?

This is the most important design decision in the system.

**Why broker correlation IDs don't work here:**

Both RabbitMQ and IBM MQ support a `CorrelationId` message property. Normally in a request/reply pattern you set `CorrelationId` on the outbound message, the responder copies it to the reply, and you match on it. This works when the responder is a service you wrote.

**The vendor product does not copy any broker property to the reply.** It constructs an entirely new MX message from the MT content. The new message has new headers, a new message ID, and no correlation ID. The only link between the inbound MT and the outbound MX that the vendor preserves is the business content — specifically the UETR, because SWIFT mandates it survives transformation.

**Why broker `reply-to` doesn't work either:**

Some patterns use a `reply-to` header to tell the responder which queue to publish to. Again, the vendor product does not honour this — it always publishes to its pre-configured outbound queue, regardless of what `reply-to` says.

**Why Redis keys or database rows don't work for the TCS:**

The `TaskCompletionSource` is a .NET object in the memory of a specific process. It cannot be serialised and stored externally — it is the mechanism that resumes the async execution context of the awaiting HTTP handler. It must live in the same process that received the HTTP request. Redis can relay the signal, but the TCS itself must stay local.

**The solution:**

1. Embed the UETR in the payload at injection time (the caller is responsible for this).
2. After transformation, extract the UETR from the MX reply by finding `<UETR>` in `<PmtId>` (namespace-agnostic local-name match — robust to schema version changes).
3. Use the UETR as the dictionary key for the pending request.
4. Use Redis Pub/Sub to relay the completion signal to whichever instance holds the TCS.

---

## 6. Instance Affinity — The Multi-Instance Problem and Solution

### The problem

With multiple mediator instances behind a load balancer, instance A may receive the HTTP request and register the TCS, but instance B (also consuming the capture queue) may read the vendor's reply first. Instance B has no TCS for that UETR — it is in instance A's memory. Without a solution, the reply is lost and the request times out.

### The solution — Redis Pub/Sub Completion Backplane

```
Instance A receives HTTP request → registers TCS for UETR in its local dict

Instance B captures the reply → extracts key → publishes to Redis:
  { correlationKey: "e23a...", payload: "<Document>...", capturedUtcTicks: 1234 }

Redis broadcasts to ALL instances:
  Instance A: key "e23a..." is in MY dict → TrySetResult → HTTP 200 fires
  Instance B: key "e23a..." is NOT in my dict → ignore
  Instance C: key "e23a..." is NOT in my dict → ignore
```

Key properties of this design:

- **No external state for correlation.** The TCS lives in memory. Redis only relays the notification, never stores it.
- **O(1) per completion.** Dictionary lookup is O(1). At 10,000 req/s each instance evaluates ~10,000 signals/s against a local hash table — negligible CPU.
- **No single point of failure for in-flight requests.** If instance B crashes after capturing but before publishing to Redis, the request on instance A times out gracefully. The TCS is always cleaned up in `finally`.
- **Scales linearly.** Adding a fourth instance means it subscribes to the same Redis channel and participates automatically with no configuration changes.

### InProcessCompletionBackplane (no Redis)

For single-instance deployments and CI/CD pipelines with no Redis, `InProcessCompletionBackplane` delivers completions directly within the same process. This is the default in `appsettings.json` and is used for all unit and integration tests.

---

## 7. Multiple Capture Queues

In some vendor deployments the outbound queue is not a single queue. The vendor platform may route replies to different queues depending on message type, message priority, or routing configuration. The mediator supports this transparently.

### How it works

`CAPTURE_QUEUE` accepts a **comma-separated list** of queue names:

```
CAPTURE_QUEUE=queue.pacs008,queue.pacs004,queue.camt054
```

Internally, each bus adapter fans out: for every queue in the list it opens an independent consumer (IBM MQ) or an independent AMQP channel (RabbitMQ). All consumers call the same `OnCaptured` handler, which performs the same UETR extraction and backplane publish regardless of which queue delivered the message.

The bounded relay channel that buffers messages between the raw consumer threads and the UETR-extraction loop is shared across all queues — there is one relay channel per mediator instance, not one per capture queue. This keeps the memory footprint flat and makes the back-pressure model consistent regardless of how many queues are configured.

The `CaptureService`, correlator, backplane, and HTTP handler have no knowledge of how many capture queues exist. The fan-out is entirely internal to the bus adapter.

### IBM MQ specifics

For IBM MQ, each queue gets `CaptureSessionCount` sessions (default 2). With 3 queues and `CaptureSessionCount=2`, the adapter opens 6 IBM MQ sessions at startup. Each session runs its own listener thread (IBM MQ XMS requirement: one thread per session). All 6 listeners write into the single shared relay channel.

### RabbitMQ specifics

For RabbitMQ, each queue gets one AMQP channel with prefetch count 100. Multiple channels on one TCP connection is normal and efficient — RabbitMQ multiplexes them. With 3 queues you get 3 AMQP channels on one connection.

### Single-queue backward compatibility

`CAPTURE_QUEUE=mediator.capture` (a single name with no comma) continues to work exactly as before.

---

## 8. Project Structure

```
Swift-Mediator/
│
├── src/
│   ├── Mediator.Api/               # ASP.NET Core 10 Minimal API host
│   │   ├── Program.cs              # DI wiring, endpoint definition, middleware
│   │   ├── Options/                # Typed configuration classes (BusOptions, MediatorOptions, etc.)
│   │   ├── Services/               # BackgroundServices: CaptureService, GracefulShutdownService
│   │   │                           # Bus initializers: RabbitMqBusInitializer, IbmMqBusInitializer
│   │   ├── Observability/          # LoggerMessage source-gen for hot-path logs
│   │   └── appsettings*.json       # Layered configuration (json → env vars)
│   │
│   ├── Mediator.Core/              # Domain model — zero infrastructure dependencies
│   │   ├── Abstractions/           # IInjectBus, ICaptureBus, IMessageBus, ICompletionBackplane,
│   │   │                           # ICorrelationKeyExtractor, IRequestReplyCorrelator
│   │   ├── Backplane/              # InProcessCompletionBackplane
│   │   ├── Correlator/             # RequestReplyCorrelator (in-memory ConcurrentDictionary)
│   │   ├── Domain/                 # BusMessage, PendingRequest, CapturedReply, CompletionMessage
│   │   └── Extractors/             # MtCorrelationKeyExtractor, MxCorrelationKeyExtractor, CompositeCorrelationKeyExtractor
│   │
│   └── Mediator.Infrastructure/    # Infrastructure adapters — depends on Core, no Api
│       ├── Bus/                    # InMemoryMessageBus, RabbitMqMessageBus,
│       │                           # IbmMqMessageBus, KafkaInjectBus, KafkaCaptureBus
│       ├── Backplane/              # RedisCompletionBackplane
│       └── Observability/          # InfrastructureLog (LoggerMessage source-gen)
│
├── tests/
│   ├── Mediator.Tests/             # Unit tests — no external dependencies
│   │   ├── Correlator/             # RequestReplyCorrelator behaviour
│   │   ├── Extractors/             # MT and MX correlation key extraction, edge cases
│   │   └── Backplane/              # InProcessCompletionBackplane
│   │
│   ├── Mediator.Tests.Integration/ # Integration tests — InMemory bus + InProcess backplane
│   │   ├── SingleInstance/         # End-to-end round-trip (no external deps)
│   │   ├── Backplane/              # Multi-instance active-active proof (in-process)
│   │   ├── Bus/                    # RabbitMQ and IBM MQ bus tests (skipped if broker absent)
│   │   ├── Api/                    # HTTP endpoint behaviour
│   │   ├── Resilience/             # Chaos / fault injection tests
│   │   └── Observability/          # Metrics endpoint
│   │
│   └── Mediator.Tests.Performance/ # Load tests via NBomber (requires RUN_PERF=1)
│       ├── Scenarios/              # SingleInstanceLoadTest, MultiInstanceLoadTest
│       └── Harness/                # InProcessWebHost, SharedBroadcastBackplane
│
├── tools/
│   ├── SwiftMessagingHubSimulator/ # Vendor hub stand-in for test environments
│   └── NullSink/                   # Zero-latency calibration sink
│
├── deploy/
│   ├── docker-compose.test.yml     # Test VM: 5 mediators + 5 simulators + RabbitMQ + Redis + nginx
│   ├── docker-compose.vendor.yml   # Vendor VMs: 3 mediators + Redis + nginx (no simulator)
│   ├── docker-compose.monitoring.yml # InfluxDB + Grafana + Telegraf (monitoring host)
│   ├── nginx.conf                  # Upstream configuration for mediator instances
│   └── telegraf.conf               # Metrics + log collection → InfluxDB
│
├── k8s/                            # Kubernetes manifests (kept for reference; lab runs Compose)
├── docs/                           # Deployment, CI/CD, and calibration documentation
├── k6/                             # k6 load test script
├── .github/workflows/              # build.yml, deploy.yml, preflight.yml
├── Directory.Build.props           # Solution-wide: nullable, warnings-as-errors, C# latest
├── global.json                     # SDK pin: 10.0.400
└── Mediator.slnx
```

### Layer rules

| Layer | May depend on | May not depend on |
|---|---|---|
| `Mediator.Core` | Nothing | Infrastructure, broker libraries, Redis |
| `Mediator.Infrastructure` | `Mediator.Core` | `Mediator.Api` |
| `Mediator.Api` | `Mediator.Core`, `Mediator.Infrastructure` | Broker types directly (uses abstractions) |
| Tests | Only layers they exercise | — |

---

## 9. Key Abstractions

### `IInjectBus`

Publishes outbound messages onto the inject queue.

```csharp
ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken);
IReadOnlyList<string> InjectDestinations { get; }  // one or two queue/topic names
bool IsReady { get; }
```

### `ICaptureBus`

Consumes inbound replies from the capture queue(s).

```csharp
Task StartCaptureConsumerAsync(
    Func<BusMessage, CancellationToken, Task> handler,
    CancellationToken cancellationToken);
IReadOnlyList<string> CaptureDestinations { get; }  // one or more queue/topic names
bool IsReady { get; }
```

### `IMessageBus`

Combines both sides. `InMemoryMessageBus` and `RabbitMqMessageBus` and `IbmMqMessageBus` implement this. Kafka uses separate `KafkaInjectBus` and `KafkaCaptureBus`.

### `ICompletionBackplane`

Publishes and subscribes to completion signals.

```csharp
Task PublishCompletionAsync(CompletionMessage message, CancellationToken ct);
Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken ct);
bool IsReady { get; }
```

Implementations: `InProcessCompletionBackplane` (single-instance / CI), `RedisCompletionBackplane` (multi-instance production).

### `ICorrelationKeyExtractor`

Extracts the correlation key from a raw message body.

```csharp
bool TryExtract(ReadOnlySpan<byte> body, MessageFormat format, out string? key);
```

Implementations: `MtCorrelationKeyExtractor` (configurable Block 3 field tag, default `121`), `MxCorrelationKeyExtractor` (configurable XML local-name match, default `UETR`), `CompositeCorrelationKeyExtractor` (tries each extractor in order). Registered as a composite in DI.

### `IRequestReplyCorrelator`

Owns the in-memory pending request dictionary.

```csharp
Task<CapturedReply> RegisterAsync(string key, TimeSpan timeout, CancellationToken ct);
bool TryComplete(string key, CapturedReply reply);
int PendingCount { get; }
```

The TCS is always created with `TaskCreationOptions.RunContinuationsAsynchronously`. The pending entry is always removed in `finally` — on success, timeout, cancellation, or error.

---

## 10. Bus Providers

### InMemory (default for local dev and CI)

An in-process implementation with two bounded `System.Threading.Channels`. The inject channel and capture channel are connected internally by `RunVendorSimulationAsync` which echoes an MX reply for every MT injected, extracting the UETR and embedding it in the reply. No broker required. Used by all CI pipelines.

**When to use:** local development, CI/CD, initial deployment smoke tests, unit and integration tests.

### RabbitMQ

Uses the official `RabbitMQ.Client` library. One long-lived connection with automatic recovery enabled. Publisher confirms are enabled on the publish channel for delivery guarantee. The capture consumer uses `AsyncEventingBasicConsumer` with prefetch count 100 per queue, async ack/nack.

**Connection:** single TCP connection, one AMQP channel for publish, one AMQP channel per capture queue.
**When to use:** test VMs where the simulator co-runs alongside the mediator. Easy to operate, management UI at `:15672`.

### IBM MQ

Uses IBM's XMS .NET client library. One `IConnection` per instance with the built-in client reconnect option (`WMQ_CLIENT_RECONNECT`) enabled. The connection is created in `InitializeAsync` with a background reconnect probe loop that retries every 5 seconds if the connection is lost.

**Startup behaviour:** `StartCaptureConsumerAsync` waits in a loop until the connection is established. This means if IBM MQ is unreachable at startup, the service keeps retrying rather than crashing — once the connection comes up the capture consumers start automatically.

**Sessions:** `CaptureSessionCount` sessions per capture queue (default 2). IBM MQ XMS requires one thread per session. Each session registers a `MessageListener` that writes raw bytes into a shared bounded relay channel. A single reader loop processes the relay channel, decoupling the IBM MQ listener threads from UETR extraction and backplane publishing.

**When to use:** vendor VMs connecting to real SWIFT vendor infrastructure (Intercope, CGI, SWIFT AMH).

### Kafka (inject-only)

Uses `Confluent.Kafka`. Only the inject side is implemented as Kafka; the capture side can be Kafka too via `KafkaCaptureBus`. The capture bus subscribes to one or more topics using Kafka's native multi-topic `Subscribe`. Consumer group is shared across all mediator instances so they compete on the same partitions.

**Note:** Kafka is listed as out-of-scope for the primary lab use case but the adapters are present and functional for environments that use Kafka instead of IBM MQ or RabbitMQ.

### Split-bus configuration

The inject and capture sides can use **different providers**:

```
BUS_PROVIDER=IbmMq           # both sides default to IBM MQ
BUS_INJECT_PROVIDER=IbmMq    # override inject side only
BUS_CAPTURE_PROVIDER=Kafka   # override capture side only
```

This is useful when the vendor receives messages via IBM MQ but routes replies to a Kafka topic, or when a migration is in progress.

---

## 11. Backplane Providers

### InProcessCompletionBackplane

Delivers completions within the same process using a local subscriber list. All publish/subscribe calls are in-process with no network round-trip. Used for single-instance deployments and all CI pipelines.

**Limitation:** completions only reach the instance that captured them. If another instance registered the TCS, it will never complete and the request times out. Correct for single-instance; incorrect for multi-instance.

### RedisCompletionBackplane

Uses StackExchange.Redis with a single multiplexed `IConnectionMultiplexer` (one TCP connection per instance, shared across all pub/sub and any future key-value operations). Completions are published to a Redis channel (default `mediator:completions`) and broadcast to every subscriber.

Every mediator instance subscribes to the same channel. On each completion received, it does a local dictionary lookup — if the correlation key belongs to this instance, it completes the TCS; otherwise it ignores the signal. At 10,000 req/s with 5 instances, each instance evaluates 10,000 signals per second, each being an O(1) dictionary lookup.

**Required for multi-instance active-active deployments.**

---

## 12. SwiftMessagingHubSimulator

The simulator stands in for the vendor product during test-environment deployments and local development. It reads MT messages from the inject queue, applies a configurable latency, and writes an MX reply (carrying the same UETR in `<PmtId><UETR>`) to the capture queue.

### What it simulates

```
Inject queue → [latency: MinLatencyMs to MaxLatencyMs ms] → Capture queue
               │
               MT body in → extract UETR → build minimal MX reply → emit
```

The simulator does not validate the full MT structure. It extracts the UETR from Block 3 Field 121, constructs a minimal but valid pacs.008 XML envelope with the UETR in `<PmtId><UETR>`, and publishes it. This is sufficient for mediator correlation testing.

### Deployment

On the test VM the simulator runs as **five competing instances** (`simulator-1` through `simulator-5`) alongside five mediator instances. All share the same RabbitMQ inject queue and capture queue. This creates a realistic competing-consumer scenario: any simulator instance may pick up any injected message and any mediator instance may pick up any reply — proving the backplane routing works correctly.

On vendor VMs (`env-intercope`, `env-swift`, `env-cgi`) the simulator is **not deployed** — the real vendor product takes that role.

### Configuration

| Variable | Default | Description |
|---|---|---|
| `Simulator__ConnectionString` | `amqp://guest:guest@localhost:5672` | RabbitMQ AMQP URI |
| `Simulator__InjectQueue` | `mediator.inject` | Queue to consume from (must match mediator inject queue) |
| `Simulator__CaptureQueue` | `mediator.capture` | Queue to publish to (must match mediator capture queue) |
| `Simulator__ConsumerCount` | `4` | Concurrent consumer goroutines (1–32) |
| `Simulator__MinLatencyMs` | `0` | Minimum simulated processing time per message |
| `Simulator__MaxLatencyMs` | `0` | Maximum simulated processing time per message |

**Tuning:** raise `ConsumerCount` if the inject queue grows faster than the simulator drains it (simulator is the bottleneck). Set `MinLatencyMs` / `MaxLatencyMs` to match the SLA range you expect from the real vendor — e.g. `Min=50, Max=300` gives a wide spread exercising mediator timeout handling.

---

## 13. API Reference

### `POST /v1/messages`

Submit a message for async mediation.

**Request body (JSON):**

```json
{
  "payload": "{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}{4:\n:20:REF001\n:32A:260101USD1000,00\n-}",
  "format": "mt",
  "timeout": "00:00:10"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `payload` | string | Yes | Pre-built MT or MX message body. Injected verbatim — mediator does not modify it. The correlation key is extracted from this payload. |
| `format` | string | No | `"mt"` (default) or `"mx"`. Case-insensitive. Returns `400` if any other value is supplied. |
| `timeout` | TimeSpan | No | Per-request timeout as `hh:mm:ss` or `hh:mm:ss.fff`. Clamped to `Mediator:MaxTimeoutMs`. Defaults to `Mediator:DefaultTimeoutMs`. |

**Response (200 OK):**

```json
{
  "correlationKey": "e23a4928-879e-4e44-b049-59eb16361a49",
  "payload": "<?xml version=\"1.0\"?><Document>...<UETR>e23a4928...</UETR>...</Document>",
  "latency": "00:00:00.0423500"
}
```

**Response headers:**

| Header | Value |
|---|---|
| `X-Correlation-Key` | The correlation key, echoed for tracing |
| `X-Processing-Time-Ms` | End-to-end latency in milliseconds |

**Error responses:**

| Status | Condition |
|---|---|
| `400` | Invalid `format` value, empty payload, key could not be extracted from payload, or duplicate key already in-flight |
| `429` | `MaxPendingRequests` reached — server saturated, retry |
| `503` | Bus or backplane not connected, or server shutting down |
| `504` | Vendor did not reply within the timeout |

### Other endpoints

| Endpoint | Description |
|---|---|
| `GET /health/live` | Liveness probe — returns 200 with no dependency checks. Used by Docker healthcheck and K8s liveness probe. |
| `GET /health/ready` | Readiness probe — checks bus connected, backplane connected, pending count below limit. Used by K8s readiness probe and nginx `depends_on`. |
| `GET /metrics` | Prometheus metrics scraping endpoint (OpenTelemetry). |
| `GET /scalar/v1` | Interactive API docs — Development environment only. |
| `GET /openapi/v1.json` | OpenAPI spec — Development environment only. |

---

## 14. Configuration Reference

Configuration layers (last wins):
1. `appsettings.json` — base values and full comments
2. `appsettings.{ASPNETCORE_ENVIRONMENT}.json` — environment overrides (Development, Production)
3. Environment variables — deployment-time values, using `__` as hierarchy separator

Example: `Bus__IbmMq__Password=secret` maps to `Bus → IbmMq → Password`.

### Mediator

| Key | Default | Description |
|---|---|---|
| `Mediator:DefaultTimeoutMs` | `30000` | How long to wait for the vendor reply when the caller does not supply a timeout. |
| `Mediator:MaxTimeoutMs` | `60000` | Hard ceiling on caller-supplied timeouts. Values above this are silently clamped. |
| `Mediator:MaxPendingRequests` | `10000` | Maximum in-flight requests per instance. Requests above this are rejected with 429. |
| `Mediator:ShutdownDrainTimeoutMs` | `30000` | How long graceful shutdown waits for in-flight requests to complete before forcibly closing bus connections. |

### Bus

| Key | Default | Description |
|---|---|---|
| `Bus:Provider` | `InMemory` | Default bus adapter for both inject and capture sides. Values: `InMemory`, `RabbitMq`, `IbmMq`, `Kafka`. |
| `Bus:InjectProvider` | *(absent)* | Overrides `Provider` for the inject (outbound) side only. |
| `Bus:CaptureProvider` | *(absent)* | Overrides `Provider` for the capture (inbound) side only. |
| `Bus:ConnectionString` | `amqp://guest:guest@localhost:5672` | AMQP connection URI for RabbitMQ. Supply credentials via env var in production. |
| `Bus:InjectQueue` | `mediator.inject` | Default inject queue — used for all messages when the format-specific overrides below are absent. |
| `Bus:MtInjectQueue` | *(absent)* | Optional. When set, MT messages are published here instead of `Bus:InjectQueue`. |
| `Bus:MxInjectQueue` | *(absent)* | Optional. When set, MX messages are published here instead of `Bus:InjectQueue`. |
| `Bus:CaptureQueue` | `mediator.capture` | Queue(s) the mediator consumes replies from. **Comma-separated for multiple queues:** `queue.a,queue.b,queue.c`. Must match what the vendor publishes to. |

### Bus — IBM MQ

Only read when `Bus:Provider` (or `Bus:CaptureProvider`) is `IbmMq`.

| Key | Default | Description |
|---|---|---|
| `Bus:IbmMq:Host` | `localhost` | Hostname or IP of the IBM MQ queue manager. |
| `Bus:IbmMq:Port` | `1414` | IBM MQ listener port. |
| `Bus:IbmMq:Channel` | `DEV.APP.SVRCONN` | Server-connection channel name. |
| `Bus:IbmMq:QueueManager` | `QM1` | Queue manager name. |
| `Bus:IbmMq:UserId` | `app` | Application user ID. |
| `Bus:IbmMq:Password` | *(empty)* | IBM MQ password. Always supply via env var `Bus__IbmMq__Password`. |
| `Bus:IbmMq:CaptureSessionCount` | `2` | Number of concurrent capture sessions **per capture queue**. IBM MQ XMS requires one thread per session. Raise this if capture throughput is the bottleneck. |

### Bus — Kafka

Only read when `Bus:InjectProvider` or `Bus:CaptureProvider` is `Kafka`.

| Key | Default | Description |
|---|---|---|
| `Bus:Kafka:BootstrapServers` | `localhost:9092` | Comma-separated Kafka broker addresses. |
| `Bus:Kafka:InjectTopic` | `mediator.inject` | Topic for outbound messages. |
| `Bus:Kafka:CaptureTopic` | `mediator.capture` | Topic(s) for inbound replies. Comma-separated for multiple topics. |
| `Bus:Kafka:ConsumerGroup` | `mediator` | All instances must share the same group to compete as consumers. |
| `Bus:Kafka:Acks` | `all` | Producer acknowledgement: `all` waits for all in-sync replicas. |
| `Bus:Kafka:LingerMs` | `5` | Producer batch linger time (0–1000 ms). |
| `Bus:Kafka:BatchSize` | `65536` | Producer max bytes per batch per partition. |
| `Bus:Kafka:CompressionType` | `snappy` | Producer compression. |
| `Bus:Kafka:SessionTimeoutMs` | `30000` | Consumer session timeout. |
| `Bus:Kafka:MaxPollIntervalMs` | `300000` | Max time between consumer polls before eviction. |
| `Bus:Kafka:AutoCommitIntervalMs` | `1000` | How often stored offsets are committed. |

### Backplane

| Key | Default | Description |
|---|---|---|
| `Backplane:Provider` | `InProcess` | `InProcess` (single-instance / CI) or `Redis` (multi-instance production). |
| `Backplane:ConnectionString` | `localhost:6379` | StackExchange.Redis connection string. Only read when `Provider=Redis`. |
| `Backplane:Channel` | `mediator:completions` | Redis Pub/Sub channel name. All instances must share the same value. |
| `Backplane:PerInstanceChannel` | `false` | Advanced: scope backplane to per-instance channels. Leave `false` for standard broadcast. |

### Correlation

| Key | Default | Description |
|---|---|---|
| `Correlation:MtFieldTag` | `121` | Block 3 field tag to read from MT messages. `121` is the SWIFT UETR tag. Change to `108` for end-to-end reference or any other Block 3 tag. Env var: `CORRELATION__MT_FIELD_TAG`. |
| `Correlation:MxElementName` | `UETR` | XML element local-name to extract from MX messages. Matched namespace-agnostically. Env var: `CORRELATION__MX_ELEMENT_NAME`. |

### Log levels (runtime control)

Set these via GitHub Environment variables to change log verbosity without rebuilding:

| Variable | Default | Description |
|---|---|---|
| `LOG_LEVEL` | `Warning` | Serilog default minimum level for all namespaces. |
| `LOG_LEVEL_MEDIATOR` | `Warning` | Override for all `Mediator.*` namespaces (Api, Core, Infrastructure). Set to `Debug` temporarily to see full exception details from bus adapters. |

These map to `Serilog__MinimumLevel__Default` and `Serilog__MinimumLevel__Override__Mediator` inside the container.

---

## 15. Observability

All environments ship metrics and structured logs to a single central **InfluxDB + Grafana** instance that lives outside any vendor environment. Each environment runs a **Telegraf sidecar** that collects data locally and pushes to the central store, tagged with the environment name.

### Metrics

Emitted via OpenTelemetry from the `Mediator` meter and scraped by Telegraf's `inputs.prometheus` from `/metrics`.

| Metric | Type | Description |
|---|---|---|
| `mediator.requests.started` | counter | Total requests received |
| `mediator.requests.succeeded` | counter | Vendor replies returned successfully |
| `mediator.requests.timedout` | counter | Vendor did not reply within timeout |
| `mediator.requests.failed` | counter | Internal errors |
| `mediator.requests.rejected` | counter | Rejected before processing (tag: `reason`) |
| `mediator.requests.latency.ms` | histogram | End-to-end latency (tag: `outcome`) |
| `mediator.requests.inflight` | gauge | Currently pending requests per instance |
| `mediator.backplane.relays` | counter | Completion signals published to Redis |
| `mediator.backplane.relay.failed` | counter | Failed Redis publish attempts |
| `mediator.backplane.completions.received` | counter | Completion signals received from Redis |
| `mediator.backplane.completions.local` | counter | Completions resolved on this instance |
| `mediator.captures.dropped` | counter | Messages dropped due to full relay channel |
| `mediator.captures.extraction_failed` | counter | Messages discarded — correlation key could not be extracted |
| `mediator.bus.reconnects` | counter | Bus connection recovery events |
| `simulator.messages.received` | counter | MT messages consumed by the simulator |
| `simulator.messages.forwarded` | counter | MX replies published by the simulator |
| `simulator.messages.failed` | counter | Simulator processing failures |
| `simulator.processing.latency.ms` | histogram | Simulated per-message latency |
| `simulator.bus.reconnects` | counter | Simulator bus recovery events |

**Rejection reasons** (tag on `mediator.requests.rejected`): `invalid_correlation_key`, `empty_payload`, `duplicate_key`, `shutting_down`, `bus_unavailable`, `saturated`.

### Logs

Serilog writes structured text to stdout. Telegraf's `inputs.docker_log` reads container stdout via the Docker socket and ships to InfluxDB. **The Serilog log level directly controls what ends up in InfluxDB** — setting `LOG_LEVEL_MEDIATOR=Warning` means only Warning/Error/Fatal lines are stored.

Every log line carries:
- `InstanceId` — unique per pod/container
- `Environment` — from `ENVIRONMENT_NAME` env var

Every log line within a request additionally carries:
- `CorrelationKey` — via ASP.NET Core log scope

### Grafana dashboard

The provisioned **Swift Mediator** dashboard includes:
- Request rate and in-flight gauge
- Latency histogram p50/p95/p99 by outcome
- Rejection breakdown by reason
- Cross-instance completion ratio (active-active effectiveness)
- Bus reconnects, relay failures, capture drops
- Simulator rate and processing latency
- All panels filterable by `environment` template variable

### Setting up the monitoring host

```bash
# Copy monitoring compose and env template to a dedicated host
cp deploy/docker-compose.monitoring.yml /opt/monitoring/
cp deploy/.env.monitoring /opt/monitoring/

# Edit .env.monitoring — set passwords and tokens
# Then start
docker compose -f /opt/monitoring/docker-compose.monitoring.yml \
               --env-file /opt/monitoring/.env.monitoring up -d
```

Add to GitHub as **org-level secrets** (shared by all environments):

| Secret | Value |
|---|---|
| `INFLUXDB_URL` | `http://<monitoring-host>:8086` |
| `INFLUXDB_TOKEN` | Token from `.env.monitoring` |

---

## 16. Local Development Quick Start

### Prerequisites

- .NET SDK 10.0.400 (pinned in `global.json`)
- Docker Desktop (for RabbitMQ + Redis)

### Option A — InMemory bus (no Docker required)

```bash
# Build
dotnet build

# Unit tests (no external deps)
dotnet test tests/Mediator.Tests

# Integration tests (no external deps — uses InMemory bus + InProcess backplane)
dotnet test tests/Mediator.Tests.Integration

# Run the API (InMemory bus auto-simulates vendor replies)
dotnet run --project src/Mediator.Api

# Test a round-trip (open another terminal)
KEY=$(python3 -c "import uuid; print(uuid.uuid4())")
curl -s -X POST http://localhost:5000/v1/messages \
  -H 'Content-Type: application/json' \
  -d "{\"payload\":\"{3:{121:$KEY}}{4:\n-}\",\"format\":\"mt\"}" | jq .
```

### Option B — RabbitMQ + Redis + Simulator

```bash
# Start RabbitMQ and Redis
docker compose up -d

# Terminal 1 — mediator
Bus__Provider=RabbitMq Backplane__Provider=Redis \
  dotnet run --project src/Mediator.Api

# Terminal 2 — simulator (stands in for the vendor)
dotnet run --project tools/SwiftMessagingHubSimulator -c Release

# Test
KEY=$(python3 -c "import uuid; print(uuid.uuid4())")
curl -s -X POST http://localhost:5000/v1/messages \
  -H 'Content-Type: application/json' \
  -d "{\"payload\":\"{3:{121:$KEY}}{4:\n-}\",\"format\":\"mt\"}" | jq .
```

### Option C — Against IBM MQ (vendor environment)

Set the IBM MQ variables and switch the provider:

```bash
Bus__Provider=IbmMq \
Bus__IbmMq__Host=10.0.0.4 \
Bus__IbmMq__Channel=MY.CHANNEL \
Bus__IbmMq__QueueManager=QMGR1 \
Bus__IbmMq__UserId=appuser \
Bus__IbmMq__Password=secret \
Bus__InjectQueue=INJECT.QUEUE \
Bus__MtInjectQueue=MT.INJECT.QUEUE \
Bus__MxInjectQueue=MX.INJECT.QUEUE \
Bus__CaptureQueue=CAPTURE.QUEUE \
Backplane__Provider=Redis \
  dotnet run --project src/Mediator.Api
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

### Performance tests (NBomber, requires `RUN_PERF=1`)

```bash
RUN_PERF=1 dotnet test tests/Mediator.Tests.Performance
```

---

## 17. Deployment

### Environments

| Environment | Target VM | Compose template | Bus | Simulator |
|---|---|---|---|---|
| `env-test` | Test VM | `docker-compose.test.yml` | RabbitMQ | Yes — 5 simulator instances |
| `env-swift` | SWIFT vendor VM | `docker-compose.vendor.yml` | IBM MQ | No — real vendor product |
| `env-intercope` | Intercope vendor VM | `docker-compose.vendor.yml` | IBM MQ | No — real vendor product |
| `env-cgi` | CGI vendor VM | `docker-compose.vendor.yml` | IBM MQ | No — real vendor product |

### GitHub Workflows

**`build`** — triggers on push to `main`. Builds, runs unit + integration tests, pushes `swift-mediator:<sha>` and `swift-simulator:<sha>` to Azure Container Registry.

**`deploy`** — manual (`workflow_dispatch`). Takes `environments` (comma-separated) and `image_tag` (12-char SHA from build). SSHes into target VM via self-hosted runner, writes `.env` file, pulls images, runs `docker compose up`.

**`preflight`** — run once before first deploy to a host. Checks tooling, credentials, registry access, and port availability without changing anything.

### Deploying

```
GitHub → Actions → deploy → Run workflow
  environments: env-intercope
  image_tag:    c5dab35f747a
```

For multiple environments in one run:
```
  environments: env-swift,env-intercope,env-cgi
```

### Required GitHub configuration

**Repository-level:**

| Kind | Name |
|---|---|
| Variable | `ACR_LOGIN_SERVER` |
| Secret | `ACR_USERNAME`, `ACR_PASSWORD` |

**Per environment:**

| Kind | Name | Default | Purpose |
|---|---|---|---|
| Variable | `VM_HOST` | — | Private IP of target VM |
| Variable | `VM_USER` | — | SSH user |
| Variable | `HOST_PORT` | `8080` | nginx listen port |
| Variable | `BUS_PROVIDER` | `IbmMq` (vendor) | Bus adapter |
| Variable | `INJECT_QUEUE` | `mediator.inject` | Default inject queue (all formats when format-specific vars are absent) |
| Variable | `MT_INJECT_QUEUE` | *(absent)* | Optional. MT-only inject queue — falls back to `INJECT_QUEUE` when not set |
| Variable | `MX_INJECT_QUEUE` | *(absent)* | Optional. MX-only inject queue — falls back to `INJECT_QUEUE` when not set |
| Variable | `CAPTURE_QUEUE` | `mediator.capture` | Capture queue name(s) — comma-separated for multiple |
| Variable | `IBM_MQ_HOST` | — | IBM MQ hostname or IP |
| Variable | `IBM_MQ_PORT` | `1414` | IBM MQ port |
| Variable | `IBM_MQ_CHANNEL` | `DEV.APP.SVRCONN` | Server-connection channel |
| Variable | `IBM_MQ_QUEUE_MANAGER` | `QM1` | Queue manager name |
| Variable | `IBM_MQ_USER_ID` | `app` | IBM MQ user |
| Variable | `IBM_MQ_CAPTURE_SESSION_COUNT` | `2` | Sessions per capture queue |
| Variable | `LOG_LEVEL` | `Warning` | Serilog default level |
| Variable | `LOG_LEVEL_MEDIATOR` | `Warning` | Serilog level for Mediator.* namespaces |
| Secret | `VM_SSH_KEY` | — | Private key for SSH |
| Secret | `IBM_MQ_PASSWORD` | — | IBM MQ password |
| Secret | `MQ_CONNECTION_STRING` | — | RabbitMQ AMQP URI (test env) |

**Org-level secrets (shared by all environments):**

| Secret | Value |
|---|---|
| `INFLUXDB_URL` | `http://<monitoring-host>:8086` |
| `INFLUXDB_TOKEN` | InfluxDB API token |

### Vendor environment setup progression

Deploy the same image through three stages — each stage proves one more layer:

| Stage | `BUS_PROVIDER` | What it proves |
|---|---|---|
| 1 | *(unset — InMemory)* | Containers start, nginx routes, health endpoints respond |
| 2 | `RabbitMq` | Full message flow with RabbitMQ |
| 3 | `IbmMq` | IBM MQ reachable, credentials valid, UETR survives MT→MX |

### Rolling back

Redeploy the previous image tag — the tag is the 12-character commit SHA. No in-place mutation.

---

## 18. Performance

### NFR targets

| # | NFR | Target |
|---|---|---|
| N1 | Throughput | ≥ 10,000 req/s aggregate (multi-instance) |
| N2 | Mediator-added latency | p99 < 5 ms (excluding bus + vendor processing) |
| N3 | Active-active | Cross-instance completions with zero extra affinity config |

### Tuning applied

| Optimisation | Where |
|---|---|
| `TaskCreationOptions.RunContinuationsAsynchronously` on every TCS | `RequestReplyCorrelator` |
| `ThreadPool.SetMinThreads(max(32, cores×8), …)` | `Program.cs` |
| Server GC + no DATAS (`GarbageCollectionAdaptationMode=0`) | `Mediator.Api.csproj` + Docker env |
| `System.Threading.Channels` for all cross-thread message passing (bounded, `DropWrite`) | `CaptureService`, `IbmMqMessageBus`, `KafkaCaptureBus` |
| `LoggerMessage` source generation — no allocation on hot-path logs | `MediatorLog`, `InfrastructureLog` |
| `System.Text.Json` source generation | `ApiJsonContext` |
| `ConfigureAwait(false)` throughout Core and Infrastructure | All async code |
| Single multiplexed Redis connection (StackExchange.Redis) | `Program.cs` |
| Long-lived pooled bus connections — never per-request | All bus adapters |
| `ReadOnlyMemory<byte>` / `ReadOnlySpan<byte>` for zero-copy message passing | `BusMessage`, relay channels |

### Calibration results (local, laptop — for reference only)

These numbers are from a 12-core Apple M4 Pro running all services locally. They prove the architecture is sound but are not production figures.

| Config | Sustained RPS | p99 ms |
|---|---|---|
| 1 mediator, NullSink, 2 connections | ~1,275 | ~2 ms |
| 2 mediators, 2 NullSinks, Redis backplane | ~1,808 | ~7 ms |

Cross-instance completion works: with 2 mediators and 2 sinks, 21,885 completions routed correctly with zero errors.

See `docs/calibration-baseline.md` for the full methodology and tables.

---

## 19. Design Decisions and Hard Rules

These rules are non-negotiable. Any change that touches them requires explicit review.

### TCS creation

Every `TaskCompletionSource` must be created with `TaskCreationOptions.RunContinuationsAsynchronously`. Without this flag, continuations run synchronously on the thread calling `TrySetResult` — in this case the Redis subscriber thread or the IBM MQ listener thread — which would block the subscriber and create latency spikes. There are no exceptions to this rule.

### TCS completion

Only `TrySetResult`, `TrySetException`, `TrySetCanceled` — never the non-`Try` variants. The `Try` variants are safe to call from any thread any number of times; the non-`Try` variants throw if called twice or after cancellation.

### Pending dict cleanup

The pending entry for a UETR must be removed in `finally` regardless of outcome — success, timeout, client cancel, exception, shutdown. A leaked entry wastes memory and means the port capacity counter is wrong. `RequestReplyCorrelator` handles this in the registered `CancellationToken` callback.

### No blocking on the hot path

No `.Result`, `.Wait()`, `.GetAwaiter().GetResult()`, `lock`, or `Task.Run` to fake async on the request path or the capture/backplane callback path. Every operation is truly async end-to-end.

### Correlation state stays in memory

The `ConcurrentDictionary<string, PendingRequest>` is in-memory per instance. Never Redis, never a database. Redis relays the signal; it never stores the TCS or the request state.

### Caller supplies the UETR

The UETR is validated as UUID v4 and normalised to lowercase on input. The mediator never generates or modifies the UETR. If the caller does not embed the same UETR in the payload, the UETR extractor will fail to find it in the reply and `CapturesExtractionFailed` will increment.

### No broker types in Api or Core

`IBM.XMS`, `RabbitMQ.Client`, `Confluent.Kafka`, and `StackExchange.Redis` types may not appear in `Mediator.Api` or `Mediator.Core`. They are confined to `Mediator.Infrastructure`. This keeps the domain model clean and makes adapter replacement straightforward.

### Bounded channels everywhere

Every `System.Threading.Channel` in the system is bounded with a documented capacity. Unbounded channels are not used. The relay channel in `IbmMqMessageBus` and `KafkaCaptureBus` uses `DropWrite` with a metric increment to prevent back-pressure from blocking the listener threads. The `CaptureService` relay uses `DropWrite` for the same reason.

### Capture consumer does minimal work

The message listener callbacks (IBM MQ `MessageListener`, RabbitMQ `ReceivedAsync`) do only: extract bytes, write to relay channel, return. All UETR extraction, backplane publishing, and any other logic happen on the relay channel reader, not the listener thread.
