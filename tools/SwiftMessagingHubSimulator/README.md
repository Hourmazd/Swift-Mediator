# SwiftMessagingHubSimulator

Stands in for a SWIFT vendor messaging hub during development and load testing on the test environment. Reads MT messages from the inject queue, applies a configurable per-message latency, then writes a minimal MX reply — carrying the same UETR in `<PmtId><UETR>` — to the capture queue.

**Not deployed on vendor environments** (`env-intercope`, `env-swift`, `env-cgi`). On those environments the real vendor product fills this role.

---

## How It Works

```
Inject queue
    │
    │  (competing consumers — ConsumerCount goroutines)
    ▼
  Read MT message
    │
    │  Extract UETR from Block 3 Field 121:
    │    {3:{121:<uetr>}}
    ▼
  Wait MinLatencyMs–MaxLatencyMs ms
    │
    │  Build minimal pacs.008 MX reply:
    │    <?xml ...><Document><FIToFICstmrCdtTrf>
    │      <CdtTrfTxInf><PmtId><UETR>{uetr}</UETR>
    ▼
Capture queue
```

The simulator does not validate the full MT structure. It only extracts the UETR, which is the only field the mediator needs to correlate the reply.

---

## Deployed Stack (Test VM)

On the test VM the simulator runs as **five competing instances** (`simulator-1` through `simulator-5`) defined in `deploy/docker-compose.test.yml`. All five share the same RabbitMQ inject queue and capture queue alongside five mediator instances.

This creates a realistic scenario: any simulator instance may consume any injected message, and any mediator instance may capture any reply — proving that the Redis Pub/Sub completion backplane correctly routes every completion to the mediator instance that registered the TCS.

---

## How It Differs from NullSink

| | NullSink | SwiftMessagingHubSimulator |
|---|---|---|
| Latency | Fixed `DelayMs` (including 0) | Random in `[MinLatencyMs, MaxLatencyMs]` |
| Consumers | 1 | Configurable `ConsumerCount` |
| Reply payload | Padded MX stub | Minimal pacs.008 MX with the UETR |
| Purpose | Calibrate mediator overhead with zero far-side cost | Simulate realistic vendor behaviour |

Use **NullSink** when you want to measure how fast the mediator itself runs with no vendor delay.
Use **SwiftMessagingHubSimulator** when you want a load test that looks like a real engagement — variable latency, concurrent consumers, realistic throughput.

---

## Configuration

All settings live under the `Simulator` section and can be overridden with environment variables using the `__` double-underscore separator (e.g. `Simulator__MinLatencyMs=50`).

| Variable | Default | Description |
|---|---|---|
| `Simulator__ConnectionString` | `amqp://guest:guest@localhost:5672` | RabbitMQ AMQP URI. Always supply via env var in deployed environments — never hard-code credentials. |
| `Simulator__InjectQueue` | `mediator.inject` | Queue to consume from. Must match the mediator's `Bus:InjectQueue`. |
| `Simulator__CaptureQueue` | `mediator.capture` | Queue to publish replies to. Must match the mediator's `Bus:CaptureQueue`. Note: the mediator supports multiple capture queues (comma-separated); the simulator publishes to exactly one. |
| `Simulator__ConsumerCount` | `4` | Number of concurrent AMQP consumers. Each consumer is an independent channel. |
| `Simulator__MinLatencyMs` | `0` | Lower bound of per-message simulated latency in ms. |
| `Simulator__MaxLatencyMs` | `0` | Upper bound. Must be ≥ MinLatencyMs. |

### Tuning guidance

**`ConsumerCount`** directly controls throughput. Each consumer operates independently on its own AMQP channel with `prefetchCount: 1`. If the inject queue grows faster than the simulator drains it (i.e. the simulator is the bottleneck), raise `ConsumerCount`. The deployed stack uses 4 per instance × 5 instances = 20 total concurrent consumers.

**`MinLatencyMs` / `MaxLatencyMs`** shape the latency distribution presented to the mediator. Match these to the SLA range you expect from the real vendor:
- Both `0` — pure throughput measurement with no vendor delay (for this use NullSink instead)
- `Min=50, Max=300` — mid-range latency spread exercising mediator timeout handling
- `Min=100, Max=100` — fixed 100 ms to simulate a known vendor SLA

---

## Running Locally

Start RabbitMQ and Redis with the root dev compose, then run the simulator and mediator:

```bash
# Start RabbitMQ + Redis
docker compose up -d

# Terminal 1 — mediator (RabbitMQ bus, Redis backplane)
Bus__Provider=RabbitMq Backplane__Provider=Redis \
  dotnet run --project src/Mediator.Api

# Terminal 2 — simulator
dotnet run --project tools/SwiftMessagingHubSimulator -c Release
```

Test a round-trip:

```bash
UETR=$(python3 -c "import uuid; print(uuid.uuid4())")
curl -s -X POST http://localhost:5000/v1/messages \
  -H 'Content-Type: application/json' \
  -d "{\"uetr\":\"$UETR\",\"payload\":\"{3:{121:$UETR}}{4:\n-}\",\"format\":0}" | jq .
```

A `200` response with the UETR echoed back means the full inject → simulate → capture → correlate path works end to end.

---

## Running with Docker

```bash
# Build the image (from repo root)
docker build -f tools/SwiftMessagingHubSimulator/Dockerfile -t swift-simulator .

# Run against local RabbitMQ (started via docker compose up -d)
docker run --rm --network host \
  -e Simulator__ConnectionString="amqp://guest:guest@localhost:5672" \
  -e Simulator__MinLatencyMs=10 \
  -e Simulator__MaxLatencyMs=100 \
  swift-simulator
```

---

## CI/CD

The `build` workflow builds and pushes `swift-simulator:<sha>` to ACR alongside `swift-mediator:<sha>`. The `deploy` workflow deploys both images to the test VM in the same compose stack. See [`docs/ci-cd.md`](../../docs/ci-cd.md) for the full workflow description.
