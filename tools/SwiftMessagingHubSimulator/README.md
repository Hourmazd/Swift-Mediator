# SwiftMessagingHubSimulator

Stands in for a SWIFT vendor messaging hub during development and load testing.
Reads MT messages from the inject queue, waits a configurable latency, then writes
a reply carrying the same UETR to the capture queue — giving the mediator something
realistic to correlate against.

## How it differs from NullSink

| | NullSink | SwiftMessagingHubSimulator |
|---|---|---|
| Latency | Fixed `DelayMs` | Random in `[MinLatencyMs, MaxLatencyMs]` |
| Consumers | 1 | Configurable (`ConsumerCount`) |
| Bus abstraction | Reuses mediator's `IMessageBus` adapters | Direct `RabbitMQ.Client` |
| Reply payload | Padded MX stub | Minimal MX carrying the UETR |
| Purpose | Calibrate mediator overhead | Simulate realistic vendor behaviour |

Use **NullSink** when you want to measure the mediator's own cost with zero far-side
interference. Use **SwiftMessagingHubSimulator** when you want a test run that looks
like a real engagement — variable latency, concurrent consumers, realistic throughput.

## Running locally

Against the brokers in `docker-compose.yml`:

```bash
docker compose up -d
dotnet run --project tools/SwiftMessagingHubSimulator -c Release
```

Then start the mediator and post a message:

```bash
dotnet run --project src/Mediator.Api
curl -s -X POST http://localhost:5000/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{"uetr":"e23a4928-879e-4e44-b049-59eb16361a49","payload":"{3:{121:e23a4928-879e-4e44-b049-59eb16361a49}}{4:\n:20:TEST\n:32A:260101USD1000,00\n-}","format":0}'
```

A `200` response with the UETR echoed back means the full inject → simulate → capture
→ correlate path works end to end.

## Running with Docker

```bash
# Build the image
docker build -f tools/SwiftMessagingHubSimulator/Dockerfile -t swift-hub-simulator .

# Run against local RabbitMQ (from docker compose)
docker run --rm --network host \
  -e Simulator__ConnectionString="amqp://guest:guest@localhost:5672" \
  swift-hub-simulator
```

## Deploying to Azure Container Apps

See [`docs/deploy-container-apps.md`](../../docs/deploy-container-apps.md) — Step 8
covers the Simulator deployment including image build via ACR and all configuration
environment variables.

## Configuration

All settings live under the `Simulator` section and can be overridden with environment
variables using the double-underscore separator.

| Variable | Default | Meaning |
|---|---|---|
| `Simulator__ConnectionString` | `amqp://guest:guest@localhost:5672` | RabbitMQ AMQP URI |
| `Simulator__InjectQueue` | `mediator.inject` | Queue the mediator publishes to; the simulator consumes from here |
| `Simulator__CaptureQueue` | `mediator.capture` | Queue the mediator captures from; the simulator publishes to here |
| `Simulator__ConsumerCount` | `4` | Number of concurrent consumers (1–100) |
| `Simulator__MinLatencyMs` | `10` | Lower bound of per-message latency range (0–60 000 ms) |
| `Simulator__MaxLatencyMs` | `50` | Upper bound of per-message latency range; must be ≥ MinLatencyMs |

### Tuning guidance

**`ConsumerCount`** controls throughput. Each consumer is an independent goroutine
reading from RabbitMQ; raise it if the simulator is the throughput bottleneck (you'll
see the inject queue depth grow). A typical starting point is one consumer per CPU
core available to the container.

**`MinLatencyMs` / `MaxLatencyMs`** shape the latency distribution seen by the
mediator. Set both to the same value for a fixed delay. For realistic vendor
simulation, match the p50 and p99 you expect from the vendor's SLA — e.g.
`Min=10, Max=200` gives a wide spread that exercises the mediator's timeout handling.
Set both to `0` only when you want to baseline the path with zero far-side cost (for
that use case NullSink is better suited).
