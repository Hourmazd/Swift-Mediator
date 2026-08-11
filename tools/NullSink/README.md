# Null sink

Stands in for a vendor messaging hub. Consumes an MT message from the inject queue, produces an
MX message carrying the same UETR, and puts it on the capture queue. Nothing else — no routing
rules, no validation, no database.

## Why it exists

**Calibration.** To know what the mediator itself costs, and how many replicas a target rate
needs, the whole path has to run with nothing on the far side. Any number measured against a
real product includes that product; only this measures our own harness.

**Proving the harness before a vendor exists.** On the first day a vendor environment is
available we want to be debugging their product — not discovering that the generator, the
mediator and the Redis backplane were never correctly wired together.

## How it works

It reuses the mediator's own bus adapters with the two queue names swapped. The adapter
publishes to whatever it was told is the inject destination and consumes from whatever it was
told is the capture destination, so handing it the names the other way round turns it into the
mediator's mirror image. Same client library, same settings, same behaviour under load — rather
than an approximation written for the occasion.

## Running it

Locally, against the brokers in `docker-compose.yml`:

```bash
docker compose up -d
dotnet run --project tools/NullSink -c Release
```

Or as part of compose, which builds the image and wires it to RabbitMQ:

```bash
docker compose --profile sink up -d --build
```

Then start the mediator and post a message. A 200 with an MX body carrying the UETR you sent
means the full path works.

## Configuration

Environment variables, named the same as the mediator's so one ConfigMap shape covers both.

| Variable | Default | Meaning |
|---|---|---|
| `Bus__Provider` | `RabbitMq` | `RabbitMq` or `IbmMq` |
| `Bus__ConnectionString` | `amqp://guest:guest@localhost:5672` | RabbitMQ URI |
| `Bus__InjectQueue` | `mediator.inject` | the mediator publishes here, the sink consumes it |
| `Bus__CaptureQueue` | `mediator.capture` | the mediator consumes here, the sink publishes to it |
| `Bus__IbmMq__*` | — | host, port, channel, queue manager, user, password |
| `NullSink__DelayMs` | `0` | simulated processing time per message |
| `NullSink__PayloadBytes` | `0` | pad the MX reply to this size |

`NullSink__PayloadBytes` matters more than it looks. Reply size affects throughput, and the
requirements specify a mix of 750, 1500 and 10000 byte messages. Calibrating against the
smallest document that happens to parse produces a number that will not survive contact with the
real traffic mix.

`NullSink__DelayMs` is for exercising the timeout path and for sanity-checking that measured
latency actually tracks what the far side does. Leave it at zero for calibration: the point is
to measure the harness, and a sink that adds time is no longer null.

## What a good calibration run looks like

1. Sink at `PayloadBytes` matching the message tier under test, `DelayMs` at 0.
2. One mediator replica, pinned.
3. Ramp until the mediator's own p99 stops meeting the 5 ms budget in `PERFORMANCE.md`. That is
   the per-pod ceiling.
4. Set `KEDA_THRESHOLD` to roughly 60% of it, and size the pinned replica count for the target
   rate from the same number.

A non-zero `dropped` count means messages are arriving with no readable UETR — the generator is
producing something the correlation path cannot handle. Worth fixing before a vendor gets blamed
for lost messages.
