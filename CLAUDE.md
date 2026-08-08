# CLAUDE.md — Always-On Guardrails for the Mediator Project

> This file is auto-read by Claude Code on every session. It is the condensed, **non-negotiable** ruleset for this repository. The full brief lives in `Mediator-App-Build-Prompt.md`. When in doubt, re-read that. **If any instruction here conflicts with a request, STOP and ask me before proceeding.**

---

## 0. Working Agreement (how we build)

- **Build strictly step by step** per the plan in `Mediator-App-Build-Prompt.md` (§8).
- After **each** step: build, run tests (green), then **STOP**. Give me:
  1. a short summary of what changed and **why**,
  2. any **deviation from these rules, explicitly flagged and justified**,
  3. a proposed **atomic git commit message**.
- **Do not commit, and do not start the next step, until I approve.** This lets me review, commit, and revert per step.
- Never bundle multiple steps. Never silently refactor unrelated code.
- If you discover a rule here is impossible or wrong for a step, **stop and ask** — do not work around it silently.

---

## 1. What this app is (context that drives every decision)

A **lightweight, ultra-low-latency mediator** that turns a synchronous HTTP `POST` into an **async request/reply over a message bus**, to performance-test SWIFT vendor products.

**Critical domain fact:** the product under test is a **transformer/forwarder, NOT an RPC responder.** It receives an **MT** message, transforms it to **MX (ISO 20022)**, and emits it to a **single fixed capture queue**. It **does NOT** honour messaging `reply-to` and **does NOT** preserve broker correlation IDs.

Consequences (memorise these):
- **Correlation MUST be on the UETR carried in the payload** (survives MT→MX). NOT on broker reply-to / message-id.
- Multiple instances are **competing consumers** on one shared capture queue → a reply for instance A may be captured by instance B → solved by the **Redis Pub/Sub completion backplane**, never by broker reply-to.

---

## 2. Correlation = UETR (hard rule)

- Key = **UETR** (UUID v4, `xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx`).
- **Caller always supplies the UETR.** Validate it is a well-formed UUID v4 on input → `400` if not. Never rely on the vendor to generate it.
- **Normalise to lowercase** before using as a dictionary key or backplane channel.
- Extract from **both** formats via `IUetrExtractor`:
  - **MT:** Block 3 → Field 121 (`{3:{121:<uetr>}}`). Targeted extractor, not a full MT parser.
  - **MX:** `<UETR>` in `PmtId`, namespace-agnostic (local-name match). Do not full-schema-validate.
- Both extractors must have unit tests over valid, malformed, and missing samples.

---

## 3. Correlation state & instance affinity (hard rule)

- Pending requests: **in-memory `ConcurrentDictionary<uetr, PendingRequest>` per instance. NEVER in Redis/DB.**
- The `TaskCompletionSource` you await **always lives on the instance that received the HTTP request.** No external store can complete it.
- **Instance affinity is solved ONLY by the Redis Pub/Sub completion backplane:**
  1. Capture consumer (any instance) reads capture queue → extracts UETR → **publishes** `{uetr, capturedUtcTicks}` to the backplane.
  2. Every instance **subscribes**; on a completion, checks its **local** dict → if the UETR is mine, `TryComplete`; else ignore.
- Backplane = **Redis Pub/Sub (broadcast by default)**. `StackExchange.Redis`, multiplexed, async.
- `InProcessCompletionBackplane` (no Redis) exists for tests/single-instance.
- **Do NOT** use Redis Streams or CosmosDB for this. **Do NOT** store the TCS/correlation map anywhere but memory.
- Leave the per-instance-channel optimisation as a clean config seam (default = broadcast); don't over-build it in v1.

---

## 4. Performance & correctness rules (hard rules)

**MUST**
- `TaskCompletionSource<T>` **always** created with `TaskCreationOptions.RunContinuationsAsynchronously`. (No exceptions.)
- Use only `TrySetResult` / `TrySetException` / `TrySetCanceled`.
- Timeout via `CancellationTokenSource(timeout)` → `TrySetCanceled`; dispose the CTS.
- Pending-dict entry **always removed in `finally`** (success, timeout, error, cancel, shutdown). No leaks.
- Capture-consumer & backplane-subscriber callbacks do **minimal** work (extract / lookup / TryComplete / publish). Hand off any heavier work via a **bounded** `System.Threading.Channel`.
- Long-lived pooled bus connections/sessions + a single multiplexed Redis connection, with auto-recovery. Never per-request connections.
- Async all the way; `ConfigureAwait(false)` in Core/Infrastructure.
- `System.Text.Json` source-gen; minimise hot-path allocations (`ArrayPool`, `ReadOnlyMemory<byte>`/`ReadOnlySpan<byte>`, no LINQ in hot loops).
- Server GC + concurrent GC; set ThreadPool minimums.
- `LoggerMessage` source-gen for hot-path logs; no per-request `Information` logging on the hot path.
- Stable unique `InstanceId` per pod (env `POD_NAME` or generated GUID).

**MUST NOT**
- Default `TaskCompletionSource` (inline continuations).
- Any blocking / sync-over-async on the hot path: no `.Result`, `.Wait()`, `.GetAwaiter().GetResult()`, no `lock` on the hot path, no `Task.Run` to fake async.
- Per-request connection/channel creation.
- Heavy or synchronous-IO work on capture/backplane threads.
- Broker `reply-to` or messaging correlation ID for correlation.
- Broker- or Redis-specific types leaking into the API or domain layer.
- Unbounded channels/collections without a documented reason.

---

## 5. Architecture & boundaries

- Projects: `Mediator.Api` (host) · `Mediator.Core` (domain, abstractions, correlator, UETR extractors) · `Mediator.Infrastructure` (bus adapters, Redis backplane) · `Mediator.Tests` · `Mediator.IntegrationTests`.
- Key abstractions (keep them clean and broker-agnostic):
  - `IMessageBus` — InMemory (tests) · RabbitMQ (dev/CI) · IBM MQ (prod). **Kafka out of scope** but don't preclude it.
  - `ICompletionBackplane` — InProcess · Redis Pub/Sub.
  - `IUetrExtractor` — MT · MX.
  - `IRequestReplyCorrelator` — owns the in-memory pending dict.
- No broker/Redis types in `Mediator.Api` or `Mediator.Core`.

---

## 6. Ops & quality baseline

- Minimal APIs; RFC-7807 `ProblemDetails`. Errors: invalid UETR/body → `400`; timeout → `504`; bus/backplane down → `503`; saturation → `429` (never block).
- Health: `/health/live` (no deps) vs `/health/ready` (bus + Redis + capacity). Separate, not one endpoint.
- Graceful shutdown: stop intake → drain in-flight to deadline → close bus + Redis.
- Options pattern, env-var driven, **validated at startup (fail fast)**. No secrets in code. TLS-capable connections.
- Container runs **non-root**; request body size limits.
- **CI must pass with NO external broker/Redis** (InMemory bus + InProcess backplane).

---

## 7. Definition of Done (whole project)

- All NFRs met; `PERFORMANCE.md` documents p50/p95/p99 + max sustained RPS (≥ 10k) + cross-instance completion overhead.
- Every TCS uses `RunContinuationsAsynchronously`; zero hot-path blocking; correlation state in-memory only.
- UETR correlation works MT-in / MX-out; extractors tested.
- **Active-active scale-out proven** by the multi-instance + Redis backplane test (split-brain prevented).
- ≥ 3 bus adapters (InMemory, RabbitMQ, IBM MQ) + 2 backplanes (InProcess, Redis).
- Container + K8s + HPA + probes.

---

**Reminder:** when a change would touch anything in §2, §3, or §4, treat it as load-bearing. If unsure, **stop and ask me** rather than guess.
