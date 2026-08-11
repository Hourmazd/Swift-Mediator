# Autoscaling on number of calls

The mediator scales on request rate through KEDA, using
`sum(rate(mediator_requests_started_total[1m]))` from managed Prometheus.

The manifest is `k8s/base/keda-scaledobject.yaml`. It is applied only by the deploy workflow
with `scaling=auto`, never as part of the base, and never alongside `hpa.yaml`.

## The threshold has to come from the profile, not from the design target

The ScaledObject previously carried a fixed threshold of 5,000 requests/second per pod. That
number comes from this service's own design target of 10,000 RPS aggregate, and against the
traffic profile actually under test it means the autoscaler can never fire:

| Scenario | Peak rate | First scale-out at 5,000/pod | Headroom used |
|---|---|---|---|
| 1 - business day, 8.4M msg | 292 msg/s | 10,000 msg/s | 3% |
| 2 - 3x volume, 25M msg | 875 msg/s | 10,000 msg/s | 9% |
| 3 - break test | unbounded | 10,000 msg/s | depends where it breaks |

Two pods carry the entire Scenario 2 peak with more than an order of magnitude to spare. An
autoscaler that cannot reach its own trigger is not doing anything.

So the threshold is a per-environment variable (`KEDA_THRESHOLD`), substituted at deploy time,
and it should be set from what a pod actually sustains rather than from what the service was
designed for. Derive it:

1. Deploy with `scaling=auto` against a null sink - something that consumes the inject queue and
   emits to the capture queue with the UETR preserved, so the correlation path is exercised but
   no vendor product is involved.
2. Pin a single replica and ramp until the mediator's own p99 stops meeting the 5 ms budget in
   `PERFORMANCE.md`. That is the per-pod ceiling.
3. Set the threshold to roughly 60% of it, so a pod is asked to scale before it degrades rather
   than after.

The first run of this procedure is recorded in [calibration-baseline.md](calibration-baseline.md).
It was done locally, so the figures are provisional - but it put the per-pod ceiling at roughly
1,270 msg/s and the threshold at roughly 760, against the 5,000 that used to be hard-coded. Even
at that lower figure two pods carry the Scenario 2 peak at 57% utilisation, so the conclusion
above stands: the scaler still does not fire at the volumes under test.

## Autoscaling is off during measured runs

This matters more than the autoscaler itself.

A pod that starts mid-run is cold: JIT compilation, connection pool ramp, MQ channel handshake.
The latency spike that produces is indistinguishable, in the results, from the product under
test beginning to struggle. And a run where the fleet went from 2 pods to 5 is not comparable
with another vendor's run where it went from 2 to 3, which defeats the point of benchmarking
several products against each other.

So the modes have different jobs:

| Mode | Purpose |
|---|---|
| `auto` | calibration - find the per-pod ceiling and the replica count a target rate needs |
| `pinned` | every measured run - fixed count, same for all environments, recorded in the report |

The deploy workflow enforces this. `pinned` removes the ScaledObject and the HPA before setting
the replica count, rather than trusting that nobody applied them.

## What scaling out does not fix

**The shared capture queue.** All replicas are competing consumers on one queue, and adding
replicas does not widen it. The knob there is `Bus__IbmMq__CaptureSessionCount`, set per
environment in the overlay.

**The backplane fan-out.** Every completion is broadcast to every replica over Redis pub/sub, so
at N replicas and R messages/second the channel carries N x R deliveries. It is cheap per
message, but the cost grows with exactly the thing scaling out is meant to relieve. Worth
measuring at the top of the range during calibration rather than assuming.

## Prerequisites

The trigger authenticates to managed Prometheus through workload identity, so the cluster needs:

- workload identity and the OIDC issuer enabled
- the KEDA add-on enabled
- a managed identity with **Monitoring Data Reader** on the Azure Monitor workspace
- a federated credential on that identity for `system:serviceaccount:kube-system:keda-operator`

All of it is provisioned by the environment template in the infrastructure repository. The
deploy workflow needs three variables per environment: `PROM_QUERY_ENDPOINT`,
`KEDA_IDENTITY_CLIENT_ID` and `KEDA_THRESHOLD`.
