# CI/CD

Two workflows, deliberately separate: build once, deploy many.

## Why build and publish are split across two runners

`dotnet restore` reaches nuget.org and the Dockerfile pulls `mcr.microsoft.com`. The target lab
has no internet egress, so building inside it would mean allowlisting nuget.org,
mcr.microsoft.com and the whole transitive package set through the firewall.

So `build.yml` has two jobs:

| Job | Runner | Does |
|---|---|---|
| `build` | `ubuntu-latest`, outside the lab | restore, build, unit + integration tests, `docker build`, upload the image as a tarball artifact |
| `publish` | self-hosted, inside the lab VNet | download the artifact, `docker load`, push to the private ACR |

The only outbound the lab needs is **github.com**. The same runner is required anyway for
`kubectl` against a private AKS cluster.

Images are tagged with the 12-character commit SHA. There is no `latest` tag on purpose: any
number in a performance report has to be traceable to the exact harness build that produced it.

The NBomber scenarios in `tests/Mediator.Tests.Performance` stay out of the build - they are
skipped unless `RUN_PERF=1` and belong in a scheduled job once an environment exists.

## Deploying

`deploy.yml` is manual only and takes four inputs: environments, image tag, scaling mode and
replica count.

Environments are a comma-separated list, so one run can target one environment or all of them.
Each becomes its own job with its own GitHub Environment, its own credentials, its own
deployment history and an optional approval gate. They run one at a time: if a deploy is going
to fail, better it fails on the first environment than on all three.

```
Actions -> deploy -> Run workflow
  environments: env-a              (or: env-a,env-b,env-c)
  image_tag:    a1b2c3d4e5f6       (from a build run)
  scaling:      pinned
  replicas:     2
```

Unknown names are rejected before anything is deployed - the input feeds straight into resource
names and credential lookups.

Every run writes the image, replica count, scaling mode and rollout result to the job summary.
That is the record of which configuration produced which result.

## Scaling modes

| Mode | Behaviour | When |
|---|---|---|
| `pinned` | ScaledObject and HPA removed, fixed replica count | every measured run |
| `auto` | KEDA ScaledObject applied, threshold from `KEDA_THRESHOLD` | calibration only |

How to choose the threshold, and why the one that used to be hard-coded could never fire, is in
[autoscaling.md](autoscaling.md).

`pinned` is the default, and it matters. A pod that starts mid-run is cold - JIT, connection
pool, MQ channel handshake - and that latency spike is indistinguishable from the system under
test struggling. A run that scaled 2 to 5 pods is also not comparable with one that scaled 2 to
3, which defeats the purpose of benchmarking several products against each other.

Calibrate with `auto` against a null sink to find the replica count the target rate needs, then
pin that number, use the same number everywhere, and record it.

The workflow enforces the mode rather than trusting the manifests: `hpa.yaml` and
`keda-scaledobject.yaml` both target the same Deployment, and KEDA creates its own HPA
underneath, so applying both leaves two controllers fighting over one replica count.

## Configuration per environment

`k8s/base/` is the kustomize base; `k8s/overlays/<env>/` holds the differences, which should be
limited to the broker the mediator points at and the queue names. Everything else - resource
limits, probes, timeouts - stays in the base so the harness is provably identical everywhere.

The same image is deployed to every environment. Configuration is injected at deploy time, never
baked in at build.

Environment names are neutral (`env-a`, `env-b`, `env-c`) and the mapping to a specific target is
held outside the repository.

## Required configuration

`build` environment — used by the publish job, one identity holding `AcrPush` and nothing else:

| Kind | Name |
|---|---|
| Variable | `ACR_NAME` |
| Secret | `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` |

It has to be an environment rather than repository-level secrets. Federated credentials are
subject-scoped to `repo:<owner>/<repo>:environment:<name>`, so a job with no environment presents
a token that no credential matches and the login is rejected.

Per environment (`dev`, `env-a`, `env-b`, `env-c`):

| Kind | Name |
|---|---|
| Variable | `AZ_RESOURCE_GROUP`, `AKS_CLUSTER`, `ACR_NAME`, `KEDA_THRESHOLD`, `KEDA_IDENTITY_CLIENT_ID`, `PROM_QUERY_ENDPOINT` |
| Secret | `AZURE_*` as above, `MQ_USER`, `MQ_PASSWORD`, `MQ_CONNECTION_STRING`, `REDIS_CONNECTION_STRING` |

`MQ_USER` and `MQ_PASSWORD` become `Bus__IbmMq__UserId` and `Bus__IbmMq__Password` in the
cluster secret. Note the prefix: `IbmMqOptions` binds to the `Bus:IbmMq` section, so every IBM MQ
setting is `Bus__IbmMq__*`, not `IbmMq__*`. Options are validated at startup, so getting this
wrong fails the pod immediately rather than at first message.

`MQ_CONNECTION_STRING` is only read by the RabbitMQ adapter, so it is unused in the IBM MQ
environments, and the IBM MQ settings are unused in `dev`.

Authentication is OIDC federated credentials - no stored service principal passwords - with a
separate identity per environment, each scoped to its own resource group. A deploy targeting one
environment must not be technically capable of touching another.

`MQ_CONNECTION_STRING` and `REDIS_CONNECTION_STRING` are an interim measure. The intended end
state is Azure Key Vault with the Secrets Store CSI driver, so credentials never pass through
GitHub or land in a cluster manifest.

A self-hosted runner labelled `euroclear-lab` must exist inside the lab VNet, with `docker`,
`kubectl`, `kubelogin` and `kustomize` available.

## Preflight

`preflight.yml` changes nothing and checks everything the other two workflows assume: tooling on
the runner, outbound to github.com, that every variable and secret is set, that the federated
credential subject matches, that the private endpoints resolve to private addresses, that the
cluster is reachable and its nodes are Ready, that KEDA's CRDs exist, that the kubelet identity
holds `AcrPull`, and what the vCPU quota actually is.

Run it against each environment before the first deploy. Checks are non-fatal within a step, so
one run reports everything outstanding rather than the first thing to go wrong.
