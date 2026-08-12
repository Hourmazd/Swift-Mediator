# CI/CD

Build once, deploy many. Three workflows: `build`, `deploy`, `preflight`.

> The Kubernetes manifests under `k8s/` and `docs/autoscaling.md` describe a deferred path. The
> lab subscription has no cluster, `Microsoft.App` cannot be registered, and the regional vCPU
> pool is nearly full — so the mediator runs as a container on a host instead. The manifests are
> kept because they are correct and will be useful if that changes.

## build

Runs entirely on a GitHub-hosted runner: restore, build, unit tests, integration tests, then
builds the image and pushes it to the registry. The registry has a public endpoint, so no
self-hosted runner is involved in building.

Images are tagged with the 12-character commit SHA. There is no `latest` tag on purpose — any
number in a performance report has to be traceable to the exact build that produced it.

Two things in this workflow are load-bearing and easy to mistake for noise:

**The integration test step pins the bus.** `appsettings.Development.json` selects RabbitMq, and
`WebApplicationFactory` runs the host as Development, so without `Bus__Provider=InMemory` the
suite needs a live broker and two tests fail on a 30-second timeout. Pinning it in the workflow
keeps CI dependency-free — NFR N14, CI green with no external broker or Redis — without changing
application config.

**The Dockerfile pins the SDK image.** The floating `mcr.microsoft.com/dotnet/sdk:10.0` tag moved
to the 10.0.400 band while `global.json` pins 10.0.302 with `rollForward: latestPatch`, which
only rolls inside 10.0.3xx. The floating tag stopped satisfying it and `dotnet restore` began
failing with exit 155 — inside the container only, since `setup-dotnet` installs the pinned SDK
explicitly. Pinning the builder image fixes it and makes the artifact reproducible.

## deploy

Manual only. Takes a comma-separated list of environments and an explicit image tag, and runs on
a self-hosted runner installed on the target host — so the deploy is local to that host and needs
no inbound path into the lab.

```
Actions -> deploy -> Run workflow
  environments: ey
  image_tag:    185611c2fc1a
```

Each environment becomes its own job with its own credentials, history, concurrency group and
optional approval gate. They run one at a time. Unknown names are rejected before a single
command touches a host.

Steps: log in to the registry, pull by tag, write the configuration to a file (not to the process
list), replace the container, wait for readiness, then prove it works. Nothing is mutated in
place, so **rolling back is redeploying the previous tag**.

### Why credentials rather than OIDC

Our subscription access is Contributor at resource-group scope, which carries
`Microsoft.Authorization/*/Write` in `notActions`, and directory queries are denied. We can create
neither a role assignment nor an app registration, so a federated identity would have nothing it
could be granted. Registry admin credentials are the only mechanism available. Worth revisiting
if the access model changes.

## preflight

Changes nothing. Checks tooling on the host, that the runner user can use Docker, that every
variable and secret is present, that the registry accepts a login from that host, the state of
any existing container, and whether the port is free. Checks are non-fatal within a step, so one
run reports everything outstanding rather than the first thing to go wrong.

Run it against a host before the first deploy to it.

## Proving a deploy, not just completing one

A started container is not a working one. With the in-memory bus the service runs its own
in-process vendor simulation, so the deploy posts a real message and requires a 200 with the same
UETR back. That exercises validation, correlation, the completion path and timeout handling on
the deployed binary, on the real host, with no broker and no vendor involved.

Once a target is pointed at a real broker there is nothing on the other side to answer yet, so
the check falls back to readiness. That is deliberate: the round trip is a statement about our
harness, not about the vendor.

## Required configuration

Repository level:

| Kind | Name |
|---|---|
| Variable | `ACR_LOGIN_SERVER` |
| Secret | `ACR_USERNAME`, `ACR_PASSWORD` |

Per environment (`ey`, `env-a`, `env-b`, `env-c`):

| Kind | Name |
|---|---|
| Variable | `ACR_LOGIN_SERVER`, `HOST_PORT`, `BUS_PROVIDER`, `BACKPLANE_PROVIDER` |
| Secret | `ACR_USERNAME`, `ACR_PASSWORD` |

And, once a target talks to a real broker:

| Kind | Name |
|---|---|
| Variable | `MQ_HOST`, `MQ_PORT`, `MQ_CHANNEL`, `MQ_QUEUE_MANAGER`, `INJECT_QUEUE`, `CAPTURE_QUEUE` |
| Secret | `MQ_USER`, `MQ_PASSWORD`, `MQ_CONNECTION_STRING`, `REDIS_CONNECTION_STRING` |

`MQ_USER` and `MQ_PASSWORD` become `Bus__IbmMq__UserId` and `Bus__IbmMq__Password`. Note the
prefix: `IbmMqOptions` binds to the `Bus:IbmMq` section, so every IBM MQ setting is
`Bus__IbmMq__*`, not `IbmMq__*`. Options are validated at startup, so getting this wrong fails
the container immediately rather than at the first message.

A self-hosted runner labelled `euroclear-lab` must exist on each target host, with Docker and
curl available and the runner user in the `docker` group.
