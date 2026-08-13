# CI/CD

Build once, deploy many. Three workflows: `build`, `deploy`, `preflight`.

> The Kubernetes manifests under `k8s/` and `docs/autoscaling.md` describe a deferred path. The
> lab subscription has no cluster and the regional vCPU pool is nearly full — so the mediator runs
> as Docker Compose on a host VM instead. The manifests are kept because they are correct and will
> be useful if that changes.

---

## Environments

Four GitHub Environments exist, each with its own variables, secrets, and optional approval gate:

| Environment | Target | Compose template |
|---|---|---|
| `env-test` | Your test VM | `docker-compose.test.yml` — 3 mediators + 3 simulators + RabbitMQ + Redis + nginx |
| `env-swift` | Swift vendor VM | `docker-compose.vendor.yml` — 3 mediators + Redis + nginx |
| `env-intercope` | Intercope vendor VM | `docker-compose.vendor.yml` — 3 mediators + Redis + nginx |
| `env-cgi` | CGI vendor VM | `docker-compose.vendor.yml` — 3 mediators + Redis + nginx |

The compose template is selected automatically by the deploy workflow based on the environment name — no manual flag is needed.

---

## Workflows

### build

Triggers on every push to `main` and on pull requests (PRs skip the image push). Can also be triggered manually.

**What it does, in order:**

1. Checks out the code on a GitHub-hosted runner
2. Derives an immutable image tag: the first 12 characters of the commit SHA (e.g. `b54dc4770aac`)
3. Restores and builds the solution in Release
4. Runs unit tests (`Mediator.Tests`)
5. Runs integration tests (`Mediator.Tests.Integration`) with `Bus__Provider=InMemory` and `Backplane__Provider=InProcess` pinned via environment variables — this keeps CI dependency-free with no broker or Redis required
6. Uploads test results as artifacts (retained 14 days)
7. Logs in to the container registry
8. Builds and pushes `swift-mediator:<tag>` (linux/amd64)
9. Builds and pushes `swift-simulator:<tag>` (linux/amd64)
10. Writes a step summary with the image reference and deploy instructions

**Why `Bus__Provider=InMemory` is pinned in CI:**
`appsettings.Development.json` selects `RabbitMq`, and `WebApplicationFactory` runs the host in the Development environment. Without this override the integration tests would try to connect to a real broker and two tests would time out at 504 after 30 seconds each.

**Why the SDK image is pinned (`sdk:10.0.302`):**
The floating `sdk:10.0` tag moved to the 10.0.400 band. `global.json` pins 10.0.302 with `rollForward: latestPatch`, which only rolls within 10.0.3xx. The floating tag stopped satisfying it and `dotnet restore` began failing with exit 155 inside the container. Pinning the builder image fixes it and makes the artifact reproducible.

**Why no `:latest` tag:**
Every deploy names an exact commit SHA tag. Any number in a performance report must be traceable to the exact build that produced it.

**Required repository-level configuration:**

| Kind | Name | Example |
|---|---|---|
| Variable | `ACR_LOGIN_SERVER` | `acrbessrep90cbdd.azurecr.io` |
| Secret | `ACR_USERNAME` | registry admin username |
| Secret | `ACR_PASSWORD` | registry admin password |

---

### deploy

Manual only (`workflow_dispatch`). Takes two inputs:

- **`environments`** — comma-separated list of targets, e.g. `env-test` or `env-swift,env-intercope`
- **`image_tag`** — the 12-character SHA tag output by the build workflow, e.g. `b54dc4770aac`

**Triggering a deploy:**

```
GitHub → Actions → deploy → Run workflow
  environments:  env-test
  image_tag:     b54dc4770aac
```

To deploy to multiple environments in one run:

```
  environments:  env-swift,env-intercope,env-cgi
```

Unknown environment names are rejected before any command touches a host. Each environment becomes its own matrix job with its own credentials, concurrency group, and history. Jobs run one at a time (`max-parallel: 1`).

**What happens per environment:**

1. **Select compose file** — sets `COMPOSE_FILE=docker-compose.test.yml` for `env-test`, `docker-compose.vendor.yml` for all vendor environments. Also sets `IS_TEST=true/false`.
2. **Configure SSH** — writes the environment's `VM_SSH_KEY` secret to `~/.ssh/id_deploy` with strict permissions.
3. **Sync deploy files** — `rsync`s the entire `deploy/` directory (both compose templates, nginx config) to `/opt/swift-mediator` on the target VM.
4. **Write configuration** — writes a `.env` file to the VM with all runtime configuration. The file is created with `umask 077` so only the runner user can read it. Sensitive values (passwords, connection strings) come from GitHub Secrets and are never in the process list.
5. **Registry login** — logs Docker into the ACR on the target VM so it can pull the image.
6. **Deploy** — runs `docker compose pull` then `docker compose up -d --remove-orphans` on the VM. Docker Compose reads `COMPOSE_FILE` from the `.env` file to pick the right template automatically.
7. **Wait for ready** — polls `/health/ready` every 2 seconds for up to 60 seconds. Failure dumps the last 50 lines of container logs.
8. **Round trip** (test environment only) — posts a real MT message with a generated UETR and asserts the response carries the same UETR back. Proves the full path: validation → publish → capture → correlation → response.
9. **Record deployment** — always runs; writes a summary table to the GitHub step summary.

**Rolling back** is redeploying the previous image tag. Nothing is mutated in place.

**Concurrency:** each environment has its own `deploy-<env>` concurrency group with `cancel-in-progress: false`, so a second run queues behind the first rather than cancelling it.

---

### preflight

Run this against a host **before the first deploy** to it. Changes nothing. Checks everything the deploy workflow assumes and reports all failures in one pass rather than stopping at the first.

```
GitHub → Actions → preflight → Run workflow
  environments:  env-swift
```

**What it checks:**

1. **Tooling** — `docker` and `curl` are on PATH; the Docker daemon is reachable; the runner user is in the `docker` group
2. **Configuration present** — all required variables and secrets are non-empty; if `BUS_PROVIDER=IbmMq`, the IBM MQ variables are also checked
3. **Registry reachable** — performs a real `docker login` from the host to confirm the ACR credentials work from that network location
4. **Current state** — if a container is already present, reports its status and whether `/health/ready` answers
5. **Port free or ours** — checks whether the configured host port is free or already held by our container

---

## Deploy templates

### `docker-compose.test.yml` (test VM)

- 3 mediator instances (`mediator-1/2/3`) behind nginx
- 3 simulator instances (`simulator-1/2/3`) consuming from the inject queue and publishing to the capture queue
- RabbitMQ (with management UI on port 15672)
- Redis (backplane)
- nginx (load balancer on `HOST_PORT`, default 8080)

Mediators depend on both `rabbitmq` and `redis` being healthy before starting. Simulators depend on `rabbitmq`.

### `docker-compose.vendor.yml` (vendor VMs)

- 3 mediator instances behind nginx
- Redis (backplane)
- nginx

No RabbitMQ, no simulator. The vendor product running on a separate resource group acts as the message processor. Mediators depend only on `redis` being healthy.

`BUS_PROVIDER` defaults to `IbmMq` if not set.

---

## Configuration reference

### Repository-level (all workflows)

| Kind | Name | Purpose |
|---|---|---|
| Variable | `ACR_LOGIN_SERVER` | Container registry hostname |
| Secret | `ACR_USERNAME` | Registry pull/push credential |
| Secret | `ACR_PASSWORD` | Registry pull/push credential |

### Per environment (deploy + preflight)

All variables have defaults shown in brackets. A variable that is absent or empty in the GitHub Environment causes the default to be used.

| Kind | Name | Default | Purpose |
|---|---|---|---|
| Variable | `VM_HOST` | — | Private IP of the target VM |
| Variable | `VM_USER` | — | SSH user on the target VM |
| Variable | `ACR_LOGIN_SERVER` | — | Registry hostname (can differ per env) |
| Variable | `HOST_PORT` | `8080` | Host port nginx listens on |
| Variable | `BUS_PROVIDER` | `InMemory` (global default) / `IbmMq` (vendor compose default) | Which bus adapter to activate |
| Variable | `INJECT_QUEUE` | `mediator.inject` | Queue the mediator publishes to |
| Variable | `CAPTURE_QUEUE` | `mediator.capture` | Queue the mediator consumes from |
| Variable | `BACKPLANE_PROVIDER` | `Redis` | Which backplane adapter to activate |
| Variable | `REDIS_CONNECTION_STRING` | `redis:6379` | Redis connection string |
| Variable | `BACKPLANE_CHANNEL` | `mediator:completions` | Redis pub/sub channel name |
| Variable | `BACKPLANE_PER_INSTANCE_CHANNEL` | `false` | Scope backplane to one instance (advanced) |
| Variable | `MEDIATOR_DEFAULT_TIMEOUT_MS` | `30000` | Default request timeout |
| Variable | `MEDIATOR_MAX_TIMEOUT_MS` | `60000` | Maximum timeout a caller may request |
| Variable | `MEDIATOR_MAX_PENDING_REQUESTS` | `10000` | Backpressure limit |
| Variable | `MEDIATOR_SHUTDOWN_DRAIN_TIMEOUT_MS` | `30000` | Graceful shutdown drain window |
| Variable | `IBM_MQ_HOST` | — | IBM MQ broker hostname |
| Variable | `IBM_MQ_PORT` | `1414` | IBM MQ port |
| Variable | `IBM_MQ_CHANNEL` | `DEV.APP.SVRCONN` | IBM MQ server-connection channel |
| Variable | `IBM_MQ_QUEUE_MANAGER` | `QM1` | IBM MQ queue manager name |
| Variable | `IBM_MQ_USER_ID` | `app` | IBM MQ user |
| Variable | `IBM_MQ_CAPTURE_SESSION_COUNT` | `2` | Parallel capture consumers per instance |
| Variable | `SIMULATOR_CONSUMER_COUNT` | `4` | Simulator consumer goroutines (test env) |
| Variable | `SIMULATOR_MIN_LATENCY_MS` | `10` | Simulator min response latency (test env) |
| Variable | `SIMULATOR_MAX_LATENCY_MS` | `50` | Simulator max response latency (test env) |
| Secret | `VM_SSH_KEY` | — | Private key for SSH into the target VM |
| Secret | `ACR_USERNAME` | — | Registry credential |
| Secret | `ACR_PASSWORD` | — | Registry credential |
| Secret | `MQ_CONNECTION_STRING` | — | AMQP connection string (RabbitMq provider) |
| Secret | `IBM_MQ_PASSWORD` | — | IBM MQ password (IbmMq provider) |

---

## Vendor environment setup

### Step 1 — Create the GitHub Environment

Go to **Settings → Environments → New environment** and create `env-swift`, `env-intercope`, `env-cgi`.

Optionally configure a required reviewer approval gate so deployments to vendor VMs need sign-off.

### Step 2 — Add variables and secrets

At minimum for the first deploy:

| Name | Value |
|---|---|
| `VM_HOST` | Private IP of the vendor VM |
| `VM_USER` | SSH user (e.g. `azureuser`) |
| `ACR_LOGIN_SERVER` | `acrbessrep90cbdd.azurecr.io` |
| `VM_SSH_KEY` (secret) | Private key that can SSH into the VM |
| `ACR_USERNAME` (secret) | Registry username |
| `ACR_PASSWORD` (secret) | Registry password |

Leave `BUS_PROVIDER` unset at this stage.

### Step 3 — Run preflight

```
preflight → environments: env-swift
```

Fix anything it reports before proceeding.

### Step 4 — Deploy in stages

Deploy the same image tag through three progressively stricter configurations by updating the `BUS_PROVIDER` variable between runs:

| Stage | `BUS_PROVIDER` | Additional config needed | What it proves |
|---|---|---|---|
| 1 | *(unset — defaults to `InMemory`)* | Nothing | Containers start, nginx routes, health endpoints respond |
| 2 | `RabbitMq` | `MQ_CONNECTION_STRING` (secret) pointing to any reachable RabbitMQ | Full message flow works end-to-end |
| 3 | `IbmMq` | `IBM_MQ_HOST`, `IBM_MQ_CHANNEL`, `IBM_MQ_QUEUE_MANAGER`, `IBM_MQ_PASSWORD` | Vendor MQ is reachable, credentials work, UETR survives MT→MX transform |

The round-trip smoke test only runs for `env-test` (where the simulator is co-located). For vendor environments the deploy is considered successful when `/health/ready` returns 200.

---

## Self-hosted runner

The deploy and preflight workflows use `runs-on: self-hosted`. A runner must be registered on each target VM with Docker and rsync available and the runner user in the `docker` group.

**Install the runner on a VM:**

```bash
mkdir actions-runner && cd actions-runner
curl -o actions-runner-linux-x64-2.x.x.tar.gz -L https://github.com/actions/runner/releases/download/...
tar xzf ./actions-runner-linux-x64-2.x.x.tar.gz
./config.sh --url https://github.com/<org>/<repo> --token <registration-token>
sudo ./svc.sh install && sudo ./svc.sh start
```

Add the runner user to the docker group:
```bash
sudo usermod -aG docker $USER
```

The runner needs `rsync` installed:
```bash
sudo apt install rsync
```

---

## Why credentials rather than OIDC

Our subscription access is Contributor at resource-group scope, which carries `Microsoft.Authorization/*/Write` in `notActions`, and directory queries are denied. We can create neither a role assignment nor an app registration, so a federated identity has nothing it could be granted. Registry admin credentials are the only mechanism available today. Worth revisiting if the access model changes.
