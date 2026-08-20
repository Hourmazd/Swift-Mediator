# GitHub Configuration — Variables & Secrets

## Repository-level (set once, shared by all environments)

Set these under **Settings → Secrets and variables → Actions** at the repository level.

### Variables (`vars.*`)

| Name | Example | Notes |
|------|---------|-------|
| `GH_ADMIN_TOKEN` | `ghp_...` | PAT with `repo` scope — used by bootstrap-env workflow to set env vars |
| `ACR_LOGIN_SERVER` | `ey2acr.azurecr.io` | Same ACR for all environments |
| `ACR_USERNAME` | `ey2acr` | ACR service principal / admin username |
| `ACR_PASSWORD` | `...` | ACR password |
| `INFLUXDB_URL` | `http://10.2.0.9:8086` | Shared InfluxDB instance |
| `INFLUXDB_TOKEN` | `...` | InfluxDB auth token |
| `INFLUXDB_ORG` | `EY` | InfluxDB organisation |
| `VM_USER` | `azureuser` | SSH user on all VMs |
| `INFLUXDB_BUCKET` | `PerfTest` | Shared InfluxDB bucket |
| `LOKI_URL` | `http://10.x.x.x:3100/loki/api/v1/push` | Shared Loki push URL |

### Secrets (`secrets.*`)

| Name | Notes |
|------|-------|
| `VM_SSH_KEY` | Private SSH key for all mediator VMs. Set manually — not managed by bootstrap script. |

---

## Per-environment (set via bootstrap script)

Each environment (`env-cgi-inbound`, `env-cgi-outbound`, `env-swift-inbound`, `env-swift-outbound`, `env-intercope-inbound`, `env-intercope-outbound`, `env-test`) has its own variable set under **Settings → Environments**.

These are managed by the `bootstrap-env` workflow (auto-triggered on push when a var file changes) or manually:

```bash
GH_TOKEN=$(gh auth token) bash deploy/bootstrap-vars.sh env-cgi-inbound
```

### What's in each env file

| Name | Notes |
|------|-------|
| `VM_HOST` | Private IP of the VM for this environment |
| `VM_HOSTNAME` | Logical hostname label used in metrics |
| `HOST_PORT` | HTTP port (8080) |
| `BUS_PROVIDER` | `IbmMq` for vendor envs, `RabbitMq` for test |
| `IBM_MQ_HOST` | IBM MQ broker IP |
| `IBM_MQ_PORT` | Default `1414` |
| `IBM_MQ_CHANNEL` | Server-connection channel name |
| `IBM_MQ_QUEUE_MANAGER` | Queue manager name |
| `IBM_MQ_USER_ID` | MQ application user |
| `IBM_MQ_PASSWORD` | MQ application password |
| `IBM_MQ_INJECT_POOL_SIZE` | Inject connection pool size (recommend `8`) |
| `IBM_MQ_CAPTURE_SESSION_COUNT` | Capture reader count (recommend `8`) |
| `IBM_MQ_CAPTURE_WAIT_INTERVAL_MS` | MQGET wait interval ms (recommend `2000`) |
| `INJECT_QUEUE` | Primary inject queue name |
| `CAPTURE_QUEUE` | Capture queue name |
| `MT_INJECT_QUEUE` | Per-format MT inject queue (leave empty to share with `INJECT_QUEUE`) |
| `MX_INJECT_QUEUE` | Per-format MX inject queue (leave empty to share with `INJECT_QUEUE`) |
| `BACKPLANE_PROVIDER` | `Redis` |
| `REDIS_CONNECTION_STRING` | Redis connection string (container-internal) |
| `BACKPLANE_CHANNEL` | Pub/sub channel name |
| `MEDIATOR_DEFAULT_TIMEOUT_MS` | Default request timeout |
| `MEDIATOR_MAX_TIMEOUT_MS` | Maximum allowed timeout |
| `MEDIATOR_MAX_PENDING_REQUESTS` | In-flight request cap (backpressure) |
| `MEDIATOR_SHUTDOWN_DRAIN_TIMEOUT_MS` | Graceful shutdown drain window |
| `CORRELATION_MT_FIELD_TAG` | MT block 3 field tag for UETR (`121`) |
| `CORRELATION_MX_ELEMENT_NAME` | MX element local-name for UETR (`UETR`) |
| `LOG_LEVEL` | Root log level (`Warning` in prod) |
| `LOG_LEVEL_MEDIATOR` | Mediator namespace log level |
