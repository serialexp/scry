<p align="center">
  <img src="logo.svg" alt="scry logo" width="160" height="160">
</p>

<h1 align="center">scry</h1>

<p align="center"><em>One observability backend. Four signals. One screen of config.</em></p>

`scry` is an opinionated, single-binary replacement for the Grafana
observability stack (Loki + Tempo + Mimir + Pyroscope). It stores
**metrics, logs, traces, and profiles** as immutable parquet blocks in
S3-compatible object storage, and serves queries from the same bucket.

## Why

Running the Grafana stack in production means standing up four services,
each with its own ring, distributor, ingester, querier, compactor, and
store-gateway, each with its own schema/index format, each with its own
retention story, and a per-tenant config matrix on top. The config
surface is enormous and most of it exists to serve scaling concerns that
do not apply to a homelab or a small team.

The observation underneath the four pillars is that they are the same
thing in different costumes:

> A timestamped record with a set of labels and a payload, stored in an
> immutable block in object storage, queried by `(time range, label
> predicate, payload predicate)`.

If you accept that, you get one shared storage framework with per-signal
parquet schemas and sidecars, one compaction/retention framework, and one
DataFusion query service surfaced through per-signal views. That's `scry`.

## What `scry` is

- **One multicall binary for the operator roles** (`scry`, with subcommands).
  Ingest, query, agent, gateway, compaction, retention, and the web UI run as
  separately selected roles; `scry ingest --mode full` embeds convergence and
  lease-guarded compaction/retention loops.
- **One native wire protocol.** The agent and other native producers ship
  batched, compressed records over a binschema-defined wire
  ([`proto/ingest.schema.json`](proto/ingest.schema.json)) — a flat tagged
  union, big-endian, 32 MiB frame cap. The gateway additionally terminates
  supported foreign push protocols and converts them to scry batches.
- **Two ways to feed it:**
  - the **agent** (`scry agent`) — a per-node collector that tails CRI
    container logs **and scrapes Prometheus `/metrics` endpoints**
    (static `--scrape-target`, `prometheus.io/scrape` annotations, the
    node's kubelet/cadvisor, and label-selector pod discovery), plus CPU pprof
    from explicitly opted-in pods, shipping enabled signals over the native wire.
    A node-side **keep-only label allow-list** (`--keep`, opt-in) lets a busy node
    forward only the streams that match, dropping the rest before they
    hit the wire (D-043);
  - the **gateway** (`scry gateway`) — a **fan-out hub**. It terminates
    *foreign push protocols*: **OTLP traces/logs/structured metrics** over HTTP
    (protobuf or JSON, optional gzip) and gRPC, **Loki push** (JSON or
    raw-Snappy protobuf), **legacy and Push v1 Pyroscope**, and **Prometheus
    Remote Write 1.0/2.0**; plus, opt-in, the
    **native binschema wire** (so the agent can point at it too) — then
    forwards every accepted record to *all* compatible
    downstream sinks at once: any of the scry ingest server, **Grafana
    Loki**, **OpenSearch** (both logs only), and/or **Mimir** (metrics only,
    via remote-write). Every sink is opt-in — a gateway that only tees logs
    to Loki/OpenSearch needs no scry server at all. All in → all out, no routing config (for
    anything more selective, run a second gateway). See [Point existing
    telemetry at scry](#point-existing-telemetry-at-scry).
- **Parquet on S3-compatible object storage** as the durable source of truth.
  SQLite catalogs are rebuildable local caches, and signal-specific index
  sidecars live beside blocks in the bucket—there is no separately operated
  distributed index database such as Cassandra, Bigtable, or boltdb.
- **WAL on local SSD** as the ingestion buffer and crash-safety
  mechanism. RAM cannot grow unboundedly under load.
- **DataFusion** as the query engine. We don't reinvent column pruning,
  predicate pushdown, or vectorised execution.
- **Multi-writer capable.** Ingest writers do not coordinate block creation;
  UUID paths prevent collisions. Destructive maintenance is separately fenced
  through Valkey leases when multiple instances share a bucket.

## What `scry` is not

- **Not a planetary-scale system.** No hash ring. No memberlist. No
  distributor/ingester/querier/store-gateway split. If you are running
  hundreds of TB/day, `scry` is not the answer; Mimir is.
- **Not multi-tenant.** One deployment, one tenant. Run more deployments
  if you need more tenants. (The gateway ignores `X-Scope-OrgID`.)
- **Not a drop-in for their query APIs.** The native query path is
  DataFusion SQL, surfaced through scry's own UI; PromQL is demoted (the
  own-UI direction removes the need for a Grafana-compat driver), and
  LogQL/TraceQL aren't implemented. The gateway translates a curated subset
  of foreign *push* protocols at the edge, but scry's storage, query, and
  native wire are its own — the reason the upstream protocols are messy is
  precisely the kind of accidental complexity we're escaping.
- **Not (yet) a Grafana drop-in.** scry has its *own* source-built query UI —
  a desktop app and a browser server (`scry web`) with per-signal views, plus
  browser-hosted scalar alert rule CRUD/state visibility, a single-trace waterfall,
  a frames overview, and a logs reader — but
  **Grafana datasource adapters** (keep your existing dashboards) are a
  later milestone, as is flamegraph rendering for profiles.
- **Not configurable for the sake of being configurable.** Every knob
  added is a knob someone has to understand, document, and defend. The
  total config file should fit on one screen. If it grows past that
  without a *very* good reason, we've failed.

## Status

Scry is pre-1.0, but the storage + query spine and all four signal paths are
real. Architecture is documented in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md); decisions in
[`docs/decisions.md`](docs/decisions.md); the native wire protocol in
[`proto/ingest.schema.json`](proto/ingest.schema.json).

- **All four signals** — metrics, logs, traces, profiles — flow the whole
  way and query back: producer → native wire → per-writer WAL → parquet
  blocks on S3-compatible storage → SQLite catalog → DataFusion-backed
  query (local `scry get` CLI or the `scry query` daemon over a
  binschema-framed wire). See [GitHub Releases](https://github.com/serialexp/scry/releases)
  for the current version; `scripts/smoke.sh` exercises the full ingest → store → query round-trip
  live for each signal, including a `--trace-id` by-id lookup for traces
  and a `--grep` ≡ `body LIKE` equivalence check for logs.
- **Metrics** and **logs** preselect via a per-block postings sidecar on
  AND'd label matchers. **Traces** and **profiles** carry no postings —
  matcher / time / trace-id filters push down as parquet row predicates
  and row-group statistics prune. Traces additionally support a
  trace-by-id lookup (`--trace-id`, sorted-column pruning) and promoted
  resource-column matchers (`service.name`, …); profiles are retrieval by
  time + label with the raw pprof blob streamed back untouched.
- **Full-text log search** (`--grep` / `body_contains`): a per-block
  byte-trigram **bloom skip sidecar**, built inline at block seal, lets a
  substring query skip whole blocks that can't contain the term (one-sided
  error — false positives cost a scan, never a missed match; the exact
  `contains` predicate is the backstop). ~1–3% storage overhead. See D-035.
- **The gateway** is a **fan-out hub**: it terminates OTLP traces, logs, and
  structured metrics over HTTP and gRPC, Loki JSON/protobuf push, legacy and
  Push v1 Pyroscope, and Prometheus Remote Write 1.0/2.0 (plus the native binschema wire,
  opt-in), then forwards every accepted record
  to all compatible downstream sinks — any of the scry
  server, Grafana Loki, OpenSearch (logs only), and/or **Mimir**
  (metrics only, emitted as Remote Write 1.0 — D-044). Every sink is opt-in (no scry
  server required if you only tee to Loki/OpenSearch). All in → all out,
  no routing config (D-041). An optional custom CA (`--ca-cert`) covers
  the HTTP sinks. The
  **OpenSearch sink self-manages** (D-042): `--opensearch-index` is a
  *prefix*, logs route per service to rolling data streams
  `<prefix>-<service>` (or `<prefix>-general`), and the sink creates and
  continuously re-asserts the ISM rollover policy (size+age, no
  auto-delete) and an index template with `flat_object` label mappings —
  so cluster-side drift can't silently break ingest. For Amazon OpenSearch
  Service / Serverless, `--opensearch-aws-sigv4` signs every request with
  AWS SigV4 (creds + region from the default AWS chain — never argv).
  `scripts/smoke-gateway.sh` exercises Loki JSON/protobuf, OTLP
  logs/metrics/traces over HTTP (protobuf/JSON, with and without gzip) and gRPC,
  Remote Write 1.0, and both Pyroscope receivers through the scry sink, then
  verifies stored/query row counts for all four signals.
- **`scry agent`** is a per-node collector (Alloy replacement): it tails
  Kubernetes pod logs, **scrapes Prometheus `/metrics` endpoints**, and can
  **pull CPU pprof** from explicitly opted-in pods, shipping all enabled signals
  over one native-wire connection. Scrape targets come from
  static `--scrape-target` URLs, pods annotated `prometheus.io/scrape`, the
  node's own **kubelet/cadvisor** (HTTPS :10250, SA bearer, configurable TLS),
  and **label-selector pod SD** (`[[metrics.scrape_pods]]`); a **hand-rolled**
  exposition parser maps samples to series, each scrape synthesizes `up` +
  `scrape_duration_seconds`, and a node-side `--keep` allow-list filters both
  logs and metrics. Sealed by `scripts/smoke-agent-metrics.sh` +
  `scripts/smoke-agent-kubelet.sh` (D-043, D-045, D-048).
- **Lifecycle: compaction + retention + multi-instance.** Size-tiered
  compaction merges the K smallest blocks in a `(signal, date, level)`
  partition into the next level (DataFusion sort-merge, sidecars rebuilt;
  D-036) and per-signal retention reaps wholly-expired blocks (opt-in,
  dry-run by default; D-037). 1–N identical instances share one bucket,
  coordinated through **Valkey** — a lease elects a single compaction /
  retention winner (a *correctness* requirement; blocks are UUID- not
  content-addressed) and pub/sub + cursor polling + full-walk converge
  every catalog on the bucket (D-038/D-039). Without Valkey, catalog
  convergence falls back to polling/full-walk; destructive maintenance pauses
  unless `--allow-unfenced-maintenance` explicitly asserts single ownership.
  Sealed by `MULTI=1 scripts/smoke.sh`.
- **A query UI.** A SolidJS app can run as a source-built Tauri **desktop**
  binary (native socket to `scry query`) or in the **browser** via a
  source/home deployment of `scry web` (a password-gated, SSRF-safe byte-pipe
  that can fan out to several `scry query` upstreams, picked by id). Release
  archives and the container image currently omit these frontend assets. It has per-signal views, a
  single-trace waterfall, a frames overview, a logs reader, and live logs/
  metrics fed through the queryd tail front door (D-040, D-046, D-062/D-065).
  Sealed by `scripts/smoke-webui.sh` and `scripts/smoke-webui-tail.sh`.
- **Scalar alert evaluation.** The separate `scry alert` role stores immutable
  monitor revisions and fenced state transitions in object storage, folds a local
  `alerts.sqlite`, schedules aligned ungrouped scalar SQL through ordinary queryd
  admission after a lateness allowance (`--evaluation-delay`, default 90 s, above
  ingest's 60 s block flush age), and coordinates per monitor through Valkey (or an
  explicit locally locked single-writer mode). The browser exposes shared-admin rule CRUD,
  validation, current Inactive/Pending/Firing/Recovering/NoData/Error state, and
  separate notification-target CRUD/preview/test-send administration via a
  CSRF-protected direct webui-to-alertd proxy. Built-in target payloads include Generic
  JSON, Slack-compatible JSON, and Cross Notifier's `/notify` contract. A monitor
  notifies up to seven selected targets when it fires and when it resolves: signed
  webhooks to public HTTPS receivers, at least once, retried for up to six hours. The
  Deliveries view shows every attempt. A silence holds the notifications of all or
  selected monitors for a set time, then sends what is still firing (D-080). Set
  `--public-url` for links back to the monitor.
  Sealed by `scripts/smoke-alerts.sh`.
- **Error occurrence foundation.** Canonical logs producers emit raw-record v1;
  ingest uniformly redacts structured sensitive keys on every logs/traces path,
  stamps trusted receipt time before WAL, and stores raw-record v2 in logs Parquet/
  query schema v3 (`received_ts_unix_nano`). The bounded, periodic single-writer
  `scry errors` role conditionally establishes deployment identity, extracts only
  eligible schema-3/raw-2 exception logs with strict producer IDs, publishes
  immutable metadata-last occurrence Parquet with conditional creates, and folds a
  deployment-bound rebuildable `errors.sqlite`. Occurrences are grouped into issues
  by a versioned type/message fingerprint (`fp-v2`) with a durable per-generation
  cursor. In a cluster, the `scry ingest --mode full --errors-db` instance holding the Valkey
  lease `lease/errors/project` does this work with fenced writes and publishes an
  `errors.sqlite` snapshot; a new holder adopts it, and `scry query --errors-db`
  refreshes and hot-swaps its copy (`--errors-refresh-interval`). The browser
  `/errors` inbox and `/errors/:issueId` detail read issues over the query wire
  (100 rows by default, clamped to 1000). This is implemented but not deployed;
  browser intake, issue workflow, rich occurrence inspection, artifacts/
  symbolication, accepted-record hints, and incremental snapshots/GC remain ahead.
- **Bounded query and operations surfaces.** Queryd enforces a default one-hour
  look-back for otherwise unbounded requests, bounded DataFusion/cache budgets,
  result caching, label suggestions, and per-phase timing. Ingest/query/gateway
  expose the shared status dashboard and `/stats.json`; with Valkey these local
  snapshots aggregate into a Fleet view, while Valkey-free deployments report
  local status. Catalog snapshots accelerate cold query startup, and merged
  history+live logs bridge durable blocks with in-flight records.

Still ahead: profiles **flamegraph aggregation** (pprof parse +
stack-merge — backend work for when a UI renders it; Grafana consumes
pre-aggregated data) and **Grafana datasource adapters** (v1.0). PromQL is
demoted now that scry has its own query UI. See the milestone table below.

## Workspace

```
crates/
  binschema-runtime/   vendored binschema Rust runtime (regenerated by scripts/gen-proto.sh)
  storage-layout/      shared object-key namespace classifier (scry-storage-layout)
  proto/               generated bindings + framing/fingerprint/build helpers (scry-proto)
  objstore/            S3-compatible object store wrapper + buffer pool (scry-objstore)
  wal/                 per-writer write-ahead log (scry-wal)
  block/               parquet block builder/reader, per-signal (scry-block)
  catalog/             SQLite block catalog + bucket reconcile (scry-catalog)
  server/              ingest server library: listener, handshake, pipeline (scry-server)
  query/               DataFusion query engine; library behind the `scry get` one-shot CLI (scry-query)
  scry-queryd/         library behind the `scry query` daemon (binschema-framed wire)
  scry-list/           library behind the `scry list` catalog inspector / bucket reconciler
  scry-webui/          library behind the `scry web` browser query UI server: serves the SolidJS app + relays queries to one of N configured `scry query` targets, selected by id (D-040, D-046)
  compact/             size-tiered compaction engine; library behind `scry compact` (D-036)
  retention/           per-signal TTL retention engine; library behind `scry retention` (D-037)
  valkey/              Valkey client: namespaced leases, block events, tail/status/deletion registries (scry-valkey)
  cluster/             multi-instance convergence + lease-guarded maintenance (scry-cluster)
  status/              shared local/Fleet status snapshots and HTTP dashboard (scry-status)
  errors/              error occurrence identity, extraction, immutable projection, SQLite fold, grouping, and snapshots (scry-errors)
  scry-errorsd/        bounded single-writer `scry errors` manifest/reconciliation role; clustered processing runs in ingestd
  alert/               durable scalar monitor validation, state machine, object records, and SQLite projection (scry-alert)
  scry-alertd/         clustered/local `scry alert` scheduler and authenticated private control API
  resources/           shared bounded-resource accounting and admission helpers (scry-resources)
  duration/            checked CLI duration parser shared by operator roles (scry-duration)
  match/               shared Prometheus-style label matcher grammar (scry-match)
  httpsig/             shared HTTP client + AWS SigV4 support (scry-httpsig)
  client/              reusable native-wire client, shared by agent + gateway (scry-client)
  agent/               per-node agent: CRI logs + Prometheus scrapes + opted-in pprof (scry-agent)
  gateway/             optional native wire plus OTLP/Loki/Pyroscope/Remote Write 1.0+2.0 in → scry + Loki + OpenSearch + Mimir out (scry-gateway)
  tail/                live logs/metrics tail client and reusable subscriber (scry-tail)
  replay-opensearch/   PIT/search_after OpenSearch log replay tool (scry-replay-opensearch)
  noise-spewer/        TCP client; emits random metrics/logs/traces/profiles
  scry-ingestd/        `scry ingest` role; --mode full runs convergence and maintenance
  scry-compactd/       coordinated standalone compaction role
  scry/                the single multicall binary; clap subcommands wrap every operator role above
proto/                 binschema source-of-truth schemas
desktop/               Tauri + SolidJS query app (frontend bundle shared with scry-webui; not a workspace member)
deploy/k8s/            Kubernetes manifests: ingest server (StatefulSet+PVC), query daemon (Deployment), agent (DaemonSet)
Dockerfile             one image, one `scry` binary, many roles: `scry ingest` + `scry query` + `scry agent` + `scry gateway` + `scry list` (`scry web` is home-machine only)
scripts/gen-proto.sh        regenerate Rust bindings from proto/*.schema.json
scripts/smoke.sh            per-signal ingest → store → query; MULTI=1 adds two-instance coverage
scripts/smoke-gateway.sh    selected foreign receivers → scry sink → store/query, exact signal counts
scripts/smoke-agent-*.sh    agent Prometheus/config/kubelet paths → store → query
scripts/smoke-tail*.sh      direct/queryd live logs and metrics tail
scripts/smoke-live.sh       merged historical + in-flight logs query
scripts/smoke-catalog-snapshot.sh  cold query bootstrap from the catalog snapshot
scripts/smoke-status.sh     local and Valkey-aggregated Fleet status
scripts/smoke-webui*.sh     browser auth/query and streaming tail paths
scripts/smoke-osreplay.sh   OpenSearch replay → store → query
scripts/dev-seaweedfs-up.sh local single-node SeaweedFS (S3) for smokes + conditional-write tests
scripts/dev-valkey-up.sh    local single-node Valkey for the multi-instance smoke
```

## Install

Grab the prebuilt `scry` CLI/server binary for your platform:

```bash
curl -fsSL https://raw.githubusercontent.com/serialexp/scry/main/install.sh | sh
```

It downloads the latest release tarball for your OS/arch, verifies its
checksum when the sidecar and a supported checksum tool are available, and
installs `scry` to `/usr/local/bin` (or `~/.local/bin`). Linux
binaries are fully-static **musl** builds — one binary per arch that runs on any
distro regardless of glibc; macOS binaries are native (Apple Silicon + Intel).
This is the **headless CLI/operator** binary (`scry ingest`, `scry query`,
`scry agent`, `scry gateway`, `scry replay-opensearch`, …). Release archives do
not currently include Tauri desktop bundles or an embedded browser bundle; for
the desktop GUI, clone the repository and run `desktop/install.sh --local`.

Prefer to pin a version or a package? The alternatives:

```bash
# A specific release, by hand — choose VERSION from the Releases page:
VERSION=0.22.2
curl -fsSLO "https://github.com/serialexp/scry/releases/download/v${VERSION}/scry-${VERSION}-linux-x86_64.tar.gz"
tar -xzf "scry-${VERSION}-linux-x86_64.tar.gz" && install -m0755 scry ~/.local/bin/

# Or run the image directly (headless CLI/operator roles):
docker pull serialexp/scry:latest
```

## Build and run locally

First clone? Enable the formatting pre-commit hook once — it rejects any commit
whose staged Rust isn't `rustfmt`-clean, so formatting churn never accumulates:

```bash
git config core.hooksPath .githooks
```

```bash
cargo build --release --workspace

# Ingest server (add --storage --wal-dir … --catalog … to persist; see below):
./target/release/scry ingest --listen 127.0.0.1:4000

# Canonical logs acceptance is an explicit, mutually negotiated opt-in. Producers
# send raw-record v1; ingest redacts and stamps trusted receipt time before WAL,
# producing raw-record v2 and logs Parquet/query schema v3. Existing agents and
# non-OTLP log inputs remain on legacy logs v1. Once a shared logs WAL contains
# canonical frames, do not roll that ingester back before logs-v2 replay support.
./target/release/scry ingest --listen 127.0.0.1:4000 --enable-logs-v2

# Feed it synthetic load over the native wire:
./target/release/noise-spewer --addr 127.0.0.1:4000 --rate 50 --duration 3s
```

You'll see the sink report something like
`batches=150 samples=15200 log_entries=2280 spans=740 profiles=37 rejected=0`.

To build the browser UI into `scry web`, use the explicit source/home path
(`bun` required):

```bash
SCRY_EMBED_WEBUI=1 cargo install --path crates/scry --locked --force
# On the configured home machine, `just recompile-webui` also restarts its service.
```

To collect real telemetry, run the **agent** — it tails CRI container logs,
scrapes Prometheus `/metrics`, and optionally pulls CPU pprof, shipping enabled
signals to the server over one native-wire connection:

```bash
# Logs only: tail this node's container logs (pod-watch enriches labels).
# Local testing against a fixture tree: add --no-discovery --from-start.
./target/release/scry agent --server-addr 127.0.0.1:4000

# Metrics: scrape one or more static targets (in addition to any pods
# annotated prometheus.io/scrape, when the pod watch is on):
./target/release/scry agent --server-addr 127.0.0.1:4000 \
  --scrape-target http://127.0.0.1:9100/metrics \
  --scrape-target http://127.0.0.1:8080/metrics \
  --scrape-interval 15s --scrape-default-job node

# Static-target metrics without Kubernetes discovery (log scanning remains enabled):
./target/release/scry agent --server-addr 127.0.0.1:4000 \
  --no-discovery --scrape-target http://127.0.0.1:9100/metrics
```

Each scraped series carries `__name__` + the target's
`job`/`instance`/`namespace`/`pod`/`node` labels, and every scrape
synthesizes `up` + `scrape_duration_seconds` so a down target is data, not
absence. The same `--keep` allow-list (see below) filters both logs and
metric series. Bearer auth for a scrape target: `--scrape-bearer
@/path/to/token` (the `@` reads from a file so the secret isn't on argv).

Processing-pipeline features are owned by a **TOML config file** (`--config`,
`SCRY_AGENT_CONFIG` env) rather than flags — flags own runtime
(connection/intervals/targets), the file owns label manipulation and field
extraction:

```bash
# agent.toml (usually a ConfigMap mount)
#   Config owns the pipeline; flags own runtime.
#
#   [logs]              per-signal keep, static_labels, label_map
#   [logs.json]         JSON body field extraction
#   [metrics]           per-signal keep, static_labels, label_map
#
# When --config is set, --keep must be empty (move it into the file).

cat > agent.toml <<'TOML'
[logs]
static_labels = { cluster = "gothab-prod" }

[logs.json]
labels = ["level", "app"]
metadata = ["request_id", "trace_id"]
message_field = "msg"

[metrics]
static_labels = { cluster = "gothab-prod" }
label_map = { container_name = "container" }
TOML

scry agent --server-addr scry:4000 \
  --config agent.toml \
  --scrape-target http://127.0.0.1:9100/metrics
```

Six features (D-047): (1) per-signal `keep`, (2) `label_map` surfacing
(k8s_<key> → chosen name), (3) `static_labels` injection, (4) JSON body
fields → stream labels (→ postings, low cardinality), (5) JSON body fields
→ per-entry structured attributes (`Map<Utf8,Utf8>` column), (6) metric
label key rename + old-key suppression. `deny_unknown_fields` catches typos
loudly at startup. Sealed by `scripts/smoke-agent-config.sh`.

CPU profiling is operator-enabled in the same file while workload owners select
one regular container from an opted-in pod:

```toml
[profiles]
enabled = true
interval = "60s"
duration = "10s"
timeout = "15s"
max_body_bytes = 8388608
static_labels = { cluster = "gothab-prod" }
```

```yaml
metadata:
  labels:
    profiles.scry.dev/enabled: "true"
  annotations:
    profiles.scry.dev/port: "6060"
    # Required only for multi-container pods; exactly one regular container is profiled.
    profiles.scry.dev/container: "api"
    # profiles.scry.dev/path: /debug/pprof/profile
    # profiles.scry.dev/scheme: http
```

With one regular container the container annotation may be omitted. Init and
ephemeral containers are never eligible. Pulls are non-overlapping, responses
are bounded and validated as pprof, and raw payloads are normalized to gzipped
pprof before native-wire shipment. Pod annotations cannot raise duration,
frequency, timeout, or size ceilings.

The `[metrics]` section also owns two more SD pieces for k8s parity (D-048):
**kubelet/cadvisor scraping** and **label-selector pod discovery**.

```bash
cat > agent.toml <<'TOML'
[metrics]
static_labels = { cluster = "gothab-prod" }

# Scrape this node's own kubelet over HTTPS (:10250). Needs the NODE_IP
# downward-API env + the nodes/metrics+nodes/proxy RBAC rule.
[metrics.kubelet]
enabled = true
# address  = "https://${NODE_IP}:10250"   # default; ${NODE_IP}/${NODE_NAME} interpolated
cadvisor = true   # /metrics/cadvisor → job=cadvisor (per-container metrics)
kubelet  = true   # /metrics          → job=kubelet  (kubelet self)
# bearer_file = "/var/run/secrets/kubernetes.io/serviceaccount/token"  # default; re-read per scrape
[metrics.kubelet.tls]
insecure_skip_verify = true   # default (kubelet cert rarely has a SAN for the IP)
# ca_file = "/etc/scry/kubelet-ca.pem"   # verify instead of skip-verify

# Node-local pod-label SD: scrape matching pods without prometheus.io/scrape
# annotations (no new RBAC — reuses the pod watch). Repeatable.
[[metrics.scrape_pods]]
job = "node-exporter"
selector = { "app.kubernetes.io/name" = "node-exporter" }
port = 9100
TOML

# In-cluster, wire NODE_IP from the downward API (fieldRef: status.hostIP):
scry agent --server-addr scry:4000 --config agent.toml --node-ip "$NODE_IP"
```

Kubelet scraping uses a configurable TLS posture (default skip-verify, matching
Prometheus' stock cadvisor job) and a `bearer_file` re-read on every scrape so a
rotating ServiceAccount token is followed. It needs a new ClusterRole rule
(`nodes/metrics` + `nodes/proxy`, GET); pod-label SD needs none. See
`deploy/k8s/agent-rbac.yaml`, `deploy/k8s/agent-daemonset.yaml`, and
`deploy/k8s/agent-config.example.yaml`. Sealed by
`scripts/smoke-agent-kubelet.sh`.

To accept foreign push protocols, run the gateway alongside the server:

```bash
# Terminates OTLP/Loki/Pyroscope/remote-write on :4318, forwards to the server:
./target/release/scry gateway --listen 0.0.0.0:4318 --upstream 127.0.0.1:4000

# Add OTLP/gRPC for traces, logs, and structured metrics. OTLP/HTTP also accepts
# protobuf or JSON, with optional gzip, on /v1/{traces,logs,metrics}:
./target/release/scry gateway \
  --listen 0.0.0.0:4318 --listen-otlp-grpc 0.0.0.0:4317 \
  --upstream 127.0.0.1:4000

# Fan-out hub: also accept the native wire (so the agent can point here) and
# tee logs to Loki + OpenSearch alongside scry (all in → all out):
./target/release/scry gateway \
  --listen 0.0.0.0:4318 --listen-wire 0.0.0.0:4000 \
  --upstream scry-server:4000 \
  --loki-url http://loki:3100 \
  --opensearch-url http://opensearch:9200 \
  --opensearch-index scry-logs
# --opensearch-index is a prefix: logs route to per-service rolling data
# streams <prefix>-<service> (or <prefix>-general); the sink manages the
# ISM rollover policy and index template.

# Logs-only: no scry server at all, just tee to Loki + OpenSearch:
./target/release/scry gateway \
  --listen 0.0.0.0:4318 \
  --loki-url http://loki:3100 --opensearch-url http://opensearch:9200

# Amazon OpenSearch Service (managed) / Serverless: sign every request (bulk
# writes AND the self-management calls) with AWS SigV4. Creds + region come
# from the default AWS chain (env / profile / EKS IRSA / IMDS) — never argv.
./target/release/scry gateway \
  --listen 0.0.0.0:4318 \
  --opensearch-url https://search-foo.us-east-1.es.amazonaws.com \
  --opensearch-index scry-logs \
  --opensearch-aws-sigv4 --opensearch-aws-region us-east-1
  # --opensearch-aws-service defaults to `es`; use `aoss` for Serverless.

# Tee metrics to Mimir (remote-write out). --mimir-tenant sets X-Scope-OrgID
# for multi-tenant Mimir; --ca-cert adds a private CA for the HTTPS sinks:
./target/release/scry gateway \
  --listen 0.0.0.0:4318 \
  --upstream scry-server:4000 \
  --mimir-url https://mimir:9009 --mimir-tenant team-a \
  --ca-cert /etc/scry/internal-ca.pem

# Publish gateway forwarding status into Fleet and expose the same view locally:
./target/release/scry gateway --upstream scry-server:4000 \
  --valkey-url redis://valkey:6379 --valkey-namespace production \
  --stats-listen 127.0.0.1:4098
```

Every sink is opt-in (`--upstream`, `--loki-url`, `--opensearch-url`,
`--mimir-url`); at least one must be configured. `--listen-wire` and
`--listen-otlp-grpc` are opt-in; with neither bound, the gateway serves only the
foreign HTTP protocols. The scry sink connects lazily, so a down/absent scry server never
blocks startup. OTLP logs are sent as canonical producer raw-record v1 when the
upstream was started with `--enable-logs-v2`; ingest stamps them before WAL as
raw-record v2 and stores logs schema 3. The gateway refuses a lossy v1 downgrade for
those batches when that capability is unavailable. A configured Scry sink
must return a batch acknowledgement before the gateway returns success.
Remote Write accepts v1 and v2 with their standard `proto=`
Content-Type parameter; parameter-less v1 requests must send
`X-Prometheus-Remote-Write-Version: 0.1.0`. Loki/OpenSearch are logs-only;
Mimir is metrics-only and emits Remote Write 1.0 to `{url}/api/v1/push`;
traces and profiles can only reach the scry sink.
`--ca-cert` (a PEM bundle) adds a custom CA on top of the built-in roots for
the Loki/OpenSearch/Mimir HTTPS clients. These destinations use independent
best-effort queues and count drops when a queue is full. With `--valkey-url` (or
`SCRY_VALKEY_URL`) the gateway appears in Fleet; `--valkey-namespace` follows
the daemon namespace convention. `--stats-listen` independently serves a local
`/stats.json` + dashboard. Gateway status separates protocol/transport inbound
accept/reject counts, queue admission drops, retries, and final downstream
outcomes rather than inferring delivery from access logs.

End-to-end smoke tests (require local SeaweedFS — `scripts/dev-seaweedfs-up.sh`):

```bash
SIGNAL=metrics scripts/smoke.sh   # ingest → store → query round-trip, native wire
SIGNAL=both    scripts/smoke.sh   # metrics + logs through one sink
MULTI=1        scripts/smoke.sh   # two instances on one bucket (needs dev-valkey-up.sh)
scripts/smoke-gateway.sh          # OTLP HTTP/gRPC + Loki + Pyroscope + Remote Write 1.0 → scry
scripts/smoke-agent-metrics.sh    # scry agent Prometheus scrape → store → query
scripts/smoke-agent-config.sh     # scry agent TOML pipeline (logs json + metric label_map)
scripts/smoke-agent-kubelet.sh    # kubelet TLS + bearer scraping → store → query
scripts/smoke-tail.sh             # direct live logs tail
scripts/smoke-tail-queryd.sh      # Valkey-discovered queryd tail front door
scripts/smoke-tail-metrics.sh     # live metrics, direct + queryd relay
scripts/smoke-live.sh             # merged stored + in-flight logs query
scripts/smoke-catalog-snapshot.sh # cold catalog restore + convergence
scripts/smoke-status.sh           # local + Fleet status
scripts/smoke-webui.sh            # browser auth/query + multi-target relay
scripts/smoke-webui-tail.sh       # shipped browser client through streaming relay
scripts/smoke-alerts.sh           # monitor → notification delivery → silence → browser proxy → cold rebuild
scripts/smoke-osreplay.sh         # OpenSearch replay → store → query
# Agent pprof HTTP/normalization + Kubernetes selection are covered by focused Rust tests;
# storage/query profile round-trip remains covered by SIGNAL=profiles scripts/smoke.sh.
```

## Releases

Releases are driven by conventional commits and `just-release`, on Gothab
Actions. On each push to `main`, `.gothab/workflows/release.yml` invokes
just-release: ordinary commits create or update its release PR, while a merged
`release: X.Y.Z` commit enters post-release mode. The latter builds and pushes
the image and CLI archives first, then just-release creates the tag and Gothab
release, and the workflow attaches the CLI archives to it. Do not create or push
release tags manually. Dispatching the workflow by hand is a dry run that builds
everything and publishes nothing (the command is in the workflow's header).

Repository Actions settings must allow Actions to create pull requests. The
release workflow intentionally has no `CARGO_REGISTRY_TOKEN`: Scry publishes
binary archives and a container image, not its internal crates.

## Deploy (Kubernetes)

One image, `serialexp/scry:latest` (multi-arch `linux/amd64` + `linux/arm64`),
carries the headless/operator roles; the manifest's `command:` selects which
role runs. The browser UI is a separate source/home-machine deployment because
the image does not embed frontend assets.

**Prerequisite:** a dedicated S3-compatible bucket (AWS S3, Cloudflare R2,
Hetzner Object Storage, SeaweedFS, Garage, MinIO, …). Existing block storage needs
ordinary S3 operations; future control-plane roles additionally require conditional
create and ETag CAS and fail closed unless the semantic capability probe passes.
Configure its endpoint, region,
bucket, and addressing mode with `SCRY_OBJSTORE_ENDPOINT`,
`SCRY_OBJSTORE_REGION`, `SCRY_OBJSTORE_BUCKET`, and
`SCRY_OBJSTORE_PATH_STYLE`. For AWS, omit `SCRY_OBJSTORE_ACCESS_KEY_ID` and
`SCRY_OBJSTORE_SECRET_ACCESS_KEY`: scry uses the standard AWS credential chain
(environment, shared profile, web identity/IRSA, ECS task or EKS Pod Identity,
then EC2 IMDS), including automatic refresh of temporary credentials. For
non-AWS services, explicit `SCRY_OBJSTORE_ACCESS_KEY_ID` and
`SCRY_OBJSTORE_SECRET_ACCESS_KEY` remain available; temporary credentials may
also set `SCRY_OBJSTORE_SESSION_TOKEN`.

The object-store client's timeouts and retry budget are also configurable. Unset
(or empty) variables keep the defaults shown, which are the `object_store`
crate's own except for repeated reads; every role that opens the bucket reads them.

| Variable | Default | Meaning |
|---|---|---|
| `SCRY_OBJSTORE_REQUEST_TIMEOUT_SECS` | `30` | Per-request timeout, from connect to the end of the response body. Raise it for slow links carrying large parts. Minimum 1. |
| `SCRY_OBJSTORE_CONNECT_TIMEOUT_SECS` | `5` | TCP/TLS connect timeout. Minimum 1. |
| `SCRY_OBJSTORE_MAX_RETRIES` | `10` | Retries of a failed request (5xx, 429, timeouts and connection errors); `0` disables retrying. |
| `SCRY_OBJSTORE_RETRY_TIMEOUT_SECS` | `180` | Total time a request may spend retrying before its error is returned. Minimum 1. |
| `SCRY_OBJSTORE_REPEAT_READ_AFTER_MS` | `1000` | A read without an answer after this long, plus 500 ms per MiB, is sent again, and the first answer counts (D-082). `0` never repeats reads. |

Catalog snapshots (`_catalog/snapshot.sqlite`) are streamed in both directions:
uploads use multipart parts of 8 MiB from the file on disk, and restores stream
to a temporary file (refusing snapshots over 16 GiB), `fsync` it, and remove any
stale SQLite `-wal`/`-shm`/`-journal` sidecars before moving it into place, so
neither direction holds the catalog in memory.

### Object-storage bucket recommendations

Scry treats the bucket as its source of truth and manages immutable blocks as
sets of objects (parquet plus metadata and signal-specific sidecars). Configure
the bucket accordingly:

- Keep it private, block public access, disable ACLs where supported, and enable
  server-side encryption. On AWS, SSE-S3 is sufficient unless your policy
  requires a customer-managed KMS key.
- Start with an immediately-readable general-purpose tier such as **S3
  Standard**. Standard-IA or Intelligent-Tiering can suit older data after
  accounting for retrieval, minimum-duration, and per-object monitoring fees.
  Do **not** transition live Scry objects to Glacier or another archive tier
  that requires restoration before reads; queries expect immediate range GETs.
- Do **not** configure provider lifecycle expiration for current objects. Scry
  retention deletes a complete block and all of its sidecars together; an S3
  lifecycle rule operates on individual objects and can leave a block
  incomplete. Configure retention in scry instead.
- Leave bucket versioning off unless recovery from accidental deletion is an
  explicit requirement. Compaction and retention deliberately delete objects,
  so versioning otherwise retains—and bills for—every old block. If versioning
  is enabled, expire noncurrent versions after a deliberately chosen short
  recovery window.
- Disable Object Lock/retention holds on this bucket because they prevent scry's
  compaction and retention cleanup. A lifecycle rule that only aborts incomplete
  multipart uploads after a few days is safe.
- Grant the runtime identity least-privilege bucket listing and object
  get/put/delete access. With SSE-KMS, also grant the necessary KMS permissions.
  Bucket listing (`s3:ListBucket`) is required even by roles that only read:
  without it S3-compatible stores answer a GET or HEAD for a missing key with
  403 instead of 404, so scry cannot tell a deleted block from a denied one.
  Queries then fail on blocks a peer reaped instead of evicting them, and the
  conditional-write probe fails closed. Scry logs these denials as errors naming
  the missing permission.

For AWS S3, use an HTTPS regional endpoint and virtual-hosted addressing, for
example:

```bash
SCRY_OBJSTORE_ENDPOINT=https://s3.eu-west-1.amazonaws.com
SCRY_OBJSTORE_REGION=eu-west-1
SCRY_OBJSTORE_BUCKET=my-scry-bucket
SCRY_OBJSTORE_PATH_STYLE=false
# No static keys: attach an IAM role to the workload or instance.
```

```bash
kubectl apply -f deploy/k8s/namespace.yaml

# Create the referenced environment object out of band (never commit it).
# For AWS workload roles it still supplies endpoint/region/bucket/path-style,
# but remove the access-key, secret-key, and session-token entries:
cp deploy/k8s/objstore-secret.example.yaml deploy/k8s/objstore-secret.yaml
$EDITOR deploy/k8s/objstore-secret.yaml
kubectl apply -f deploy/k8s/objstore-secret.yaml

# Ingest server (StatefulSet + PVC for the WAL/catalog) and its Service:
kubectl apply -f deploy/k8s/server-statefulset.yaml
kubectl apply -f deploy/k8s/server-service.yaml

# Query daemon (Deployment + Service) — serves the binschema query wire
# to `scry get` / `scry web`, with its own bucket-reconciled catalog:
kubectl apply -f deploy/k8s/queryd-deployment.yaml
kubectl apply -f deploy/k8s/queryd-service.yaml

# Per-node agent: customize and apply its required TOML ConfigMap, then RBAC
# and the DaemonSet (container logs + Prometheus/kubelet scraping):
kubectl apply -f deploy/k8s/agent-config.example.yaml
kubectl apply -f deploy/k8s/agent-rbac.yaml
kubectl apply -f deploy/k8s/agent-daemonset.yaml
```

The server runs with `--storage --wal-dir=/wal --catalog=/wal/catalog.sqlite`
on a `ReadWriteOnce` PVC, exposes the ingest wire on `:4000` and a live stats
dashboard on `:4098`, and is reachable in-cluster as `scry-ingest.scry.svc:4000`.
The catalog is rebuildable from the bucket at any time with `scry list`, so the
PVC is a cache, not a system of record. The query daemon (`scry query`) restores
its local catalog from `_catalog/snapshot.sqlite` when available, converges it
against the same bucket, and answers on `:4100`; optional listeners expose live
tail and status/Fleet surfaces. For **multi-instance** operation, configure the
same `SCRY_VALKEY_URL`/namespace on every role and give each ingester a unique
writer identity and WAL/PVC. `scry ingest --mode full` (the default) then uses
Valkey leases for single-winner compaction/retention and pub/sub plus bucket
polling for catalog convergence (D-038/D-039). The incremental poll
(`--poll-interval`, default 5 s, on `scry ingest`, `scry query` and
`scry compact`) re-lists `--poll-lookback-secs` (default 900) behind each
cursor so blocks that commit out of UUID order are still found without waiting
for the full walk (`--full-walk-interval`).

### The gateway

The gateway runs from the same image (`command: [scry, gateway]`,
`--upstream=scry-ingest.scry.svc:4000`, listening on `:4318`). A packaged
manifest isn't in `deploy/k8s/` yet — a minimal one looks like:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: scry-gateway, namespace: scry, labels: { app: scry-gateway } }
spec:
  replicas: 1
  selector: { matchLabels: { app: scry-gateway } }
  template:
    metadata: { labels: { app: scry-gateway } }
    spec:
      containers:
        - name: scry-gateway
          image: serialexp/scry:latest
          command: [scry, gateway, --listen=0.0.0.0:4318, --upstream=scry-ingest.scry.svc:4000]
          ports: [{ name: http, containerPort: 4318 }]
---
apiVersion: v1
kind: Service
metadata: { name: scry-gateway, namespace: scry }
spec:
  selector: { app: scry-gateway }
  ports: [{ name: http, port: 4318, targetPort: 4318 }]
```

## Point existing telemetry at scry

Aim your existing exporters at the **gateway** (`:4318`). It decodes each
request into one batch and fans it out to compatible sinks. When Scry
ingest is configured, the gateway waits for its batch acknowledgement and
returns HTTP 503 or gRPC UNAVAILABLE when it cannot confirm delivery. Senders
retry through their own queues. Loki, OpenSearch, and Mimir use bounded
best-effort queues, with Loki and OpenSearch accepting logs and Mimir accepting
metrics.

- **OTLP traces, logs, and metrics.** OTLP/HTTP accepts protobuf or JSON,
  optionally gzip-compressed, at `/v1/{traces,logs,metrics}`. For example:

  ```bash
  export OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
  export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://scry-gateway.scry.svc:4318/v1/traces
  ```

  Set `--listen-otlp-grpc 0.0.0.0:4317` to expose all three OTLP collector
  services over gRPC as well. Metrics preserve gauges, sums, explicit and
  exponential histograms, summaries, exemplars, temporality, and metadata in
  the structured metric representation.

- **Prometheus / VictoriaMetrics Remote Write.** Add a `remote_write`
  target (`/api/v1/push` is also accepted as a Mimir/Cortex alias):

  ```yaml
  remote_write:
    - url: http://scry-gateway.scry.svc:4318/api/v1/write
  ```

  Both Remote Write 1.0 and 2.0 are accepted as raw-Snappy protobuf. Scalar
  samples, native histograms, exemplars, and metadata map into structured
  metrics; classic `_bucket`/`_sum`/`_count` series remain ordinary samples.
  Send the standard `proto=` Content-Type parameter, or for legacy
  parameter-less v1 requests send `X-Prometheus-Remote-Write-Version: 0.1.0`.

- **Pyroscope profiles.** Point a legacy Pyroscope client (e.g.
  [`serialexp/pyroscope-bun`](https://github.com/serialexp/pyroscope-bun))
  at the gateway; it posts gzipped pprof to `/ingest`:

  ```
  server address: http://scry-gateway.scry.svc:4318
  ```

  Profiles are stored opaquely (pprof preserved verbatim); flamegraph
  aggregation is a later milestone.

- **The native wire (the agent, or anything that speaks binschema).** Run
  the gateway with `--listen-wire 0.0.0.0:4000` and point `scry agent
  --server-addr <gateway>:4000` (or any native producer) at it. This makes
  the gateway a fan-out front-end for the native wire too — the same
  records then tee to scry + Loki + OpenSearch + Mimir.

- **Tee logs to Loki and/or OpenSearch.** Add `--loki-url
  http://loki:3100` and/or `--opensearch-url http://opensearch:9200`
  (`--opensearch-index`, default `scry-logs`). Every log batch that reaches
  the gateway — from any inbound — is mapped to the Loki push format
  (`/loki/api/v1/push`, one stream per scry `LogStream`, severity +
  attributes as structured metadata) and/or the OpenSearch `_bulk` NDJSON
  (one doc per entry, `@timestamp` + `body` + `severity` + labels) and
  shipped alongside the scry sink. These two sinks are logs-only; metrics can
  additionally go to a configured Mimir sink, while traces/profiles currently
  only have the scry sink. For Amazon OpenSearch Service / Serverless, add
  `--opensearch-aws-sigv4 --opensearch-aws-region <region>` (and
  `--opensearch-aws-service aoss` for Serverless) to sign every request via
  AWS SigV4; credentials + region resolve from the default AWS chain (env,
  shared profile, EKS IRSA, EC2/ECS IMDS).

- **Tee metrics to Mimir (`--mimir-url`).** Every metric batch that reaches
  the gateway — from Remote Write, OTLP, or the native wire — is re-emitted as
  Prometheus Remote Write 1.0 to `{url}/api/v1/push`. Add `--mimir-tenant <id>`
  to set `X-Scope-OrgID` for multi-tenant Mimir. This sink accepts metrics only;
  logs can use Loki/OpenSearch, while traces/profiles currently require scry.

- **Trust a private CA (`--ca-cert`).** The Loki/OpenSearch/Mimir HTTPS
  clients trust only the system roots by default. Point `--ca-cert` at a PEM
  file (may be a bundle) to add a custom CA on top of the built-in roots for
  endpoints fronted by an internal CA.

- **Restrict what a busy node forwards (`scry agent --keep` or `--config`).** By default
  the agent ships every container log stream it finds. A repeatable
  keep-only allow-list forwards only matching streams and drops the rest at
  the node, before they go on the wire:

  ```bash
  scry agent --server-addr scry:4000 \
    --keep 'namespace=~"prod-.*"' \
    --keep k8s_app=api
  # ships only streams in a prod-* namespace AND with pod label app=api;
  # everything else is dropped on the node.
  ```

  When `--config` is used, per-signal keep moves into the TOML file
  (`[logs]` and `[metrics]` sections) and the global `--keep` flag must be
  empty (the agent bails loudly at startup if both are set).

  Matchers are `key=value` | `key!=value` | `key=~regex` | `key!~regex`
  (regex whole-string-anchored; values may be double-quoted), ANDed
  together, and match against the stream labels `namespace` / `pod` /
  `container` / `node` plus pod labels as `k8s_<key>`. Omit `--keep`
  entirely to ship everything (the default). The same allow-list also
  filters scraped metric series.

- **Scrape Prometheus metrics (`scry agent`).** The agent doubles as an
  Alloy-replacement for the metrics path: it pulls Prometheus `/metrics`
  endpoints and ships them over the same wire as logs. Targets come from
  static `--scrape-target` URLs and/or Kubernetes pods annotated
  `prometheus.io/scrape: "true"` (honoring `prometheus.io/{port,path,scheme}`):

  ```bash
  scry agent --server-addr scry:4000 \
    --scrape-target http://127.0.0.1:9100/metrics \
    --scrape-interval 15s
  # plus: any pod on this node with prometheus.io/scrape=true is
  # discovered and scraped automatically (pod watch must be enabled).
  ```

  Each series carries `__name__` + the target's `job`/`instance`/k8s
  labels (a colliding exposed label is renamed `exported_<key>`), and
  every scrape synthesizes `up` + `scrape_duration_seconds`. Auth is
  plain HTTP + optional `--scrape-bearer @/path/to/token`. The text
  parser is hand-rolled (no extra dependency); known gaps vs Alloy —
  general relabeling, Service/Endpoints SD, mTLS, native histogram parsing,
  and scrape-WAL durability — are deferred (run a real Alloy
  through `scry gateway` if you need them).

## Foundational milestones (v0.1–v0.12)

This table records the initial storage, signal, gateway, lifecycle, and agent
milestones. Substantial post-v0.12 work—multicall packaging, live tail and
merged live queries, catalog snapshots, Fleet/status, query resource controls
and timing, coordinated compaction, and structured metrics—is summarized in
[Status](#status) and tracked in the [changelog](CHANGELOG.md) and
[GitHub Releases](https://github.com/serialexp/scry/releases).

| Milestone | Status | Deliverable |
|-----------|--------|-------------|
| **v0.1**  | ✅     | Storage layer: parquet block writer + WAL + S3 backend + catalog, with a dummy record type. No signals, no query. |
| **v0.2**  | ✅     | Metrics ingest + query: per-block postings sidecar, ingest-side WAL+pipeline, DataFusion-backed CLI querier with row-group pruning, postings cache. |
| **v0.3**  | ✅     | Query daemon (`scry query`): binschema-framed remote query path (see D-031), shared between CLI and future tools. Streaming Arrow IPC batches with mid-stream resource errors. |
| **v0.4**  | ✅     | Logs as the second real signal: stream-label postings (same shape as metrics), per-entry attributes as a `Map<Utf8,Utf8>` column, CLI `--signal logs`, signal byte on the query wire. Body-substring search followed in v0.7 via a trigram bloom skip sidecar. |
| **gateway** | ✅   | Fan-out push front-end (`scry gateway`): OTLP traces/logs/structured metrics over HTTP+gRPC, Loki JSON/protobuf, legacy+Push v1 Pyroscope, Prometheus Remote Write 1.0/2.0, and native wire. All four signals land and query end to end. |
| **v0.5**  | ✅     | Traces query: `--trace-id` by-id lookup (sorted-column pruning) + promoted resource-column matchers (`service.name`, …) + `SELECT *` round-trip. Predicate pushdown, no postings. |
| **v0.6**  | ✅     | Profiles query: retrieval by time + label, raw pprof blob streamed back loss-free. Flamegraph aggregation deferred (Grafana renders pre-aggregated data — backend work for when a UI consumes it). |
| **v0.7**  | ✅     | Full-text log search: first-class `--grep` / `body_contains` substring search accelerated by a per-block byte-trigram **bloom skip sidecar** (built inline at seal; one-sided error, exact `contains` backstop). ~1–3% storage overhead, skips whole blocks that can't match. See D-035. (PromQL demoted — own UI removes the Grafana-compat driver.) |
| **v0.8**  | ✅     | Size-tiered **compaction** + per-signal **retention**, single-instance. Compaction: `scry compact` (`--once` / `--watch`) merges the K smallest blocks in a `(signal, date, level)` partition into one at the next level, DataFusion sort-merge, sidecars rebuilt (postings union, logs body bloom, metrics `series_types`); supersede→grace→delete with `superseded_by IS NULL` query-skip making grace=0 safe; `level` promoted into the sidecar (D-036). Retention: `scry retention` reaps blocks whose newest record is past a per-signal TTL — opt-in (no implicit deletion), **dry-run by default** (`--apply` to delete), whole-block `ts_max` criterion (D-037). |
| **v0.9**  | ✅     | **Multi-instance**: 1–N identical instances share one bucket via **Valkey**. A **Valkey lease** (`SET NX PX` + Lua compare-and-set renew/release — replacing D-013's `If-None-Match` lease, unbuildable on Garage) gives single-winner compaction/retention; single-winner is a *correctness* requirement because blocks are UUID- not content-addressed (D-038). Catalog **convergence** is three-tier: Valkey pub/sub `BlockEvent`s → cursor-driven incremental poll → periodic full-walk, all converging on the bucket as truth; 404-tolerant reads (`EvictOnNotFound` + one re-plan) heal a peer-deleted block at query time (D-039). Both engines run as background loops in `scry ingest --mode full`; `scry query` converges query-only. Sealed by `MULTI=1 scripts/smoke.sh` (two instances: convergence + single-winner compaction + coordinated retention). With Valkey absent the system stays correct: convergence falls back to polling and maintenance pauses. |
| **v0.10** | ✅     | Gateway becomes a **fan-out hub** + the first own-UI step. Gateway: an opt-in native binschema listener (`--listen-wire`) joins the foreign HTTP inbounds, and every accepted record tees best-effort to *all* configured sinks — any of the scry server, **Grafana Loki**, and/or **OpenSearch** (the latter two logs-only); every sink opt-in, at least one required; all in → all out, no routing config; ACK-on-enqueue, independent per-sink bounded queues (drop + count on overflow). Metrics/traces/profiles go to scry alone (D-041). The OpenSearch sink **self-manages**: `--opensearch-index` is a prefix, logs route to per-service rolling data streams `<prefix>-<service>`, and the sink keeps re-asserting its ISM rollover policy (size+age, no auto-delete) + a `flat_object` index template so cluster-side drift can't silently break ingest (D-042). UI: a purpose-built **single-trace waterfall** in the query app (desktop + web), shown when a result has one distinct `trace_id`. The browser server (`scry web`) can be pointed at **several `scry query` upstreams** (`--queryd id=host:port`, repeatable) and the UI switches between them by id — the browser never sends a raw address, so the relay stays SSRF-safe (D-046). |
| **v0.11** | ✅     | **Metrics shipping** — scry as an Alloy/Mimir replacement on the metrics path. `scry agent` becomes a Prometheus scraper: a **hand-rolled** text-exposition parser (counter/gauge/histogram/summary/untyped, Go floats incl. NaN/±Inf, escaped labels, optional ms timestamps; malformed lines skipped + counted), targets from **static** `--scrape-target` URLs and/or **discovered** Kubernetes pods annotated `prometheus.io/scrape`, shipped over the *same* wire/connection as logs (Hello declares logs+metrics). Each series carries `__name__` + target labels (`job`/`instance`/`namespace`/`pod`/`node` + `k8s_<label>`; a colliding exposed label is renamed `exported_<key>`), and every scrape synthesizes `up` + `scrape_duration_seconds` so a down target is data, not absence. The node-side `--keep` allow-list applies to metric series too. Sealed by `scripts/smoke-agent-metrics.sh` (D-045). Gateway gains a **Mimir remote-write sink** (`--mimir-url`, metrics-only — the inverse of the remote-write inbound, symmetric snappy+protobuf encode, optional `X-Scope-OrgID`) and an optional **custom CA** (`--ca-cert`) added on top of the system roots for all HTTP sinks (D-044). (Earlier point release v0.10.1: node-side keep-only log filter (D-043) + OpenSearch AWS SigV4 signing.) |
| **v0.12** | ✅     | **Agent config pipeline + node-local k8s metrics SD.** A **TOML config file** (`--config`, `SCRY_AGENT_CONFIG`; usually a ConfigMap mount) owns the agent's processing pipeline while flags own runtime: per-signal `keep`, `label_map` surfacing (`k8s_<key>` → chosen name), `static_labels`, JSON body fields → stream labels (postings) and → per-entry attributes, and metric label rename — all backend-free (the store already holds arbitrary labels + an attributes map); `deny_unknown_fields` fails typos loudly (D-047). Metrics service discovery reaches Prometheus/Alloy parity: **kubelet/cadvisor scraping** (`[metrics.kubelet]` — HTTPS `:10250`, `/metrics/cadvisor` + `/metrics`, configurable TLS defaulting to skip-verify, a `bearer_file` re-read per scrape for SA-token rotation, address `${NODE_IP}`-interpolated from the downward API via `--node-ip`) and **label-selector pod SD** (`[[metrics.scrape_pods]]` — `matchLabels` AND, node-local, no new pod RBAC; annotation SD still wins). Per-target `TlsProfile` + `BearerSource` behind a `ClientPool` (one reqwest client per TLS profile). New RBAC `nodes/metrics`+`nodes/proxy`; DaemonSet wires `NODE_IP` + the ConfigMap. Sealed by `scripts/smoke-agent-config.sh` + `scripts/smoke-agent-kubelet.sh` (D-048). |
| **future** | —     | Grafana datasource adapters and profile flamegraph aggregation; the source-built desktop/browser query UI already ships. |

## License

TBD.
