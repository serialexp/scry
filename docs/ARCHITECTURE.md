# scry — Architecture

This document describes the storage, ingest, query, compaction, and
retention design of `scry`. It is the load-bearing reference; the README
is marketing.

## Guiding principles

1. **One thing per problem.** One binary, one block format, one
   compactor, one retention loop, one wire protocol. If two parts of the
   system can share a mechanism, they must.
2. **Object storage is the source of truth.** Everything else (WAL,
   in-memory state, catalog cache) is recoverable from the bucket. If a
   process dies, you re-derive its state by listing the bucket.
3. **Writers don't coordinate on ingest.** Every writer owns its WAL and key
   prefix. Multi-instance catalog convergence and destructive maintenance use
   Valkey, while object storage remains the source of truth; maintenance pauses
   rather than racing when no lease is available (D-038/D-039).
4. **No knob without a defended reason.** Every config option must
   justify its existence in a code review. The bias is to delete.
5. **All four signals share the storage layer.** Per-signal code lives
   only in (a) the agent's collector, (b) the parquet schema for that
   signal's payload, and (c) the query frontend that knows what
   questions to ask. Everything else is shared.
6. **Memory and CPU are not free.** Every component that processes
   data has a *structural* bound on its working set — not a config
   knob the operator turns down after the first OOM, a property of
   the code. The implications are concrete:
   - **Bounded by construction, not by tuning.** WAL caps RAM at
     the current building block. LRU caches are byte-bounded. The
     coordinator's working set in scatter-gather is bounded by
     distinct group keys, not by raw series count.
   - **Backpressure over buffering.** When a downstream is slow,
     the upstream stops, not buffers. Pressure surfaces where
     it can be reasoned about (a slow agent, a lagging consumer),
     not in growing RAM.
   - **Sketches over sets** where exactness isn't a requirement.
     HyperLogLog for distinct counts, bloom filters for membership,
     count-min for frequency. A few KB of bounded state replaces
     unbounded materialization.
   - **Per-query memory budgets** at workers. A single bad query
     cannot OOM a worker. The query either spills to disk
     (DataFusion's MemoryPool handles this for sorts and
     aggregates) or fails cleanly with "query exceeds budget."
     **Failing gracefully is a feature; OOM-then-restart is a
     defect.**
   - **Streaming over materialization.** Where a result can be
     computed incrementally — partial aggregation, Arrow Flight
     streaming, parquet row-group iteration — it is.

   This is the principle that most clearly distinguishes scry from
   the Grafana stack, whose components assume an autoscaling cloud
   environment where "throw more memory at it" is the response to
   most failure modes. scry is designed to run within a known,
   bounded resource envelope on hardware you actually own.
7. **Profile, don't guess.** Performance is a property we build in,
   not one we hope for. Every hot path in scry — WAL append, block
   build, postings lookup, scatter-gather merge, cache eviction —
   ships with a benchmark, and the benchmark runs in CI. When a
   benchmark regresses, that's a bug, treated like any other failing
   test. Concretely:
   - **Benchmarks alongside tests.** `cargo bench` (Criterion) for
     the hot paths; flamegraphs (`pprof-rs` / `samply`) checked into
     `bench/baselines/` so a regression is visible as a diff, not a
     vibe.
   - **Allocation discipline.** Per-item allocations in hot loops
     are a defect class, not a style preference. Scratch buffers
     live on long-lived structs and reset between iterations.
     `Vec::with_capacity`, `format!`, `.clone()`, `.to_vec()`,
     `.collect()` inside an inner loop are questions to answer in
     review, not background noise.
   - **Measure before optimising, but measure.** No "this should
     be faster" without numbers; equally, no shipping a hot path
     without ever having looked at its flamegraph.
   - **Trust the query engine, verify everything else.** DataFusion
     is a serious project and we assume its execution layer is
     smart (predicate pushdown, vectorised aggregates, spill
     correctness). What we *don't* assume is that our glue around
     it — schema construction, projection lists, postings
     application, scatter-gather coordination — is free. That's
     where our profiling effort goes.
   - **No `#[bench]` graveyard.** Benchmarks that no longer
     compile or no longer reflect a real workload get deleted in
     the same commit, not left to rot. Stale benchmarks are worse
     than no benchmarks because they create false confidence.

   Profiling is paired with the resource discipline of principle 6:
   one tells you whether you're *fast enough*, the other tells you
   whether you'll *stay within budget*. Together they're the
   difference between "works on my laptop with one tenant" and
   "works on the 50 TB/month deployment under sustained load."

## System overview

```
┌─────────────────────────────────────────────────────────────────┐
│  agents (one per host)                                          │
│    ├─ prom scraper      ─┐                                      │
│    ├─ file/journald tail ├─► binschema wire protocol ──────┐    │
│    ├─ pprof puller      ─┘                                  │    │
│    └─ (optional) OTLP receiver                              │    │
└──────────────────────────────────────────────────────────────┼───┘
                                                               │
                                                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  scry server (one binary, N replicas)                           │
│                                                                 │
│  ingest ──► WAL (local SSD) ──► block builder ──► object store  │
│                                                       │         │
│  catalog (S3 list + sqlite cache) ◄───────────────────┘         │
│                                                                 │
│  query (DataFusion) ◄── catalog ◄── object store                │
│                                                                 │
│  compactor (background) ─► reads small blocks ─► writes merged  │
│  retention (background) ─► deletes blocks older than retention  │
└─────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
                ┌──────────────────────────────────────┐
                │  S3-compatible object storage        │
                │  s3://bucket/<signal>/<date>/<wid>/  │
                │       <block_uuid>.parquet           │
                │       <block_uuid>.meta.json         │
                └──────────────────────────────────────┘
```

The diagram shows the data plane. A Valkey instance provides the optional
multi-instance control plane:

- block-event pub/sub plus registries for catalog convergence, live tail, staged
  deletions, and Fleet status;
- leases that enforce a single winner for compaction and retention;
- service and bucket discovery for planned or implemented distributed roles.

Object storage remains the data source of truth; pub/sub and discovery state are
recoverable hints backed by polling and full walks. Leases are different: they
are a correctness requirement because merged blocks use UUIDs rather than
content hashes. If Valkey is unavailable, reads and writes continue through the
object-store paths, but destructive multi-instance maintenance pauses unless an
operator explicitly enables unfenced single-owner operation (D-038/D-039). Fleet
snapshots are telemetry only and never a correctness input.

### Deployment topologies

A scry binary can run in one of three modes, selected by config:

| Mode             | Ingest | Query | Compaction | Retention | Notes |
|------------------|--------|-------|------------|-----------|-------|
| **full** (default) | ✓ | ✓ | ✓ | ✓ | The "one binary does it all" mode. Correct choice up to ~30 instances. |
| **ingest-only**  | ✓ | ✗ | ✓ | ✓ | Specialised writer nodes — receive from agents, manage WAL, run background tasks. No query endpoint exposed. |
| **query-only**   | ✗ | ✓ | ✗ | ✗ | Specialised reader nodes — read from object storage, serve queries, no WAL, no agent traffic. Stateless beyond its catalog cache. |

Single-mode deployments are configured via `[role]`:

```toml
[role]
ingest     = true
query      = true
background = true   # compaction + retention
```

All three default to `true`; setting one to `false` excludes that
subsystem. The discovery layer only registers servers that have
`ingest = true`; query-only nodes register on a separate channel
(`scry/queriers/<region>`) for query load-balancing if a query
router is in front.

This split is **optional** — at small scale, `full` everywhere is
fine. At large scale, dedicating ingest nodes (high CPU + WAL disk
I/O) separately from query nodes (high RAM for caches + network
bandwidth for object-store reads) lets you size them to their
actual workload.

## The record model

Every signal reduces to:

```rust
struct Record<Payload> {
    ts: i64,                  // unix nanos
    labels: LabelSet,         // interned {k: v} pairs
    payload: Payload,         // signal-specific
}
```

Per-signal payloads:

| Signal    | Payload                                                          |
|-----------|------------------------------------------------------------------|
| metrics   | `{ value: f64 }` for gauges/counters; `{ buckets: Vec<(f64, u64)>, sum: f64, count: u64 }` for histograms |
| logs      | `{ line: String, level: Option<Level> }`                         |
| traces    | `{ trace_id: [u8;16], span_id: [u8;8], parent_id: Option<[u8;8]>, name: String, kind: SpanKind, start_ns: i64, end_ns: i64, attrs: AttrMap, events: Vec<Event>, status: Status }` |
| profiles  | `{ profile_type: ProfileType, samples: Vec<Sample>, locations: Vec<Location>, functions: Vec<Function> }` (pprof-shaped) |

All four become a parquet file with a small fixed schema header (`ts`,
exploded label columns) and a payload column group. Per-signal payload
schemas are versioned independently; the catalog records the schema
version of each block.

## Storage layer

### Block layout

A block is addressed by `(bucket, path)`, where `bucket` is a logical
name in scry's config (see [Bucket pool and sealing](#bucket-pool-and-sealing))
that maps to a concrete `(backend, endpoint, region, bucket_name)`.
Within any bucket, the path layout is:

```
<signal>/<yyyy>/<mm>/<dd>/<writer_id>/<block_uuid>.parquet
<signal>/<yyyy>/<mm>/<dd>/<writer_id>/<block_uuid>.meta.json
<signal>/<yyyy>/<mm>/<dd>/<writer_id>/<block_uuid>.postings.parquet  # metrics and logs
<signal>/<yyyy>/<mm>/<dd>/<writer_id>/<block_uuid>.body.bloom        # logs only
```

Sidecars are signal-specific. Metrics and logs carry postings for label
preselection; logs additionally carry a one-sided byte-trigram bloom that skips
blocks unable to contain a full-text term. Traces and profiles carry neither and
rely on Parquet predicate/statistics pruning. See [Metrics](#metrics) for the
postings design and D-035 for the log bloom.

- `signal` ∈ `{metrics, logs, traces, profiles}`. Each signal is a
  totally independent prefix; nothing crosses.
- Date is the *block's min timestamp*, day-aligned UTC.
- `writer_id` is a stable UUID per writing process, persisted under the
  WAL directory. Writers never share a prefix, so they never collide.
- `block_uuid` is a v7 UUID (time-ordered), making bucket listings
  return blocks in roughly write order.
- The `.meta.json` sidecar is small (KB) and holds:
  - min/max timestamp
  - row count
  - label fingerprint set (xxh3 hashes of every distinct label name and
    every distinct `(name, value)` pair seen in the block) — used to
    prune blocks before reading
  - per-column min/max for the payload columns we predicate-push on
  - parquet schema version
  - producer writer_id and software version

The sidecar is what the catalog reads to prune; we never open the
parquet just to find out whether it might contain matches.

### Bucket pool and sealing

A scry deployment is configured with an **ordered list of buckets**.
The first single-bucket deployment uses a list of length one;
multi-bucket deployments append entries as old buckets fill up.

Two real-world constraints motivate this:

1. **Hard provider limits.** Hetzner Object Storage caps a bucket at
   100 TiB. S3 and R2 have no documented limit, but other providers
   vary. The design must survive a hard ceiling somewhere.
2. **Full-walk performance.** The 30-min reconciliation scan walks the
   bucket. At 100 TiB / 128 MiB blocks ≈ 800k objects, that's ~800
   list pages. Acceptable but degrading. Multiple smaller buckets
   parallelise the walk for free.

#### Bucket states

Each bucket in the catalog is either:

- **Open** — accepts new writes; first open bucket in config order is
  the *active* bucket.
- **Sealed** — no new writes, but blocks are still read and
  compacted. Sealing is *advisory*, not enforced; in-flight uploads
  to a freshly-sealed bucket complete normally.
- **Drained** — sealed and contains zero blocks (all retention'd
  out). Operator may remove from config and delete the underlying
  bucket out-of-band to reclaim provider quota.

The catalog's `buckets` and `blocks` tables track all of this; see
[Schema](#schema) for full definitions.

#### Write path

Writers always upload to the **earliest open bucket** in the config
list. This is deterministic without coordination — every writer
picks the same one. On successful upload, the writer increments
`total_bytes` for that bucket in its local catalog and publishes the
block-created event (which carries the bucket name and the block's
byte size, so peers update *their* `total_bytes` too).

`total_bytes` will diverge briefly across instances because pub/sub
takes time to propagate, but converges on the same value once
events drain.

#### Automatic sealing

When `total_bytes >= max_bytes` on the active bucket, the writer that
notices first triggers a seal:

1. Acquire a single global seal lease at
   `<next_bucket>/_seal_lease` (conditional PUT, short TTL).
2. Write a `_sealed` marker object into the *outgoing* bucket. This
   is advisory — the bucket still accepts writes from peers who
   haven't seen the seal yet, but new peers will route around it.
3. Set `sealed_at = now()` in the local catalog and publish a
   `bucket-sealed` event on Valkey.
4. Release the seal lease.

Peers receive the event and switch their "earliest open" calculation
to the next bucket. Sealing is idempotent — multiple writers racing
to seal converge on the same outcome.

**Slack between `max_bytes` and the provider's hard limit matters.**
Because pub/sub propagation takes a moment and multiple writers may
have blocks in flight, the bucket can overshoot `max_bytes` by tens
to hundreds of MiB. Configure `max_bytes` well below the hard limit
(e.g. 90 TiB on a 100 TiB Hetzner bucket) to absorb this.

#### Query path

The query planner consults the catalog for matching blocks. Each
block's `bucket` column tells it where to fetch from. The planner
groups blocks by bucket and issues parallel reads against each
bucket's `object_store` instance. Multi-bucket adds zero hot-path
cost — we were already issuing parallel ranged GETs per block.

#### Multi-bucket and compaction

Compaction is scoped per `(bucket, signal, day)`, so the lease key
becomes `<bucket>/_compact_lease/<signal>/<yyyy-mm-dd>`. Within a
partition, the merged output goes to the *current* active bucket
even if the inputs came from a sealed one (because the active bucket
is where new writes go by definition). Inputs are deleted from their
original buckets after the grace period. No cross-bucket consistency
problem because object-store APIs are independent per bucket.

#### Multi-bucket and retention

Retention deletes blocks from whatever bucket they live in. When a
sealed bucket reaches zero remaining blocks, scry logs a notice and
marks it `drained` in the catalog. The operator removes it from
config and deletes the underlying bucket out-of-band.

#### Auto-provisioning (optional)

A scry deployment can opt into having scry create new buckets itself
when it needs them, instead of requiring operator config edits.
Configured via a `[storage.template]` block:

```toml
[storage.template]
enabled      = true
name_pattern = "scry-{installation}-{date:%Y%m}"  # e.g. scry-prod-202605
installation = "prod"
backend      = "s3"
endpoint     = "https://fsn1.your-objectstorage.com"
region       = "eu-central"
max_bytes    = "90 TiB"
# credentials need s3:CreateBucket and s3:ListAllMyBuckets in addition
# to data-plane permissions
```

When the template is enabled:

- **Bootstrap.** First startup with no buckets in the catalog: scry
  resolves the pattern, calls `CreateBucket`, and starts writing. No
  `[[storage.buckets]]` seed needed.
- **Existing deployments.** `[[storage.buckets]]` still works as a
  seed (buckets that existed before scry was managing them). Anything
  scry creates at runtime is recorded in the catalog, not in the
  config file — scry never modifies user files.

##### Naming pattern

`name_pattern` accepts placeholders:

- `{installation}` — verbatim from `installation = "..."`.
- `{date:<strftime>}` — strftime-formatted current date at creation
  time. `{date:%Y%m}` for monthly, `{date:%Y}` for yearly, etc.

If the resolved name collides with an existing bucket (either an
older scry-created one whose date overlaps, or someone else's), scry
appends `-2`, `-3`, ... until it finds a free name. Concretely: if
the active bucket fills twice in May, the second creation resolves to
`scry-prod-202605` (taken), then `scry-prod-202605-2`.

Note that the date in the name reflects *when scry decided to
provision the bucket*, not necessarily the date range of data inside
it (pre-provisioning means a bucket created in May may not start
receiving data until June). The catalog records the precise creation
timestamp; the name is a human-friendly hint.

##### Pre-provisioning at a watermark

The next bucket is created **proactively** when the active bucket
reaches **70% of `max_bytes`**, not at the moment of sealing. The
pre-provisioned bucket sits open-but-unused (writers still prefer the
earlier-in-pool active bucket) until the active one seals, at which
point the switch is a local flag flip with no API calls in the hot
path.

Rationale: bucket creation can fail (provider quota, IAM eventual
consistency, transient network issues). Decoupling creation from
sealing means failures are retried calmly under no time pressure;
the sealing path itself is purely local state changes plus a Valkey
publish.

Watermark and pre-provision are baked-in behavior, not config knobs.

##### Coordination

`CreateBucket` is idempotent at the protocol level: a second writer
attempting the same name gets "already owned by you" and treats it
as success. No lease is needed for creation — racing writers
converge on the same bucket, and at worst one extra empty bucket
ends up provisioned (cheap, harmless).

The seal step still uses the seal lease (see [Automatic
sealing](#automatic-sealing)). The new bucket simply already exists
when seal fires.

##### Bucket-pool discovery

A new writer (cold start, or recovering from a long partition) needs
to discover all buckets in the pool, including ones created by peers
while it was absent. The mechanism:

1. **Config seed** — any `[[storage.buckets]]` entries.
2. **Valkey** — query `scry/buckets/list` for the live pool snapshot
   from peers.
3. **Provider `ListBuckets` filtered by `name_pattern`** — if the
   template is enabled, scry can list the provider account's buckets
   and pick up anything matching the configured pattern. This is the
   recovery mechanism for "Valkey was unreachable when peers created
   new buckets." Requires `s3:ListAllMyBuckets`.

All three sources are merged into the catalog; runtime updates flow
in via `bucket-created` events on Valkey.

##### Failure modes

- **`CreateBucket` fails (quota, permissions, network):** scry does
  *not* seal the active bucket. Writes continue past `max_bytes` —
  this is why `max_bytes` must be well below the provider's hard
  limit. Logged loudly, retried on next pre-provision cycle.
  Operator alerted via metrics/logs.
- **Template misconfigured at startup** (bad credentials, pattern
  doesn't resolve, region unreachable): startup fails fast with a
  clear error rather than running degraded.
- **Drained buckets** are *never* auto-deleted. Even empty buckets
  have audit/compliance value. scry surfaces them in status output;
  destruction is operator-driven.

### The catalog

The catalog is **derived state**: a SQLite database mirroring "what
blocks exist, what's roughly in them, and which buckets they live in."
Each instance maintains its own catalog; instances converge via Valkey
events (see [Synchronisation](#synchronisation)).

- Writers append rows when they upload a block.
- Readers query the catalog to plan a query (which blocks intersect
  the time range, which can be pruned by label fingerprint).
- Peers learn about new blocks via Valkey pub/sub, with
  `ListObjects`-based polling and periodic full walks as backstops.

The catalog **is not the source of truth.** Object storage is. If a
catalog drifts from the bucket, we re-derive by walking the bucket
and reading sidecars. This is the property that lets multi-writer
work without coordination: writers don't have to agree on the
catalog, because the catalog is just a cache of what's in the bucket.

#### Schema

The following is the conceptual core of the catalog, not a verbatim migration.
The complete current DDL also includes body-bloom sizing, independent liveness,
durable deletion/reap deadlines, compaction lineage, WAL watermarks, and label
materialization tables. `crates/catalog/src/lib.rs` is authoritative. All tables
are per instance; cross-instance convergence happens via Valkey events on top.

```sql
-- All buckets known to this instance.
CREATE TABLE buckets (
  name        TEXT PRIMARY KEY,         -- logical name from config or template
  endpoint    TEXT NOT NULL,
  region      TEXT,
  max_bytes   INTEGER,                  -- soft cap; triggers seal when crossed
  state       TEXT NOT NULL,            -- open | sealed | drained
  sealed_at   INTEGER,                  -- unix ts, NULL while open
  total_bytes INTEGER NOT NULL DEFAULT 0,
  created_at  INTEGER NOT NULL
);

-- All blocks (mirrors object-store sidecars).
CREATE TABLE blocks (
  uuid                TEXT PRIMARY KEY,    -- UUID v7
  bucket              TEXT NOT NULL REFERENCES buckets(name),
  signal              TEXT NOT NULL,       -- metrics | logs | traces | profiles
  date                TEXT NOT NULL,       -- yyyy-mm-dd of ts_min
  writer_id           TEXT NOT NULL,       -- producer
  level               INTEGER NOT NULL DEFAULT 0,  -- compaction level; 0 = freshly written
  ts_min              INTEGER NOT NULL,    -- unix nanos
  ts_max              INTEGER NOT NULL,
  row_count           INTEGER NOT NULL,
  byte_size           INTEGER NOT NULL,    -- main parquet on-disk size
  postings_size_bytes INTEGER,             -- size of .postings.parquet, NULL if absent
  has_postings        INTEGER NOT NULL DEFAULT 0,  -- bool; metrics and logs
  schema_version      INTEGER NOT NULL,
  fingerprint         BLOB,                -- xxh3 label-fingerprint bloom (coarse pruning)
  superseded_by       TEXT REFERENCES blocks(uuid),  -- set during compaction grace
  deleted_at          INTEGER              -- soft-delete during grace period
);

CREATE INDEX idx_blocks_query   ON blocks(signal, date, ts_min, ts_max)
  WHERE deleted_at IS NULL;
CREATE INDEX idx_blocks_compact ON blocks(bucket, signal, date, level)
  WHERE deleted_at IS NULL;

-- Per-(signal, writer, date) cursor for incremental ListObjects polling.
CREATE TABLE poll_cursors (
  signal       TEXT NOT NULL,
  writer_id    TEXT NOT NULL,
  date         TEXT NOT NULL,
  highest_uuid TEXT NOT NULL,
  PRIMARY KEY (signal, writer_id, date)
);
```

The `level` column is populated from day one even though tiered
compaction policy (see [Compaction](#compaction)) is a later
milestone — adding the column up front means no schema migration
when the policy lands. Freshly-written blocks are always L0; merged
outputs increment.

`superseded_by`/`superseded` and `deleted_at` remove blocks from query planning
immediately; separate durable eligibility timestamps retain the work needed to reap their
objects after the configured grace period. `block_lineage` preserves transitive
compaction ancestry after input rows disappear, and `wal_watermarks` records the
history/live durability seam. See the DDL in `crates/catalog/src/lib.rs` for the
exact current schema rather than copying it into operational code.

#### Bootstrap

On a cold `scry query` start, the daemon first tries to restore the single
`_catalog/snapshot.sqlite` object. The snapshot is a consistent SQLite copy made
with `VACUUM INTO`, carries `PRAGMA user_version`, and is accepted only when its
schema version matches the running binary. Producing snapshots is a
non-destructive, lease-free periodic task on an ingester with an online catalog;
concurrent producers are safe because every uploaded copy is complete.

When no compatible snapshot exists, queryd completes a full bucket seed before
opening its listener. After a restore, it can become ready immediately; the first
background full walk runs at once to seed poll cursors and fetches sidecars only
for UUIDs absent from the restored catalog. See D-055 and D-066.

### The WAL

A local SSD WAL sits between ingest and the block builder. It serves
*two* purposes:

1. **Backpressure / RAM cap.** Incoming records hit the WAL
   immediately. RAM only holds the *currently building* block, which
   has bounded size. Spikes in ingest rate become disk writes, not
   OOMs.
2. **Crash safety.** A block isn't acknowledged-as-durable to upstream
   readers until it's been uploaded to object storage. If the process
   dies, the WAL replays into a new block on startup.

WAL design:

- Append-only segments of fixed max size (e.g. 256 MiB), named
  `wal-<u64-seq>.log`.
- **Per-signal subdirectories** (`wal/metrics/`, `wal/logs/`,
  `wal/traces/`, `wal/profiles/`). Each signal has its own sequence
  space and its own segment files. A burst of trace traffic cannot
  delay a metric append; a stuck logs block builder cannot pin a
  trace segment from being recycled. See [Resource
  isolation](#resource-isolation).
- Each record framed by `[len: u32][crc32: u32][binschema payload]`.
- `fsync` on segment rotation, not per record. We accept "last few ms of
  records on a crash" as the durability boundary; if you need
  per-record fsync, a different system is the right answer.
- A segment is **deleted** once every record in it has been included in
  a parquet block that has been successfully uploaded *and*
  acknowledged by the object store.
- On startup: scan WAL dir, replay any segment not marked-uploaded into
  a fresh block, then resume normal operation.

The WAL is *per writer*. No sharing.

### The block builder

In-memory builder per active block:

- Holds row buffers per column (arrow `RecordBatch` builders).
- Closes the block when *any* of these is true:
  - row count ≥ `max_rows_per_block` (default ~1M),
  - byte estimate ≥ `target_block_bytes` (default ~128 MiB before
    compression),
  - wall-clock age ≥ `max_block_age` (default 5 min),
  - explicit flush requested (e.g. graceful shutdown).
- On close: serialize to parquet (zstd, level 3, row group size tuned
  to ~1 MiB compressed), upload the UUID-addressed data and sidecars in order
  with `meta.json` last as the visibility commit point, insert a catalog row,
  then mark the consumed WAL segments as uploaded. Each object PUT has a small,
  bounded retry budget and can only rewrite identical bytes for that UUID.

Block builder lifecycle is **per `(signal, day)` pair**, so a block never
straddles a day boundary. This keeps date partition pruning trivial; retention
still selects individual catalog blocks by their exact `ts_max`.

## Ingest

Ingest covers everything from a record being produced on a host to
being durable in the WAL of a scry server. Three pieces: the **agent**
(what runs on the host), the **discovery layer** (how agents find
servers), and the **wire protocol** (how data moves between them).

### The agent

A single Rust binary running per host. It is the only thing producing
data for scry; we explicitly own this end of the pipeline so we don't
inherit OTLP/Prom-remote-write/Loki-push protocol quirks.

#### Collectors

The agent runs a configurable set of collectors:

- **Prometheus scraper.** Scrapes HTTP `/metrics` endpoints on a
  schedule. Targets discovered via static config, file SD, or a
  pluggable discovery (k8s, EC2, etc. — same shape Prometheus uses).
- **CPU pprof puller.** The node-local Kubernetes watch discovers pods carrying
  `profiles.scry.dev/enabled=true`. A pod selects exactly one regular container
  (inferred only when unambiguous), declares its pprof port, and the operator-owned
  `[profiles]` config bounds duration, interval, timeout, and payload size. Pulls
  never overlap, validate and gzip-normalize pprof, then ship `ProfilesBatch` on
  the native wire. Privileged process sampling is a separate backend milestone,
  never an automatic fallback for a failed HTTP endpoint.
- **File tail.** Watches log files with rotation handling. Parses
  according to a configurable format (JSON, plain text with a
  timestamp regex, logfmt).
- **journald reader.** Streams systemd journal entries.
- **pprof puller.** Periodically fetches profiling endpoints
  (`/debug/pprof/...`) and ships them as profile records.
- **OTLP receiver** (optional). For applications that already emit
  OTLP and where re-instrumenting isn't worth it. Speaks OTLP/HTTP
  on a configurable port; translates to the internal record format
  before shipping.

Collectors are independent goroutines/tasks; each runs at its own
cadence and pushes into a shared outbound buffer.

#### Local spool

The agent has its own local disk spool (a smaller version of the
server's WAL):

- Records arriving from collectors are appended to a spool segment
  before being shipped.
- Spool is fsynced on segment rotation, not per record.
- A spool segment is deleted only after the server has acknowledged
  every record in it as WAL-durable.
- On agent restart, unshipped spool segments are replayed.

This means agent → server is *at-least-once* delivery. Cross-restart
dedup is the agent's job: each batch carries a stable
`(agent_id, batch_id)` and the server filters duplicates against a
recent-batch-id cache (a few minutes' worth, the time it takes for a
batch to clear the WAL on the receiver).

#### Backpressure

If the agent's outbound buffer fills (server unreachable or
applying backpressure), collectors stop reading from their sources.
Prom scrapes get skipped (recorded as a hole in the time series),
log tail pauses (kernel buffers, then file accumulates), journald
pauses, pprof pulls skip. **The agent never drops records silently
and never grows memory unboundedly.** Either the source's own
buffer absorbs the pause, or the system surfaces backpressure to
the source where it can be reasoned about.

### Discovery

Agents must locate scry servers. DNS round-robin works up to maybe
20–30 servers; beyond that we need a real discovery layer. The design
uses **Valkey as a service registry**:

#### Server registration

Each scry server, on startup and every 10 seconds thereafter, runs:

```
ZADD scry/servers/<region> <now_ms> <addr:port>
EXPIRE scry/servers/<region> 30
```

A sorted set keyed by last-heartbeat timestamp. A background reaper
on any instance prunes entries with `<now_ms - 30000>` (servers that
missed three heartbeats).

#### Agent-side selection

Agents pull the live server set from Valkey, cached locally and
refreshed every 30 s. They use **consistent hashing with virtual
nodes** to pick a server: `hash(agent_id) → ring position → owning
vnode → server`.

Properties:

- **Stable affinity.** A given agent always picks the same server
  while the server set is unchanged. That agent's WAL data
  concentrates on one server rather than fragmenting across many.
- **Smooth rebalancing.** Adding or removing one server reassigns
  only `1/N` of agents.
- **Top-K fallback.** Each agent computes its top-3 servers from
  the ring. If the primary is unreachable, fall back to #2 then #3
  without waiting for Valkey's TTL.

#### Capacity-aware weighting

Agents and servers don't have uniform capacity in practice. One
high-volume service can produce 100× the data of another; one
server may have more bandwidth than the next. We support this with
**weighted virtual nodes**:

- Each server publishes a capacity weight along with its
  registration (`ZADD scry/servers/<region> <ts> <addr:port:weight>`).
  Weight is operator-configured or auto-derived from
  CPU/network/WAL-throughput headroom.
- The hash ring gives a server `weight × base_vnodes` positions.
  Higher-capacity servers get more vnodes and receive a
  proportionally larger share of agent assignments.
- Reassignment is rare — only on join/leave events, not on transient
  load fluctuation. We deliberately avoid "load-based steering" of
  individual agents (it's chatty and prone to thrashing).

#### Alternative backends

For deployments with existing service-mesh infrastructure
(Kubernetes Service + Envoy/EDS, Consul, Nomad), a pluggable
`[discovery]` backend in agent config can use those instead. Valkey
is the default because we already require it.

### Wire protocol

Agent ↔ server speak a single binschema-defined binary protocol.
Sketch (not final):

```
Hello       { agent_id, hostname, agent_version, capabilities }
Hello.Ack   { server_time_ns, session_id, server_caps }
Batch       { session_id, batch_id, signal, records: Vec<Record> }
Batch.Ack   { batch_id, durable_seq }   // durable_seq = highest WAL-fsynced batch
Bye         { session_id, reason }
```

- Long-lived TCP connection with TLS (mTLS in prod), multiplexed.
- Backpressure: server stops `Ack`ing when its WAL is behind its
  target buffer. Agent stops reading from collectors when too many
  unacked batches are in flight.
- Re-delivery: agent persists unacked batches to its local spool,
  replays on reconnect.
- Cross-session dedup: stable `(agent_id, batch_id)` identifies a
  batch across sessions; server keeps a recent-batch-id cache.

The protocol is **dumb on purpose.** No routing decisions in the
protocol itself; routing is in the discovery layer (above).

### Server-side flow

When a server receives a `Batch`:

1. **Validate** schema, deduplicate against the recent-batch-id
   cache.
2. **Append** records to the appropriate WAL segment (per signal).
3. **Update** the block builder's in-memory state for the affected
   `(signal, day)` blocks.
4. **Ack** when the WAL segment containing this batch has been
   fsynced.

The block builder's lifecycle is described under
[Storage layer → The block builder](#the-block-builder).

## Query

DataFusion is the query engine. Queries fan out across the live
query worker pool so the work scales with cluster size rather than
single-instance CPU.

### Roles in a query

- **Coordinator.** The instance the client (or query LB) routed to.
  Plans the query, partitions block scans across workers, merges
  partial results, returns the final response.
- **Worker.** Any node with `role.query = true`. Receives an
  `(execute plan, block list)` RPC from a coordinator, reads the
  assigned blocks from object storage, runs the partial plan,
  streams Arrow record batches back.

The coordinator role is implicit — whichever node first receives the
client query coordinates it. Any query node can play either role on
any query. `query-only` topology nodes are perfect workers (no
ingest contention); `full` nodes can serve as either.

### Query execution flow

1. **Parse and plan.** Query frontend (per-signal) parses the user
   query into a logical plan over a virtual
   `(signal, ts, labels..., payload...)` table.
2. **Plan against catalog.** Coordinator enumerates candidate blocks
   by time range, prunes by label-fingerprint bloom and per-column
   min/max from sidecars.
3. **Decide local vs distributed.** If the surviving block count is
   below a threshold (~20 blocks, cache-hot dominates), the
   coordinator executes locally — fan-out overhead would exceed the
   parallelism gain. Otherwise, scatter-gather.
4. **Split the plan.** DataFusion's logical plan is decomposed into
   a *partial plan* (runs at workers: filter, project, partial
   aggregate) and a *final plan* (runs at coordinator: merge, final
   aggregate, sort, limit). DataFusion's existing partial/final
   `Aggregate` modes do most of the work; we add a thin planner pass
   to identify the split point.
5. **Partition blocks across workers.** Live workers come from the
   `scry/queriers/<region>` Valkey sorted set. Block partitioning is
   round-robin (or hash-by-`block.uuid` for stable assignment that
   benefits warm worker caches). Each worker receives roughly
   `total_blocks / num_workers` blocks.
6. **Dispatch via Arrow Flight.** Coordinator sends each worker an
   `Execute(plan_id, partial_plan, blocks)` request. Arrow Flight is
   the transport — designed for moving Arrow `RecordBatch`es between
   processes, zero-copy receive, already integrated with DataFusion.
7. **Workers execute.** Each reads its assigned blocks from object
   storage (parallel within a worker, parallel across workers), runs
   the partial plan, streams `RecordBatch`es back to the coordinator
   as they're produced.
8. **Coordinator merges.** Final plan runs on the union of incoming
   partial streams. Result returned to client. Frontend post-
   processes into signal-shaped output (PromQL matrix, log lines,
   trace tree, flamegraph).

### Why pre-aggregation pushdown matters

For a query like
`SELECT service, count(*) FROM logs WHERE level='error' GROUP BY service`
over 1B matching rows across 1000 blocks:

- **Without pushdown:** workers (or coordinator alone) read 1B rows,
  send 1B rows over the network for the coordinator to aggregate.
  Network and CPU dominated.
- **With pushdown:** each worker pre-aggregates to one row per
  service (say 50 services), sends ~500 rows total (10 workers × 50
  services), coordinator merges to 50 final rows.

This is ~7 orders of magnitude reduction in network bytes for
typical aggregating queries. It's the single biggest reason for
scatter-gather over "just run it on one instance with more cores."

### Query memory budgets

**Implementation status:** queryd currently enforces a shared, process-wide
DataFusion `MemoryPool` across all in-flight queries, bounded active/waiting
query admission, query-local live-response limits, and a cgroup-aware process
safety guard for allocations outside DataFusion's accounting. It does **not**
yet divide the DataFusion pool into calibrated per-query reservations or expose
query spill configuration. The earlier per-query/spill contract below remains
the intended worker design, not a description of shipped behavior.

The process guard is deliberately independent of DataFusion: Parquet decode,
Arrow arrays, caches, SQLite, allocator-retained pages, and filesystem cache are
not all represented by DataFusion reservations. It measures committed cgroup
charge conservatively, excluding only clean ordinary filesystem cache, and may
release recomputable query caches, idle object buffers, and allocator-unused
pages before refusing new work. Runtime checks remain a final backstop. See
[`docs/design/query-memory-pressure.md`](design/query-memory-pressure.md).

The intended per-query contract is:

- Each worker is configured with a total memory budget for query execution
  (separate from cache memory and WAL buffers).
- A measured weighted scheduler divides that budget among in-flight queries.
  New queries that would exceed it wait or receive a cause-specific error.
- DataFusion aggregations, sorts, and joins spill within a separately bounded
  persistent-disk envelope when spill support is enabled.
- Exhausting a real per-query or spill bound fails that query while the worker
  continues serving others.

For non-aggregating queries (raw log lines and spans), coordinators stream Arrow
batches rather than buffering a complete result. A future per-query reservation
must be calibrated from representative workloads; compressed candidate bytes or
an arbitrary fixed allowance are not accepted substitutes.

### Failure modes

- **Worker dies mid-query.** Coordinator's RPC times out; coordinator
  reassigns those blocks to another worker and retries that
  partition. Idempotent — the same blocks read by two workers
  produces the same partial result; only one is used.
- **Worker has a stale catalog.** Doesn't matter. Workers don't
  *plan* — they execute against the explicit block list the
  coordinator gave them, fetching from object storage by exact path.
  Catalog freshness on workers is irrelevant for correctness; only
  the coordinator's catalog freshness affects plan correctness.
- **Coordinator dies.** Client's request fails; client retries via
  query LB to a different coordinator. No partial state to recover.
- **Network partition between coordinator and worker.** RPC
  timeout → reassignment, same as worker death.
- **All workers slow / saturated.** Coordinator falls back to local
  execution (or fails fast with a clear error if local-execution
  budget is exceeded). Better to fail clearly than to scatter and
  wait forever.
- **Query exceeds memory budget.** Worker (or coordinator) fails
  the query with a budget-exceeded error and continues serving
  others. No OOM, no process restart. Client sees the error and
  can refine the query.

### When to fan out

Internal heuristic (not a config knob):

- Block count below ~20: local execution.
- Block count above ~20: scatter-gather.
- Point lookups by block UUID (e.g. trace-by-id): forward whole
  query to a single worker by hash; no merge needed.
- "Top-K" queries (e.g. "100 most recent error logs"): scatter-
  gather with top-K pushed to workers and a final top-K merge at
  the coordinator. Each worker returns at most K rows.

### Query languages

We prefer existing Rust parser crates over writing our own:

- `promql-parser` for metrics.
- A maintained LogQL parser if one exists; otherwise a small
  purpose-built one for our subset.
- TraceQL grammar can be hand-lifted (it's small).
- For profiles, the query surface is small enough that a fixed REST
  endpoint is probably enough.

Building our own query language is **explicitly deferred**. The
internal stable interface is a DataFusion logical plan over the
record model; language frontends layer on top.

### Worker pool registration

Identical mechanism to the agent-server discovery, on a separate
channel:

```
ZADD scry/queriers/<region> <now_ms> <addr:port:weight>
EXPIRE scry/queriers/<region> 30
```

A node with `role.query = true` registers itself; reapers prune
stale entries. Coordinators pull the live worker set from Valkey
(cached, refreshed every 5 s — much shorter than the agent-side
30 s because we want fast failure detection during query
dispatch).

The split between `scry/servers/<region>` (ingest registry) and
`scry/queriers/<region>` (query worker pool) means a `full` node
appears in both, an `ingest-only` node appears only in the
first, and a `query-only` node appears only in the second.

## Metrics

Metrics get specific treatment beyond the generic record/storage
layer because their access pattern stresses cardinality in a way the
other three signals don't. A `rate(metric{label=value}[5m])` query
needs to find the small subset of series matching the label
predicate across a potentially large block range, and then read just
those series' samples. Without extra indexing, the bloom-only
pruning we have for other signals degrades sharply past a few
hundred thousand active series.

### The cardinality problem

A series is a unique combination of metric name and labels. "Active
series" is the count being updated in the recent window (5–15 min,
roughly). Real-world envelopes:

| Deployment | Active series |
|------------|---------------|
| Personal/homelab | 1k–10k |
| Single team prod | 50k–200k |
| Mid-size company | 200k–1M |
| Large org | 1M–10M |
| Hyperscale | 10M–100M+ |

scry's target envelope tops out at the **30M–60M active series**
range — a whole-company kube fleet, not a hyperscale operator.

The two failure modes that emerge past ~500k active series:

1. **Common labels defeat the bloom.** `__name__=http_requests_total`
   lives in every block; the bloom always says yes; we read every
   block in the time range.
2. **Intra-block pruning fails.** Parquet rows are time-ordered, so
   any given label value (e.g. `service=api`) is interleaved across
   every row group. Parquet's row-group min/max stats on the
   `service` column give nearly zero pruning. The entire block gets
   read even when only 200 of its 100k series match.

The cost at 60M active series with bloom-only pruning is
catastrophic — a single multi-hour `rate()` query can scan
terabytes.

### Series fingerprint as the canonical identifier

Every metric record carries a `series_fingerprint: u64`, computed as
xxh3-64 over the canonicalised label set (labels sorted by name,
joined with a null separator, including the metric name as the
implicit `__name__` label).

The fingerprint is stable across blocks and across compactions
because it's purely derived from the label set. This is the
identifier used everywhere: in the postings index as the value, in
the parquet block as a row column, in cross-block series joining for
range queries.

Collisions: at 60M active series, birthday probability of a 64-bit
collision is ~10⁻⁵ — acceptable. The cost of a collision is two
different label sets returning rows for one query, which queriers
detect and surface (the parquet rows carry the full label set
anyway, so collisions are detectable post-fetch).

### Per-block postings index

Alongside `<block>.parquet` and `<block>.meta.json`, metric blocks
write a third file: `<block>.postings.parquet`.

Schema:

```
| label_name TEXT | label_value TEXT | series_fingerprints LIST<u64> |
sorted by (label_name, label_value)
```

Each row maps one `(name, value)` pair to the set of series
fingerprints in this block matching it. The file is queryable by
parquet's own predicate pushdown, so finding postings for
`service=api` is a cheap range scan over a sorted parquet file.

Sizing at scale: at 60M active series and ~50 distinct labels per
series with ~1000 values each, there are ~50k distinct `(name,
value)` pairs globally. Per block (5 min, ~100k unique active series
present), maybe 5k–10k pairs. **Per-block postings file: 100 KB to
a few MB.**

### Intra-block sort by series fingerprint

The block builder sorts metric records by `(series_fingerprint, ts)`
before writing parquet. Effect: all samples for one series are
contiguous in the file, occupying a small contiguous range of row
groups. Parquet's row-group min/max stats on the
`series_fingerprint` column then enable aggressive row-group
pruning once a query has resolved its target fingerprint set.

This is the layout decision that makes the postings index pay off.
Without sorted blocks, knowing the fingerprints doesn't help you
skip much — they're scattered uniformly across all row groups. With
sorted blocks, knowing 200 fingerprints out of 100k means reading
~0.2% of the block.

### Query path for metrics

For `rate(http_requests_total{service="api", env="prod"}[5m])` over
a 6-hour range, walked through with concrete numbers at the 60M-
active-series scale:

1. **Catalog plan** → ~72 candidate blocks (6 h ÷ 5 min) for the
   `metrics` signal in the time range.
2. **Bloom prune** → still ~72 (those labels are common across
   every block; bloom can't help).
3. **Scatter-gather dispatch** → coordinator partitions blocks
   across query workers as normal.
4. **Workers fetch each block's `.postings.parquet`** with the
   filter `(label_name='service' AND label_value='api') OR
   (label_name='env' AND label_value='prod')`. Parquet pushdown
   returns ~2 rows per block. Worker intersects the two fingerprint
   sets to get ~200 matching fingerprints per block.
5. **Workers issue parquet reads against `<block>.parquet`** with
   the predicate `series_fingerprint IN (200 values)`. Row-group
   min/max on `series_fingerprint` skips ~99% of row groups.
6. **Workers compute partial `rate()`** per matching series.
7. **Coordinator merges** the partial rates and returns the result.

A query that would have scanned 72 × 128 MiB ≈ 9 GiB now scans
~90 MiB. Two orders of magnitude reduction from postings + intra-
block sort, on top of the parallelism from scatter-gather.

### Compaction interplay

When metric blocks merge, their postings files merge too: union the
fingerprint sets per `(name, value)` pair and rewrite a merged
postings file. Fingerprints are stable hashes; no remapping needed.

The intra-block sort by `series_fingerprint` is preserved through
the streaming merge — it's a sort-by-fingerprint merge sort using
the same fingerprint as the merge key.

Total extra compaction cost: one additional parquet file written
per merge, sized by cardinality rather than row count. At the 60M
scale, postings files are 0.1–5% of main block size, so compaction
cost rises by a similar fraction.

### What the other signals don't need

Logs, traces, and profiles continue with bloom-only pruning because
their query shapes don't benefit from an inverted index over labels:

- **Logs:** time-range + label match + substring search. The
  substring search dominates cost; postings on labels would help
  little.
- **Traces:** trace-by-id is a primary-key lookup (already cheap
  via row-group stats on `trace_id`). Attribute search across
  spans is rare and small.
- **Profiles:** queries are `(profile_type, time_range)`. Already
  well-pruned by existing block-level stats.

### Cardinality enumeration queries

A class of operationally important queries — "show me the top 20
metric names by series count," "which labels have the most distinct
values," "what's the cardinality of `pod` right now" — is notoriously
hard for single-instance query engines because the naïve plan
materialises every matching series in querier memory before grouping
and counting. Mimir's queriers OOM on `topk(20, count by (__name__)
({__name__=~".+"}))` at 622k active series for exactly this reason.

scry's scatter-gather + postings combination handles these queries
without OOM, as a free property of the design rather than a
specially-built endpoint:

1. The coordinator dispatches to workers, partitioning blocks
   across the worker pool.
2. **Workers read only the `.postings.parquet` files** for their
   assigned blocks — not the main parquet, not the sample data.
   For top-by-metric-name, that's "rows where `label_name =
   '__name__'`" — a small fraction of even the postings file.
3. Workers build a partial map `{group_key → fingerprint_set}`. For
   *exact* counts the set is a sorted `Vec<u64>` of fingerprints;
   for *approximate* counts (when exactness isn't required) it's a
   **HyperLogLog sketch** with a few KB of bounded memory per group
   regardless of underlying cardinality.
4. Workers ship partial maps to the coordinator (small — bounded by
   the number of distinct group keys, not by series count).
5. Coordinator unions the per-group sets/sketches, computes the
   final count per group, picks top-K.

Peak memory anywhere in this flow is bounded by `(postings file
size) + (group_key count × set_or_sketch size)`, never by raw series
count. At 60M active series and ~10k distinct metric names, the
coordinator's working set is single-digit megabytes; the workers'
working sets are smaller still.

The same property handles `count(group by (label) ({...}))` style
queries, label-value enumeration, and similar metadata workloads
that operators run when investigating cardinality issues. Because
these are first-class queries through the normal query path, no
separate cardinality-analysis endpoint is needed; cardinality
introspection is just metric querying with the right plan.

### Cardinality safeguards (optional)

Bad exporters can blow up cardinality (e.g. emitting `user_id` or
`request_id` as a label). scry will support optional per-deployment
caps:

- `max_series_per_metric_name` — a single metric exceeding this
  limit produces new series to be dropped with a counter increment
  (not a hard error).
- `max_total_active_series` — global cap, same dropping behavior.
- `cardinality_explosion_labels` — operator-configured list of
  label names that, if their per-block distinct-value count
  exceeds a threshold, are excluded from the postings index. Data
  still stored; just not indexed. Queries on those labels degrade
  gracefully to full-block scan rather than failing.

These are opt-in safety rails, not enforced by default.

## Caching

Object storage is roughly six orders of magnitude slower than RAM
(~30 ms cross-network vs ~50 ns pointer-chase). Aggressive caching is
not a "nice to have"; it's the difference between "works" and "fast."

The load-bearing property that makes caching cheap here:

> **Blocks are immutable.** A parquet file, once uploaded, is byte-for-
> byte identical for the rest of its existence. The only state change
> a block ever undergoes is deletion (by compaction or retention),
> which is performed by us, so we always know it's coming.

This means caches need no TTL, no stale-while-revalidate, no
distributed invalidation protocol. The only invalidation event is
"this block was deleted" and it's a local event in the process that
performed the deletion.

### Cache layers

From cheapest/hottest to most expensive:

| Layer                       | Size per entry | What it gives                                 | Backing |
|-----------------------------|----------------|-----------------------------------------------|---------|
| **1. Catalog**              | KB             | "which blocks exist, what's roughly in them"  | SQLite + RAM |
| **2. Parquet footer**       | KB–~MB         | schema, row-group offsets, per-column stats   | RAM (LRU) |
| **3. Page index**           | KB             | per-page min/max within a column chunk        | RAM (LRU, alongside footer) |
| **4. Decompressed pages**   | MB–tens of MB  | actual data ready to feed the executor        | RAM bounded + optional local-SSD spill |
| **5. OS page cache (WAL)**  | —              | hot WAL reads served from RAM                 | Linux, free |

A footer cache hit is ~10⁶× faster than fetching the footer from S3,
and *every* query that touches a block needs the footer. Layers 1–3
are mandatory from v0.1. Layer 4 is a v0.5/v0.6 optimisation (likely
via `liquid-cache` or a similar DataFusion extension).

### Sizing

Parquet footers run ~0.1–1% of file size. At 128 MiB target block size
that's ~128 KB–1.3 MiB of footer per block. A 1 GiB RAM cache holds
metadata for ~1,000–10,000 blocks — at Bart's projected ~5 TiB/yr
that's "all of them, easily."

### Implementation

Queryd keeps layers 2 and 3 in one `FooterCache` (D-081), keyed on the block's
UUID: block objects are immutable, so an entry cannot go stale. Page indexes are
kept per row group, and only for row groups that queries look into. Struct
columns are left out of both unless a query reads them, because they are most of
a metrics footer and charts never touch them.

Eviction is LRU, bounded by bytes. Deleted blocks are not evicted explicitly: no
query plans them any more, so they drop off the end.

While planning, a query uses these layers to choose row groups and pages, and
leaves out blocks in which nothing matches. The scan then fetches what it needs
from a row group in one round of requests, as long as most of what it fetches is
needed (D-083). See `crates/query/src/scan.rs`.

## Compaction

Compaction runs as a background task in every server process,
competing for partition-scoped leases. Its job is to reduce the
number of small blocks (and thus the number of objects to open and
metadata to load on every query) while bounding the write
amplification cost.

> **Implementation status (D-036/D-038/D-039).** Size-tiered compaction runs
> both as a standalone single-instance command and inside `scry ingest --mode
> full`. The merge streams the already ordered Parquet blocks through DataFusion's
> `SortPreservingMergeExec`, admits Parquet read buffers by bytes, rebuilds
> signal sidecars, and publishes `meta.json` last. Embedded multi-instance work
> requires a fenced Valkey lease per `(signal, date, level)` partition because
> UUID-addressed outputs make duplicate committed merges a correctness error, not
> harmless redundant work. Standalone maintenance is the explicitly
> single-instance unfenced path. Catalogs converge through pub/sub, cursor polls,
> and full walks.

> **Implementation status (D-061).** Committed compacted sidecars now carry a
> bounded, sorted full transitive `compacted_from` closure. The catalog applies
> the output, lineage claims, supersession state, and persistent reap eligibility
> atomically. Grace is no longer an inline sleep: maintenance can continue
> merging while eligible input objects are deleted asynchronously and retried,
> with `meta.json` deleted last. A capable query client may receive
> `ResponseSuperseded` after an in-flight input disappears; it discards the
> provisional Arrow attempt, resets schema/dictionaries/rows, and accepts a
> freshly planned attempt on the same connection. Queryd authoritatively repairs
> affected signal/day partitions with bounded, single-flight stable listings and
> fails closed on unresolved lineage or forks. Production keeps non-zero grace
> until all writers, readers, and clients support this contract.

### Tiered levels

Blocks live at one of several **levels**, recorded in
`blocks.level`. Each level has a target size; compaction merges
within a level to produce one block at the next level up.

| Level | Target size | Source                                          |
|-------|-------------|-------------------------------------------------|
| L0    | ~128 MiB    | Freshly written from the block builder          |
| L1    | ~1 GiB      | Merge of ~8 L0 blocks                           |
| L2    | ~10 GiB     | Merge of ~8 L1 blocks                           |
| L3    | ~100 GiB    | Merge of ~8 L2 blocks                           |

L3 is the practical ceiling — past that, individual parquet files
get large enough that random-access reads suffer. For most
deployments L2 is the highest level reached.

The level structure caps total write amplification at roughly
`log_k(total_size_per_day)` where `k` is the level fan-out (8 in the
table above). At 50 TB/month and a 90-day retention, each byte
written gets re-written ~3 times across compaction passes, total. A
naïve "merge whenever there are small blocks" policy would re-write
each byte 5–10 times, which at scale dominates real ingest cost.

### Compaction policy

For each `(bucket, signal, day, level)` partition, the policy:

1. Count blocks at this level for this partition.
2. If count `>= K` (e.g. 8), select the K smallest by byte size and
   plan a merge into level `level + 1`.
3. If count `< K`, do nothing — wait for more blocks to arrive.

This is **size-tiered** rather than **levelled** compaction
(LevelDB-style). Size-tiered is simpler, has better write
amplification at the cost of slightly worse read amplification, and
fits append-mostly observability workloads better than the
write-mostly KV workloads LevelDB targets.

### Per-merge sequence

1. Acquire the compaction lease for the partition (see
   [Multi-writer coordination](#multi-writer-coordination) below).
2. Read the K input blocks via streaming merge sorted by `ts`.
3. Write one new block to the *current active bucket* (regardless of
   which buckets the inputs lived in), at level `input_level + 1`. Upload
   UUID-addressed data and sidecars first, then fence and upload `meta.json` as
   the visibility commit point.
4. Insert the new catalog row. Publish `block-created` on Valkey.
5. Mark inputs `superseded_by = <new_uuid>` in the catalog.
   Publish `blocks-superseded`. **At this moment new queries skip
   the inputs.**
6. Release the partition lease; maintenance may continue merging while the
   durable pending reap waits for its grace deadline.
7. When eligible, a lease-free idempotent reaper deletes each input's objects,
   drops its catalog row, and publishes `blocks-deleted`. Failed cleanup remains
   pending for a later pass.

### Multi-writer coordination

Compaction work is partitioned by `(signal, date, level)`. Embedded
multi-instance maintenance acquires a Valkey lease per partition before merging;
retention uses one global Valkey lease when staging newly expired blocks. Lease
renewal and logical commits are fenced, and compaction uploads `meta.json` last so
a worker that loses its lease cannot commit a visible block (D-038). Physical
cleanup already represented by durable non-live catalog state is lease-free and
idempotent.

Single-winner execution is required for correctness: blocks have UUID identities,
not content-addressed identities, so two committed merges of the same inputs
would both be queried and double-count rows. Without Valkey, embedded maintenance
pauses unless the operator explicitly asserts sole ownership with
`--allow-unfenced-maintenance`; standalone maintenance commands are the
single-instance path.

Compaction never touches the WAL. The WAL is the
"recent-and-not-yet-uploaded" path; compaction operates strictly on
already-uploaded blocks.

## Synchronisation

`scry` is designed for 1–N identical instances sharing one object-store
bucket. Each instance plays four roles simultaneously: **writer**
(owns a WAL, uploads blocks under its own `writer_id` prefix),
**reader** (serves queries from all blocks regardless of authorship),
**compactor** (background work, contests for partition-scoped leases),
and **retention-runner** (background work, contests for a global lease).

The two foundational properties that make multi-instance coordination
tractable:

1. **Writers never share a key prefix.** Block paths include
   `writer_id`, so concurrent writes can never collide. There is no
   such thing as a "write conflict" in this system.
2. **Blocks are immutable.** A block, once uploaded, never changes.
   The only state transition is deletion, and deletion is performed by
   one of the instances themselves.

Coordination is therefore only needed for three things: discovering
peers' new blocks, agreeing who compacts a given partition, and
avoiding deletion-during-read races.

### Block discovery: Valkey pub/sub with polling backstop

When an instance uploads a new block, peers need to know about it so
their catalogs are fresh and their queries don't miss recent data.

The design uses **Valkey pub/sub** as the low-latency notification path
and **periodic `ListObjects` polling** as the source-of-truth backstop:

- On block upload, the writer `PUBLISH`es to
  `scry/blocks/<signal>` a message containing the block path and the
  sidecar contents.
- Every instance `SUBSCRIBE`s to those channels and updates its
  catalog on receipt. Propagation latency is sub-millisecond.
- Independently, every instance polls `ListObjects` on a configurable interval
  (5 seconds by default) as a backstop; see [Cursor-driven polling](#cursor-driven-polling).
- A full bucket walk reconciles drift end-to-end, then sleeps for its configured
  interval (30 minutes by default) before starting another pass.

#### Cursor-driven polling

Polling does *not* re-list the bucket from scratch; that would scale
with bucket lifetime and waste both list-API calls and CPU. Instead,
each instance keeps a `poll_cursors` table in its SQLite catalog
(schema in [Schema](#schema)) recording the highest UUID v7 seen per
`(signal, writer_id, date)`.

A poll for `(signal, writer_id, date)` is:

```
LIST prefix=<signal>/<date>/<writer_id>/  start-after=<uuid floor of min(cursor time, now − lookback)>
```

Because block UUIDs are v7 (time-prefixed and lexically sortable by
creation time), `start-after` skips everything older than the listed window.
The window reaches a bounded **look-back** (`--poll-lookback-secs`, 15 minutes
by default) behind the cursor because blocks do not commit in UUID order:
concurrent uploads finish out of order, a retried upload keeps its UUID, and a
compaction output is named when its merge starts. Listing strictly after the
cursor would miss every such block until the full walk. Listed keys whose UUID
the catalog already holds are filtered by a primary-key probe before any GET, so
a converged poll costs one LIST per prefix and no GETs. A prefix whose cursor is
older than the window (a finished day) lists only from its cursor.

Each cursor is updated whenever we observe a block via *either* pub/sub or
polling — both paths converge on the same state. Only UUIDv7 moves a cursor:
WAL-recovery blocks are named by a v4-shaped content hash so that replay is
idempotent, and such a UUID would usually sort above every later block in the
prefix. Recovery blocks are announced by a `Created` event instead, with the
full walk as backstop (D-039 follow-up).

**Poll cost does not grow with bucket population.** Each LIST is scoped to one
per-writer prefix, and within it to the look-back window. The number of prefixes
polled is the number of cursors, however. Cursors are never pruned, so today a
poll issues one (usually empty) LIST per `(signal, writer, date)` ever seen, and
that count grows with retained history (tracked in `TODO.md`).

#### Polling cadence

The cursor poll and full-walk intervals are operator settings with defaults of 5
seconds and 30 minutes. Polling runs whether or not Valkey is available; pub/sub
only reduces the normal visibility delay. Full walks are scheduled from
completion rather than at a fixed rate, so an overrun cannot turn reconciliation
into a continuous loop. The first background walk runs immediately, which seeds
poll cursors after snapshot restore without fetching sidecars already known to
the catalog (D-066).

This is a deliberate three-tier defense: pub/sub for normal-case latency, cursor
polling for missed events, and full walks for unknown drift. All three converge on
the bucket as the source of truth — Valkey pub/sub is a hint, not a system of
record.

A single Valkey instance handles enormous fan-out before becoming a
bottleneck; at our scale (1–N small N) it's a non-issue. Failure
modes:

- **Valkey down:** instances continue polling at the configured interval (5
  seconds by default). Visibility latency rises; destructive maintenance pauses
  without a lease. Data reads and writes remain correct.
- **Peer disconnected from Valkey:** same as above for that peer.
- **Network partition:** each partitioned side still serves queries
  from blocks it knows about; new writes from the *other* side become
  visible after partition heals (via polling reconciliation).

### Maintenance: Valkey leases and fencing

Compaction uses a logical lease key per `(signal, date, input_level)`; retention
uses one logical lease key when staging newly expired blocks. `scry-valkey` namespaces those keys
and implements acquisition with `SET NX PX`, compare-and-`PEXPIRE` renewal, and
compare-and-delete release. A renewal failure invalidates the local fence before
the server-side lease can expire.

The engines do not depend on Valkey directly: they receive a `Fence` and a
`BlockEventSink`, while `scry-cluster` orchestrates work through a generic
`LeaseProvider`. Compaction checks the fence immediately before uploading the
commit-point `meta.json`; retention checks before staging newly expired blocks.
Losing a lease therefore prevents a new logical transition. Reaping compaction
inputs or retention blocks already marked non-live is durable completion work and
does not retain or reacquire the lease. See D-038 for the full single-winner
argument and failure behavior.

### Compaction deletion: configurable grace and asynchronous reaping

The compactor's output sequence:

1. Upload the merged block's data and sidecars, then fence and upload
   `meta.json` last as its visibility commit point.
2. Atomically apply the new block, lineage claims, supersession state, and
   reap-eligibility timestamp in the catalog. **New queries skip superseded
   blocks.** Publish the corresponding created/superseded events.
3. Continue maintenance; an asynchronous reaper waits until each input's
   configured grace deadline, then deletes its objects with bounded retries and
   drops the catalog rows.

The grace period lets in-flight queries that already planned against input blocks
finish before those bytes disappear. It defaults to 10 minutes with a Valkey
lease and zero for explicitly single-instance operation, and is configurable for
both compaction and retention. D-061's attempt-supersession protocol provides the
recovery path when an input still disappears during an active query.

During the grace period, both the old inputs and the new merged block
exist in the bucket. The `superseded_by` flag prevents double-reads:
queries planned *after* the supersede event see only the merged block,
queries planned *before* keep reading from the inputs they were
already plumbed to.

### Retention coordination

Retention plans wholly expired catalog blocks by `ts_max` before lease
acquisition, then uses one global Valkey lease to serialize and fence the
soft-delete transition for newly expired live blocks. Already-staged blocks are
invisible to queries and their physical deletion is lease-free, idempotent,
durable completion work. Staged deletions are mirrored in Valkey for peers that
missed the event or booted during the grace window (D-038/D-063).

### Writer identity

Each storage instance has a stable `writer_uuid` that prefixes all block paths.
With a WAL directory, startup loads it from `<wal_dir>/writer_id` or generates and
persists a UUID v7; storage-less operation uses an ephemeral UUID. This identity
is intentionally not operator-selectable, so restarts retain prefix/cursor
stability without allowing two writers to be configured with the same prefix.

The separate `--writer-id` string is an operator-facing server identity returned
in `HelloAck`; it does not affect object paths or catalog writer UUIDs.

### Catalog reconciliation and crash recovery

Each instance has its own SQLite catalog mirroring "what blocks
exist." Drift sources:

- **Missed pub/sub messages** while the instance was offline or
  partitioned from Valkey.
- **Crashed mid-upload:** the parquet may exist without its sidecar,
  or vice versa. We treat any block missing its sidecar as
  not-uploaded; the WAL still has the data and the next start re-
  uploads under a new UUID.
- **Out-of-band bucket operations** by an operator.

Defense:

- **Cursor polling** (5-second default) catches near-real-time misses.
- **Full bucket walks** (30-minute default, scheduled after completion) catch
  unknown prefixes and other drift. They list committed `meta.json` keys, fetch
  only UUIDs absent from `known_block_uuids()`, and seed cursors.
- **On a cold queryd startup:** restore a compatible catalog snapshot when one
  exists; otherwise complete a full seed before listening. A restored catalog
  can become ready immediately while its first background walk seeds cursors.
- **At query time:** a planning-time 404 evicts the stale block and permits one
  transparent re-plan. If a block disappears after response bytes have begun,
  queryd emits `ResponseSuperseded`; a capable client discards that provisional
  attempt, resets its decoder state, and accepts the replacement attempt.

### Cache invalidation across instances

Combined with the [Caching](#caching) layer: when an instance deletes
a block (its own retention, its own compaction output), it evicts the
block's catalog row, footer, page-index, and any cached pages
locally. Peer instances learn of the deletion via pub/sub
(`scry/blocks/deleted/<signal>` channel) and do the same.

If a peer misses the deletion notice, its next attempt to read the
block returns 404 from object storage and that triggers local
eviction reactively. The combination of (a) proactive notification and
(b) reactive cleanup on 404 means no instance ever serves stale
metadata for long, and no instance ever crashes because metadata
outlived its data.

## Retention

Background task. Per configured signal, on a schedule:

1. Compute the exact nanosecond cutoff `now - ttl`.
2. Select live catalog blocks whose newest record (`ts_max`) is strictly older
   than the cutoff.
3. In apply mode, soft-delete each candidate with a durable grace deadline;
   after the deadline, remove its objects and catalog row.

Retention never opens or rewrites Parquet. It therefore reaps only wholly expired
blocks; partial-block rewriting at the TTL boundary remains deferred.

> **Implementation status (D-037/D-038).** Shipped as both a standalone
> tool (`scry retention`, `--watch` / one-shot) and an in-process loop under
> `scry ingest --mode full`; embedded multi-instance execution uses the global
> Valkey lease described above. Two deliberate choices are: (1) **opt-in per signal, no
> implicit deletion.** A signal is reaped only when a TTL is configured
> for it — a per-signal override (`--ttl-logs 30d`) or a global
> `--ttl 30d` default. A signal with no TTL is never touched; nothing is
> deleted by accident. (2) **dry-run by default.** A normal run only
> *previews* (logs the candidate blocks + bytes, touches nothing);
> `--apply` is required to delete. Selection is the **whole-block
> `ts_max` criterion** — a block is reaped only when its *newest* record
> is strictly past the TTL, so in-window data is never dropped. The
> reaper walks the catalog (`list_blocks`, already filtering
> `deleted_at IS NULL`) rather than blind prefix-deleting, so it reuses
> compaction's delete plumbing (`delete_block_objects` →
> `delete_blocks`, objects before rows) and the `deleted_at` soft-delete
> gives a correct grace window (queries stop listing a block the instant
> it's marked, before its objects go). Embedded staging is fenced; a lost lease
> prevents new soft-deletes, while previously staged physical cleanup remains
> lease-free and retryable. The standalone CLI is the unfenced single-instance
> path. Still deferred: time-based
> *partial*-block rewriting (we only drop whole blocks) and size/quota-based
> eviction (retention is purely age-based).

## Scaling

scry is designed to scale from a single host running a homelab's
worth of observability data to a multi-node deployment ingesting tens
of terabytes per month. This section sketches the envelope and the
dimensions that need attention as scale grows.

### Sizing envelope

| Compressed/month | Sustained ingest | Servers (with redundancy) | Bucket pool size |
|------------------|------------------|---------------------------|-------------------|
| 500 GB           | ~0.2 MB/s        | 1                         | 1                 |
| 5 TB             | ~2 MB/s          | 2                         | 1–2               |
| 50 TB            | ~19 MB/s sust, ~200 MB/s peak | 6–10           | 5–10 (rotating)   |

A single server with modern NVMe and a 10 Gbps NIC handles
50–100 MB/s of compressed ingest comfortably (parquet encode + WAL
fsync + object-store PUT bandwidth). Capacity is scaled by adding
servers, not by tuning individual ones harder.

### What scales as-is

The following dimensions scale linearly or sublinearly with
deployment size with no design changes:

- **Object-store PUT/GET rate.** S3 partition rate limits apply per
  prefix; `writer_id` in the path naturally distributes writes
  across partitions, giving us `N_writers × 3500 PUT/sec` headroom.
- **WAL throughput.** Per server, no cross-server interaction.
- **Compaction parallelism.** Partition-scoped leases let N servers compact N
  different partitions concurrently with only lease-control overhead.
- **Retention.** One global lease serializes newly-expired soft-delete staging;
  already-staged object deletions are idempotent and need no coordination.
- **Catalog row count.** SQLite handles millions of rows trivially.
  90-day retention at 50 TB/month is ~1.2M block rows; query
  planning on indexed columns is sub-millisecond.
- **Cache hit rates.** Block immutability means cache entries are
  valid for their full lifetime; hit rates stay high as catalog
  grows.
- **Cursor-driven polling cost.** GETs are bounded by the recent write rate,
  and each LIST by one prefix's look-back window. The number of LISTs is one
  per cursor, which grows with retained history until cursors are pruned
  (`TODO.md`).
- **Bucket pool size.** Auto-provisioning + retention together cap
  the live pool size at `ceil(retention_days / bucket_fill_days) +
  small_constant`, regardless of deployment age.

### What needs attention at the upper end

These are dimensions where the design degrades or hits practical
limits past ~6–10 instances or 50+ TB/month, and where specific
extensions are planned:

#### Write amplification — tiered compaction

Already addressed: see [Compaction → Tiered levels](#tiered-levels).
The catalog carries a `level` column from v0.1 so the policy can be
added without schema migration. Naïve "merge whenever small"
compaction multiplies real ingest cost by 5–10× at scale; tiered
keeps it at ~3×.

#### Hot-shard imbalance — capacity-aware assignment

Already addressed: see [Discovery → Capacity-aware weighting](#capacity-aware-weighting).
Without it, naïve consistent hashing assumes uniform agent load,
and one heavy producer can saturate a single server while peers
sit idle.

#### Catalog cold-start cost — snapshot bootstrap

Already addressed: see [Schema → Bootstrap](#bootstrap). A fresh
server bootstrapping its catalog from a full bucket walk is O(N
objects). At ~1.2M blocks (50 TB/month scale) that's ~2 minutes of
ListObjects on cold paths. Snapshot bootstrap drops this to seconds.

#### Pub/sub fan-out — channel sharding

When per-block message rate exceeds a few thousand per second
(deep into the upper envelope), a single `scry/blocks/<signal>`
channel becomes hot. The fix is to shard:
`scry/blocks/<signal>/<hash(writer_id) % N_shards>`. Subscribers
listen to all shards for signals they care about; publishers
hash-route. Not implemented in v0.1, baked into the channel-name
schema so the shift is non-breaking when added.

#### Full-walk reconciliation work — distributed walks

The 30-minute full bucket walk is currently run by every instance
independently. Past a few instances this is redundant. The fix is
hash-partitioned walks: each `(bucket, signal, date)` partition is
assigned to one instance based on `hash(partition) % N_servers`;
that instance walks it and publishes results. Not v0.1.

#### Metrics cardinality — postings index + intra-block sort

Already addressed: see [Metrics](#metrics). Per-block label-
fingerprint blooms (in sidecar) handle coarse pruning; per-block
postings index (`<block>.postings.parquet`) handles fine pruning
within matched blocks; intra-block sort by `series_fingerprint`
makes postings-driven row-group skipping effective. The combination
keeps metrics queries efficient at the 60M-active-series target.

The catalog schema carries `has_postings` and `postings_size_bytes`
columns from v0.1 so the indexing can land in v0.5 metrics work
without migration.

### What's deliberately out of scope

- **Full distributed query execution.** Ballista / Trino-style
  multi-stage execution with shuffles, joins between distributed
  tables, and a true distributed planner is out of scope.
  Observability queries are overwhelmingly scan + filter +
  aggregate, which our [scatter-gather](#query-execution-flow)
  handles directly. If we ever measure a real ceiling that
  scatter-gather can't address (large distributed joins, complex
  windowing across the cluster), we'd consider Ballista, but
  there's no current plan.
- **Cross-region replication.** Geographic distribution is a
  separate problem from scaling within a region. The intended
  pattern is "run regional scry deployments, query each
  independently." A future cross-region story would build on top
  of this rather than embedding into the storage layer.
- **Geo-aware agent routing.** Agents pick servers from their
  local region's registry; cross-region agent traffic is not a
  scry concern.

### Operational notes

- **Network bandwidth.** At 50 TB/month sustained ingest +
  compaction read/write traffic + query reads, expect 10 Gbps NICs
  to be the minimum on ingest servers and 25 Gbps preferred at
  peak. Query servers want similar for fast object-store reads.
- **Object-store egress costs.** Free on Hetzner; $0.09/GB on AWS
  S3. Plan provider choice accordingly — at 50 TB/month, an AWS-
  hosted scry deployment is ~$4500/month in egress alone if
  queries pull all the data through scry rather than letting
  clients query directly. This is one reason we keep queries
  *server-side* (clients receive results, not raw parquet).

## Resource isolation

A scry server runs ingest, query, compaction, and retention in one
process. That's a deliberate operational simplification (one
binary, one config, one set of metrics), but it means contention
*between* those workloads is a problem we own. Likewise, four
signals share the same WAL disk, the same object-store bandwidth,
and the same RAM. Without explicit isolation, a single noisy
neighbour — a 10× traffic spike on traces, a heavy compaction, a
runaway query — can starve everything else.

This section pins down the mechanisms.

### CPU isolation via thread pools

The process runs **four named Tokio runtimes**, each with its own
worker thread count. Tasks are spawned onto the runtime that
matches their workload class; cross-runtime calls go through
channels.

| Runtime | Workload | Default size |
|---------|----------|--------------|
| `query` | DataFusion execution, scatter/gather coordinator, Arrow Flight serialisation | `num_cpus / 2` |
| `ingest` | Wire-protocol decode, WAL append, block builder | `num_cpus / 4` |
| `background` | Compaction, retention, catalog reconciliation, snapshot upload | `num_cpus / 4` |
| `control` | Discovery, Valkey pub/sub, health, admin API | 2 |

Operators tune the sizes in `[runtime]`. The default split is
biased toward query because that's where users feel latency;
ingest gets less because the WAL absorbs spikes (the runtime
doesn't need to be sized for peak burst, only sustained throughput).

The split also defends against pathological cases: a compaction
loop that pegs CPU cannot stall query workers, because they're on
different schedulers. Ingest's `fsync` calls block their own
runtime's threads, not the query runtime's.

### Memory budget allocation

Total RAM is partitioned into named pools, declared in `[memory]`.
Each pool is enforced separately:

| Pool | What it covers | Default share |
|------|----------------|---------------|
| `query` | DataFusion `MemoryPool` for all in-flight queries (see [Per-query memory budgets](#per-query-memory-budgets)) | 50 % |
| `caches` | Footer cache, page-index cache, postings cache | 25 % |
| `wal_builders` | In-flight block builders (one per active `(signal, day)`) | 12.5 % |
| `ingest_buffers` | Wire decode buffers, agent batch staging | 6.25 % |
| (unallocated) | Slack for OS page cache, transient allocations, jemalloc fragmentation | 6.25 % |

A pool that hits its ceiling **does not steal** from another pool.
Caches evict LRU. Query spills (or fails) once the intended spill contract is
implemented. Block builders apply backpressure to ingest. Ingest buffers reject
and ask the agent to retry. This is what "bounded by construction" aims for:
every allocator has a named home with a known cap.

Cgroups and the kernel OOM killer remain the outer envelope, not substitutes for
those internal bounds. Queryd additionally uses its finite cgroup as an active
last-chance admission/runtime guard because DataFusion cannot account for every
process allocation. The guard discounts only conservatively reclaimable clean
filesystem cache, retains explicit emergency headroom, reclaims safe derived
state before shedding new work, and never treats survival of an OOM kill as an
acceptable control mechanism.

### Per-signal WAL segments

The WAL is already per-writer (D-015); it's also **per-signal**.
Each signal gets its own subdirectory and sequence space:

```
/var/lib/scry/wal/
  metrics/wal-0000000123.log
  logs/wal-0000000089.log
  traces/wal-0000000456.log
  profiles/wal-0000000012.log
```

This buys us several properties:

- **Independent rotation and fsync.** A `fsync` on a fat trace
  segment does not delay an in-flight metric append; they hit
  different files on (typically) different blocks of the SSD.
- **Independent recovery.** On startup, signal replays run in
  parallel rather than serialising on one log.
- **Independent retention.** Segments are recycled per signal as
  their blocks finalise; a stuck logs block builder cannot pin
  trace segments.

The same SSD is still shared, of course. If a single signal is
genuinely IOPS-starved by another, the answer is either a faster
disk or signal-level rate limiting (next subsection).

### Per-signal ingest fairness

The ingest pipeline applies a **token-bucket fair scheduler**
across signals. Each signal has an optional rate ceiling in
`[ingest.rate_limits]`; the scheduler refills tokens in proportion
to configured shares (default: equal shares).

Behaviour:

- **No limits configured** (default): equal weights, scheduler
  prevents one signal from monopolising WAL append throughput
  under contention. No effect under normal load.
- **Explicit caps** (`traces = "100 MB/s"`): signal is hard-
  capped; agents get backpressure when the bucket is empty.
- **`unlimited`**: signal is exempt from the fair scheduler — use
  this for the signal that genuinely is your primary load (often
  metrics).

Backpressure surfaces to the agent as a wire-protocol "slow down"
response (D-006), which feeds the agent's local spool. The agent
spills to its own disk and retries; data isn't lost on a
saturated server.

### Compaction throttling: dynamic backoff on query latency

Compaction is the only background workload that's both CPU- *and*
I/O-heavy *and* runs continuously. Static throttles ("at most N
compactions in parallel") are too crude — they over-throttle when
query load is light and under-throttle when it's heavy.

scry uses **self-observed P99 query latency** as the throttle
signal:

- Every server tracks rolling P99 of its own query worker
  responses (a tdigest, evicted on a sliding window — 5 minutes
  by default).
- If P99 exceeds `pause_if_query_p99_above`, in-flight
  compactions finish their current merge but no new ones start
  for `pause_duration`.
- After the pause expires, compaction resumes if P99 has
  recovered. Otherwise it extends the pause.
- A floor of `max_concurrent` (default 2) caps compaction even
  when P99 is fine — this prevents runaway parallelism on idle
  servers that would still saturate object-store bandwidth.

This is reactive, not predictive, but it has the property we want:
**operators do not need to size compaction parallelism in
advance**. The server discovers its own headroom from live query
behaviour and uses it. When query load is low, compaction catches
up; when query load spikes, compaction yields. No knob.

The same loop applies to **retention** (a much cheaper background
task — it's mostly catalog updates and `DELETE` calls), but
retention's natural cadence is slow enough (once per minute, per
signal) that the throttle rarely engages.

### Background task pacing

Other periodic background work — catalog snapshot uploads (D-023),
full-walk reconciliations, cache warm-up after restart — is
scheduled on the `background` runtime and explicitly *single-
threaded per task class*. There is at most one snapshot upload
in flight, at most one full-walk in flight per signal, at most
one bucket-pool reconciliation in flight. These are all sized
correctly at one because they're not throughput-bound; they're
correctness-bound.

### Network contention

A few notes that don't fit the pool model:

- **TCP send buffers.** A query response that streams 50 MB of
  Arrow over a slow client connection can pin a worker thread
  waiting on `write`. We bound this by setting per-connection
  send-buffer ceilings and giving each query a wall-clock deadline
  (`query_timeout`, default 60s). A slow client never holds a
  worker indefinitely.
- **Object-store concurrency.** S3 connection pools are *per
  bucket*, not global, so a heavy compaction on one bucket cannot
  exhaust the connection pool used by queries on another. Single-
  bucket deployments are the contention case; we mitigate it with
  separate pools per workload (ingest writes, compaction reads,
  compaction writes, query reads).
- **Arrow Flight.** The flight server uses the `query` runtime;
  the flight client (used by coordinators to talk to other
  workers' query servers) also uses the `query` runtime. Ingest
  never touches Flight; compaction never touches Flight. The
  scatter-gather path is fully isolated from background load.

The summary: every shared resource — CPU, RAM, WAL disk, object
store, network — has either a named pool with a fixed cap, or a
feedback loop that backs off when contention shows up. Nothing
is "best effort, hope it works under load."

## Configuration

The entire config file:

```toml
# Recommended shape: let scry manage the bucket pool itself. On
# bootstrap and when buckets fill, scry creates new ones from the
# template. Catalog tracks them; no config edits required at runtime.
[storage.template]
enabled      = true
name_pattern = "scry-{installation}-{date:%Y%m}"
installation = "prod"
backend      = "s3"
endpoint     = "https://fsn1.your-objectstorage.com"
region       = "eu-central"
max_bytes    = "90 TiB"  # seal at ~90% of the provider's hard limit
# credentials need s3:CreateBucket and s3:ListAllMyBuckets in
# addition to data-plane perms; via standard AWS env vars

# Alternative / supplemental: hand-listed buckets. Use this when you
# want operator-managed buckets (no template), or when migrating
# existing buckets into a scry-managed deployment.
# [[storage.buckets]]
# name      = "legacy-imported-2025"
# backend   = "s3"
# endpoint  = "https://fsn1.your-objectstorage.com"
# bucket    = "scry-prod-2025"
# region    = "eu-central"
# max_bytes = "90 TiB"

[wal]
dir         = "/var/lib/scry/wal"
segment_mib = 256
# Per-signal subdirectories (metrics/, logs/, traces/, profiles/)
# are created under dir; segments rotate independently per signal.
# writer_id auto-generated and persisted under wal.dir on first start;
# set explicitly here to override (must be unique across instances).
# writer_id = "ingest-eu-1"

[runtime]
# Named Tokio runtimes. Each workload class is isolated on its own
# scheduler so a saturated compaction loop cannot stall queries.
# Defaults derived from num_cpus if omitted.
query_threads      = 8   # DataFusion, scatter-gather, Arrow Flight
ingest_threads     = 4   # wire decode, WAL append, block builder
background_threads = 4   # compaction, retention, reconciliation
control_threads    = 2   # discovery, pub/sub, admin

[memory]
# Named pools with hard caps. A pool that fills does not steal from
# another. See "Resource isolation" → "Memory budget allocation".
total          = "32 GiB"
query          = "16 GiB"   # DataFusion MemoryPool, all queries
caches         = "8 GiB"    # footer, page-index, postings caches
wal_builders   = "4 GiB"    # in-flight block builders
ingest_buffers = "2 GiB"    # wire decode + agent batch staging
# Remainder is slack for the OS page cache and allocator overhead.

[ingest.rate_limits]
# Token-bucket fair scheduler across signals. Omit a signal to leave
# it on equal-share fairness; set "unlimited" to exempt it from the
# scheduler entirely (your primary load); set a byte rate to cap it.
fair_share = true
# metrics  = "unlimited"
# traces   = "100 MB/s"

[compaction]
# Dynamic throttle: compaction yields when this server's own
# rolling-P99 query latency exceeds the threshold. No need to size
# parallelism in advance; the server discovers its own headroom.
max_concurrent           = 2
pause_if_query_p99_above = "5s"
pause_duration           = "30s"
query_p99_window         = "5m"

[listen]
ingest = "0.0.0.0:4000"
query  = "0.0.0.0:4001"

[role]
# All true by default. Set false to specialise this server. See
# Deployment topologies. Discovery only advertises ingest=true nodes
# on the ingest channel.
ingest     = true
query      = true
background = true   # compaction + retention

[valkey]
url = "redis://valkey.internal:6379"
region = "eu-central"
# Used for the control plane: agent->server discovery, block-event
# pub/sub, bucket-event pub/sub. Optional for single-instance
# deployments. When set but unreachable, scry degrades to polling-
# based block discovery and refuses new agent registrations until
# Valkey is back.

[retention]
metrics  = "90d"
logs     = "30d"
traces   = "7d"
profiles = "14d"

[query]
# Per-query memory discipline. A single bad query never OOMs the
# worker; it spills or fails clearly.
memory_per_worker    = "16 GiB"
memory_per_query_max = "4 GiB"
spill_dir            = "/var/lib/scry/spill"
spill_disk_max       = "100 GiB"
# Set spill_dir = "" to disable spilling (queries fail when budget
# exceeded; preferable in deployments where spill latency would be
# worse than failure).
```

That's the whole thing. Anything we are tempted to add gets argued for
on the basis of "what specific outcome can the user not get without
it."

## Open questions

These genuinely need answers before the milestones that depend on
them. Items that are "deferred to a known plan" (tiered compaction
policy, channel sharding, distributed walks) live in
[Scaling](#scaling) rather than here.

- **Profiles payload schema.** Native pprof is the obvious answer,
  but pprof-in-parquet has nontrivial schema questions (deeply
  nested, shared symbol tables). We may want to denormalise on
  ingest and store one row per sample-with-resolved-stack. Resolves
  during v0.4 design.
- **PromQL semantics on DataFusion.** Range vectors, instant
  vectors, recording rules, and alerting do not map cleanly to SQL.
  How much we can lower into DataFusion's logical plan vs how much
  needs custom plan nodes is an open performance/complexity
  tradeoff. Resolves during v0.5 design.
- **TLS / auth between agent and server.** Probably mTLS with a CA
  shipped to agents, but the operational shape (cert rotation,
  joining flow, agent identity binding) is worth a dedicated mini-
  design before v0.2 ships outside the homelab.
- **Backup and disaster recovery.** Object storage gives us
  durability, but does scry itself need to back anything up? The
  catalog is derived; the WAL is per-server and recoverable from
  re-ingest in principle. The honest answer is "depends what
  guarantees we offer," which we haven't pinned down.
- **License.** Probably MIT or Apache-2.0. Pick before external
  contributors show up.
