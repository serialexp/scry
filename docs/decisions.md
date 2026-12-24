# Decisions

A log of architectural decisions we have made, with the reasoning at the
time. New decisions append; existing entries are not edited (if a
decision is reversed, add a new entry that supersedes it).

---

## D-001: Single Rust binary, not microservices

**Date:** 2026-05-26
**Status:** accepted

The Grafana stack's distributor/ingester/querier/store-gateway/compactor
split exists to let each component scale independently. At our target
scale (single-digit to low-tens of TB/yr) that benefit is zero, and the
cost (config explosion, deployment complexity, inter-service
serialization) is high. One binary with subsystems is the right shape.

When we someday want to run separate read replicas (queriers pointed at
the same bucket), that's a deployment-time choice, not an architectural
split — the same binary can run in "ingest-only" or "query-only" mode.

## D-002: Parquet on S3-compatible object storage as the only store

**Date:** 2026-05-26
**Status:** accepted

We considered separate stores per signal (Loki/Tempo/Mimir each use
different on-disk formats). Parquet handles all four payload shapes,
DataFusion already speaks it, and `object_store` already abstracts every
S3-compatible backend plus local FS. One format, one backend
abstraction, no boltdb-shipper / tsdb-index / vParquet zoo.

No Azure Blob or GCS in v1, but they cost nothing to add later because
`object_store` already supports them.

## D-003: Single-writer preferred, multi-writer required to work

**Date:** 2026-05-26
**Status:** accepted

Bart is running multiple writers today and needs that to keep working,
even though the *preferred* deployment is single-writer. The design
accommodates this by making writers never share a key prefix
(`<signal>/<date>/<writer_id>/...`), so writes can never collide. The
only place coordination is needed is compaction, which uses
object-storage leases rather than a consensus protocol.

This explicitly rejects the "single-writer now, multi-writer later via
rewrite" option.

## D-004: WAL on local SSD, not pure in-memory buffering

**Date:** 2026-05-26
**Status:** accepted

A pure in-memory ingest buffer cannot bound RAM under ingestion spikes;
that's how Loki ingesters OOM. A WAL on local SSD turns spikes into
disk pressure (cheap, predictable) instead of memory pressure
(catastrophic). It also provides crash safety as a free side effect.

`fsync` on segment rotation, not per record. Per-record durability is
not a goal for observability data.

## D-005: S3-compatible only for v1

**Date:** 2026-05-26
**Status:** accepted

Bart's deployment is S3-compatible (R2/MinIO/Garage all qualify). Azure
Blob and GCS are not in v1 scope but cost ~nothing to add later via
`object_store`'s existing implementations.

## D-006: binschema for the agent↔server wire protocol

**Date:** 2026-05-26
**Status:** accepted

Bart's own [`binschema`](../../binschema) project gives us a declarative
wire format with Rust codegen and bit-level precision. Compared to
gRPC/protobuf: no runtime weight, no schema-evolution baggage we don't
need, and (importantly) Bart already owns it, so the agent and server
share one source of truth for the protocol.

We will define the protocol as a binschema JSON5 file, vendored into
this repo, and generate the Rust types into both the agent crate and
the server crate at build time.

## D-007: Single tenant per deployment

**Date:** 2026-05-26
**Status:** accepted

Per-tenant limits and overrides are responsible for a huge fraction of
the Grafana stack's config complexity. We delete the concept entirely:
one deployment, one tenant, one bucket. If you need isolation, run
another deployment. This is fine because deployments are cheap (one
binary, one bucket prefix).

## D-008: Defer query language design

**Date:** 2026-05-26
**Status:** accepted

The internal stable interface is a DataFusion logical plan over the
`Record<Payload>` virtual table. Language frontends (PromQL, LogQL-ish,
TraceQL, or our own) come *later*, and we prefer to lift existing Rust
parsers (e.g. `promql-parser`) rather than write our own. Building a
query language before we know what queries hurt is the kind of yak we
won't shave.

## D-009: Defer UI

**Date:** 2026-05-26
**Status:** accepted

No UI in early milestones. Once the query layer stabilises, we'll
decide between (a) a Grafana datasource adapter, (b) a small purpose-
built web UI, or (c) both. None of those choices affect the storage or
query design, so deferring costs nothing.

## D-011: Aggressive caching because blocks are immutable

**Date:** 2026-05-26
**Status:** accepted

Object storage round-trip (~30 ms) vs RAM access (~50 ns) is six
orders of magnitude. A query that hits S3 for metadata once per block
is unworkable; one that hits a local RAM cache for metadata and only
S3 for actual data bytes is competitive.

The architectural enabler is block immutability. Because a parquet
file never changes after upload, every cache layer (catalog, footer,
page index, decompressed pages) is invalidation-free except for
deletion events, which we generate ourselves and can therefore
propagate locally.

This decision links to D-003 (multi-writer): writers never share a
key prefix, so no writer ever invalidates another writer's cached
metadata. Cross-instance cache invalidation reduces to "notify peers
when I delete a block."

Layers 1–3 (catalog, footer, page index) are mandatory from v0.1.
Layer 4 (decompressed pages) is a later optimisation.

## D-010: Start with naming + repo + this doc

**Date:** 2026-05-26
**Status:** accepted

Before any code: name the project, write the README, write the
architecture, write this decisions log. This document exists so a year
from now we can answer "why did we do it this way" without re-deriving
it from first principles.

The first *code* milestone (v0.1) is the storage layer with a dummy
record type. No signals, no ingest agent, no query — just "can we write
and read a parquet block through the WAL+catalog+object-store path."

---

## D-012: Valkey pub/sub for block discovery, polling as backstop

**Date:** 2026-05-26
**Status:** accepted

Multi-instance deployments need a way for peers to learn of new
blocks. We chose **Valkey pub/sub** for low-latency notification with
**`ListObjects` polling (5 s)** and **full bucket walks (30 min)** as
defense-in-depth backstops.

Why Valkey: it's an operational primitive we already understand, a
single instance handles vastly more fan-out than we will ever need,
and the failure mode is benign — if Valkey is unreachable, query
staleness rises from ~0 ms to ≤5 s but correctness is unaffected
because polling is always running. Bucket state is the source of
truth; Valkey is a cache-invalidation hint.

Alternatives considered and rejected: polling-only (5 s of staleness
in the normal case is more than we'd like), peer-to-peer push (more
code, no real benefit over Valkey at any scale), S3 event
notifications / SQS (more moving parts, vendor-specific, only worth
it at scale we won't reach).

Single-instance deployments leave `[valkey]` unset and rely on
polling alone.

## D-013: Per-partition compaction leases via object-storage conditional writes

**Date:** 2026-05-26
**Status:** SUPERSEDED by D-038 (v0.9). The `If-None-Match`/`If-Match`
object-store lease below is **not buildable on Garage** — Garage has no
consensus and its own docs state conditional writes cannot implement mutual
exclusion between concurrent writers (it silently ignores `If-None-Match: *`,
which is also why D-029 dropped `put_if_absent`). v0.9 replaces it with a
**Valkey lease** (`SET NX PX` + Lua compare-and-set renew/release); see D-038.
The "double-compaction is harmless" claim below is also weaker than stated:
blocks are addressed by **random UUID**, not content hash, so two merged blocks
of the same inputs are *distinct* and both live — a later merge unions rather
than dedupes them. Single-winner coordination is therefore a **correctness**
requirement, which D-038's lease + commit-point fence + grace=0 delete provide.
The original (now-historical) design follows.

Multiple instances run the compactor loop. For each `(signal, day)`
partition, an instance acquires a short-lived lease by `PUT`ing a
small lease object under `_compact_lease/...` with
`If-None-Match: *`. Renewed periodically with `If-Match: <etag>`.
Takeover after expiry uses `GET` + `PUT If-Match: <etag>`.

This requires the object store to support conditional writes. S3 (as
of 2020), R2, MinIO, and Garage all do. Backends that don't are
unsupported.

Correctness if the lease mechanism misbehaves: two instances do
redundant work and produce two valid merged blocks. The next
compaction round merges them. **We will not write defensive recovery
logic for double-compaction**, because immutability + content
addressing already preserves correctness.

Alternative considered: single elected leader does all compaction.
Rejected because per-partition leases distribute load evenly with no
SPOF, and the mechanism is no more complex.

## D-014: 10-minute deletion grace period, fixed

**Date:** 2026-05-26
**Status:** accepted

After compaction uploads the merged block and supersedes the inputs
in the catalog, the input blocks remain in the bucket for 10 minutes
before deletion. This protects in-flight queries that planned against
the inputs before they were superseded.

Fixed value, no config knob. If the value ever proves wrong in
practice we'll revisit, but the default behavior is "this is not
something operators should be thinking about." Mimir exposes a
`deletion-delay` knob; we deliberately don't.

## D-015: writer_id auto-generated, optionally overridden

**Date:** 2026-05-26
**Status:** accepted

Default: random v4 UUID generated on first startup, persisted at
`<wal_dir>/writer_id`, used forever after. Optional config override
(`writer_id = "ingest-eu-1"`) for operators who want human-readable
block prefixes; uniqueness is then the operator's responsibility.

This gives "no-config works fine" by default and "tidy named writers"
when an operator cares. No coordination protocol either way — UUIDs
don't collide, and explicit names are an operator concern.

## D-016: Cursor-driven polling, not prefix walks

**Date:** 2026-05-26
**Status:** accepted

Polling for new blocks uses `ListObjects` with `start-after` keyed on
the highest UUID v7 we've already ingested per `(signal, writer_id,
day)` prefix. Because v7 UUIDs are time-prefixed and lexically
sortable, this returns only blocks created after our cursor with no
client-side filtering and no scan-from-scratch.

The cursor table lives in the SQLite catalog and is updated by both
the pub/sub path and the polling path — they converge on the same
state. Poll cost is bounded by recent write rate, not by bucket
lifetime; a 5-year-old bucket polls as fast as a fresh one.

Polling cadence adapts to Valkey health: 60 s when pub/sub is
healthy (pure backstop), 5 s during a Valkey outage (primary
mechanism), and an immediate full-cursor sweep on reconnect.
Cadences are baked in, not exposed as knobs.

This explicitly avoids adding an hour-level prefix to the block path.
The benefit such a prefix would give (bounded recovery scan after a
Valkey outage) is already provided by UUID v7 + `start-after`, while
the costs (smaller compaction unit, more leases, more cursor rows)
are real. Prefer the cheaper mechanism we already have.

## D-017: Bucket pool with automatic sealing, from v0.1

**Date:** 2026-05-26
**Status:** accepted

A scry deployment is configured with an *ordered list of buckets*,
not a single bucket. Writers always upload to the earliest open
bucket. When a bucket's tracked `total_bytes` exceeds `max_bytes`,
the first writer to notice seals it (via a single global seal lease
and a `_sealed` marker object) and peers route to the next bucket.
Sealed buckets are still read and compacted; drained buckets (sealed
+ zero blocks remaining) are surfaced to the operator for removal.

This addresses two real constraints: hard provider limits (Hetzner's
100 TiB/bucket ceiling) and degrading full-walk performance at large
single-bucket populations. Multi-bucket also gives free parallelism
on the 30-min reconciliation scan.

Single-bucket deployments use a list of length one. Default behavior
is identical to a hypothetical single-bucket-only design — operators
who never multi-bucket pay zero added complexity.

We do this in v0.1 (not v0.6+) because the schema seam — `bucket`
column on `blocks`, `buckets` table in the catalog — is cheap now and
expensive after the catalog has been in the field for a year. We
explicitly reject the "ship single-bucket now, migrate later" path
as paying for a benefit we don't get.

Sealing is automatic on the `max_bytes` soft cap, not manual,
because operators shouldn't need to monitor and intervene at the
moment a bucket fills. `max_bytes` should be configured well below
the provider's hard limit (e.g. 90 TiB on Hetzner's 100 TiB) to
absorb in-flight writes that cross the threshold before pub/sub
propagates the seal event.

Multi-bucket-per-signal (one pool per signal, so logs and traces
don't share quota) is a future extension; not in v0.1.

## D-018: Auto-provisioning of buckets from a template

**Date:** 2026-05-26
**Status:** accepted

When the operator opts in via `[storage.template]`, scry creates new
buckets itself rather than requiring config edits. Bootstrap and
pool-extension both flow through the template. Runtime-created
buckets are recorded in the catalog; scry never modifies the
operator's config file.

Name pattern is date-based with collision suffix:
`scry-{installation}-{date:%Y%m}`, falling back to `-2`, `-3`, ... on
collision. Matches the operator's mental model of "this bucket holds
data from around month X."

The next bucket is **pre-provisioned at a 70% watermark**, not at
the moment of sealing. This keeps the seal path free of API calls
that can fail or be slow, and turns `CreateBucket` failures into
calmly-retried background events rather than write-stalling crises.

`CreateBucket` is idempotent — concurrent writers attempting the
same name converge on the same bucket. No lease needed for creation;
only sealing uses the lease.

Bucket-pool discovery for a writer joining late uses, in order:
config seed, peer state from Valkey, and a provider `ListBuckets`
filtered by the template's name pattern. The last is permission-
cheap (one extra IAM action) and removes the need for any custom
pool-coherence protocol.

We **never auto-delete** even drained buckets — destruction of data
is operator-driven. We **never modify** the user's config file —
runtime state lives in the catalog. Both are non-negotiable
guardrails on a system that takes a lot of automated actions.

Required permissions when template is enabled: `s3:CreateBucket`
and `s3:ListAllMyBuckets` in addition to the data-plane ones. If the
operator doesn't want to grant these, they leave `template.enabled =
false` and manage `[[storage.buckets]]` manually.

## D-019: Tiered compaction (L0 → L1 → L2 → L3)

**Date:** 2026-05-26
**Status:** accepted (schema seam from v0.1, policy lands v0.6)

Compaction merges blocks within a level into one block at the next
level up. Targets: L0 ≈ 128 MiB (freshly written), L1 ≈ 1 GiB, L2 ≈
10 GiB, L3 ≈ 100 GiB. Level fan-out is ~8, capping write
amplification at roughly `log_8(total_size_per_day)` — about 3× at
50 TB/month rather than the 5–10× of naïve "merge whenever small."

Size-tiered (not levelled / LevelDB-style) because observability is
append-mostly and size-tiered's slightly worse read amplification
is recovered by our parquet pruning anyway.

The `level` column on `blocks` is added in v0.1 so the policy can
land later without a schema migration. Until then, all blocks are
L0 and "compaction" just doesn't do anything except mark blocks
for promotion when the threshold is crossed.

## D-020: Valkey-as-service-registry + consistent hashing for agent routing

**Date:** 2026-05-26
**Status:** accepted

Agents discover scry servers via a Valkey sorted set
(`scry/servers/<region>`) with TTL-based heartbeats and reaping.
Agent-side selection uses consistent hashing on `agent_id` with
top-3 fallback for live server outages.

Properties: stable affinity (an agent's data concentrates on one
server, not fragmented across many), smooth rebalancing (1/N
churn on server set changes), no central LB required, no DNS
truncation issues.

Alternative discovery backends (k8s/EDS, Consul) are pluggable
via the agent's `[discovery]` config block. Valkey is the default
because we already depend on it for control-plane pub/sub.

DNS round-robin was rejected as the default because it breaks at
~20–30 servers (UDP truncation), has no health awareness, and gives
no stable affinity.

## D-021: Capacity-aware agent assignment via weighted virtual nodes

**Date:** 2026-05-26
**Status:** accepted (policy is v0.7+; mechanism in v0.1 wire and
discovery)

Servers publish a capacity weight along with their registration.
The consistent-hash ring grants a server `weight × base_vnodes`
positions, so higher-capacity servers receive a proportionally
larger share of agents.

We deliberately do *not* implement load-based per-agent steering
("which agent is hot, move it elsewhere"). That pattern is chatty,
prone to thrashing, and rarely worth its complexity. Static
weighting plus large vnode counts give us 90% of the benefit.

Weight is operator-configured initially; auto-derivation from
CPU/network/WAL-throughput headroom is a v0.7+ extension.

## D-022: Deployment topology modes (full / ingest-only / query-only)

**Date:** 2026-05-26
**Status:** accepted

A scry binary can run in one of three modes selected by `[role]`
flags. `full` is the default and is correct up to ~30 instances.
`ingest-only` and `query-only` exist for large deployments where
sizing ingest (CPU + WAL disk I/O) separately from query (RAM +
network) yields meaningful operational wins.

Query-only nodes are stateless beyond their catalog cache; they
register on a separate discovery channel (`scry/queriers/<region>`)
so a query router can pick from them independently of ingest
routing.

This split was added because the design is otherwise symmetric and
adding the role flag costs nothing now but would require careful
threading later. The wire protocol and catalog don't change.

## D-023: Catalog snapshot bootstrap for fast cold starts

**Date:** 2026-05-26
**Status:** accepted (mechanism v0.6+; snapshot writer optional
before that)

A new instance bootstraps its catalog from (1) catalog snapshot in
object storage if present, (2) Valkey tail from the snapshot's
sequence number, (3) full bucket walk as fallback. Snapshots are
written hourly by the instance holding a designated lease and
stored as parquet objects in a known location.

This caps cold-start time at "one snapshot read + recent tail"
regardless of bucket size. Without it, a fresh instance walking
1.2M blocks takes minutes; with it, seconds.

Small deployments can skip the snapshot writer entirely and rely
on the full-walk fallback.

## D-024: Scatter-gather query execution across the worker pool

**Date:** 2026-05-26
**Status:** accepted

Queries fan out across the live query worker pool rather than being
served end-to-end by a single instance. A coordinator (the instance
the client routed to) plans the query, partitions block scans across
workers, dispatches `Execute(partial_plan, blocks)` RPCs over Arrow
Flight, and merges streaming Arrow `RecordBatch`es into the final
result. Workers run the partial plan (filter, project, partial
aggregate); coordinator runs the final plan (merge, final aggregate,
sort, limit).

This is **scatter-gather (MPP-lite), not full distributed query
execution.** Ballista / Trino-style multi-stage execution with
shuffles and distributed joins is rejected as out of scope.
Observability queries are overwhelmingly scan + filter + aggregate,
which scatter-gather handles directly. We get ~95% of the benefit
at ~5% of the complexity.

The key property that makes the design simple: **workers don't
plan, only execute against the explicit block list the coordinator
hands them.** Worker catalog freshness is irrelevant for query
correctness; cold workers serve queries immediately; failed workers
are replaced by reassigning their blocks. This is only possible
because blocks are immutable and content-addressed by full path.

Pre-aggregation pushdown via DataFusion's existing partial/final
`Aggregate` modes is where most of the win lives. For typical
aggregating queries (which is most of them), partial results sent
over the network are 6–7 orders of magnitude smaller than the raw
matched rows.

Threshold for fan-out (~20 blocks) is internal behavior, not a
config knob. Below threshold the coordinator executes locally;
above, it scatters. Point lookups (trace-by-id) forward the whole
query to one worker by hash with no merge.

Worker pool discovery uses the same Valkey-sorted-set mechanism as
agent → ingest server discovery, on a separate channel
(`scry/queriers/<region>`). A `full` node appears in both
registries; `ingest-only` only in ingest; `query-only` only in
queriers.

Arrow Flight is the chosen transport: zero-copy receive, designed
for this exact use case, already integrated with DataFusion.

Implementation is a v0.6+ milestone (after v0.5 metrics ships), but
the design lands now so coordinator/worker split, partial/final
plan threading, and the queriers registry channel are baked in
from the start.

## D-025: Per-block postings index + intra-block sort for metrics

**Date:** 2026-05-26
**Status:** accepted (schema seam in v0.1, full implementation in v0.5)

Metrics blocks get treatment beyond the generic record/storage
layer: a per-block postings index (`<block>.postings.parquet`)
mapping `(label_name, label_value) → series_fingerprints`, plus
intra-block sort by `(series_fingerprint, ts)` so that
fingerprint-based row-group pruning is effective.

The combined pruning hierarchy for metric queries:

1. Catalog → blocks in time range (ms).
2. Bloom → coarse "might this block contain this label?" (μs/block).
3. Postings → exact series fingerprints in this block matching the
   label predicate (ms/block).
4. Parquet row-group min/max on `series_fingerprint` → skip ~99%
   of row groups within matched blocks.
5. Parquet page index → skip pages within matched row groups.

Without postings + intra-block sort, the bloom-only approach
catastrophically degrades past ~500k active series because (a)
common labels defeat the bloom and (b) time-ordered rows defeat
intra-block pruning. With them, scry's metrics layer comfortably
targets the 30–60M-active-series envelope.

Sized concretely: at 60M active series with ~50k distinct (label,
value) pairs globally, per-block postings files are 100 KB to a few
MB — a small fraction of the main parquet's size.

Series fingerprint is xxh3-64 of the canonicalised label set. At
60M series, birthday-collision probability is ~10⁻⁵, acceptable; the
parquet rows carry the full label set so collisions are
post-hoc detectable.

Other signals (logs, traces, profiles) do not use postings; their
query patterns don't benefit. Logs are time + label + substring
search; traces are by trace-id; profiles are by `(profile_type,
time_range)`. Bloom-only is sufficient for all three.

The `has_postings` and `postings_size_bytes` columns are added to
the `blocks` table in v0.1 so the index can land in v0.5 metrics
work without a schema migration. The `.postings.parquet` sidecar
path is reserved in the block layout from v0.1.

Optional cardinality safeguards (`max_series_per_metric_name`,
`max_total_active_series`, per-label cardinality-explosion
exclusion from the index) are *opt-in* — disabled by default,
configurable for deployments worried about runaway exporter
cardinality.

This decision resolves the last remaining "asterisk" on the metrics
pillar from earlier scaling analysis. The metrics ceiling is now
designed-for, not unknown.

## D-026: Memory and CPU are not free — resource discipline as a first-class principle

**Date:** 2026-05-26
**Status:** accepted

Resource discipline is added as Guiding Principle #6, raising it
from an implicit property of various design choices to a stated
rule that every future addition must justify itself against.

The principle has five concrete implications, all already
visible in the existing design but not previously named together:

- **Bounded by construction, not by tuning.** WAL caps RAM at the
  current building block. LRU caches are byte-bounded. Scatter-
  gather's coordinator memory is bounded by group keys.
- **Backpressure over buffering.** Upstream stops when downstream
  is slow; pressure surfaces where reasonable, not in RAM growth.
- **Sketches over sets.** HyperLogLog for distinct counts, bloom
  filters for membership, count-min for frequency. Bounded
  approximation replaces unbounded materialization.
- **Per-query memory budgets** at workers, enforced via DataFusion's
  `MemoryPool`. Queries that would exceed budget spill to disk or
  fail with a clear error. The worker keeps serving other queries.
- **Streaming over materialization.** Partial aggregation,
  Arrow Flight streaming, parquet row-group iteration — wherever
  incremental beats batch.

This is the principle that most concretely distinguishes scry
from the Grafana stack, which assumes Grafana-Cloud-style
autoscaling infra where "throw memory at it" is the response to
most failure modes. **scry is designed for known, bounded
resource envelopes on hardware you own**, not for elastic clouds
where memory is a slider.

The principle was articulated after the design was largely
complete, but auditing what we have shows we'd already been
following it everywhere except one place: per-query memory
budgets at workers. That gap is closed by the new "Per-query
memory budgets" subsection in Query, with a configurable
`[query]` block (`memory_per_worker`, `memory_per_query_max`,
`spill_dir`, `spill_disk_max`).

The cost of stating this principle now is zero — nothing in the
design changes. The benefit is that future contributions
(features, optimisations, refactors) get evaluated against the
explicit bound, so we don't drift back into "we'll tune it later"
thinking that makes operators' lives hard.

## D-027: Resource isolation between workloads and signals

**Date:** 2026-05-26
**Status:** accepted

The single-binary architecture (D-001) means ingest, query,
compaction, retention, and four signals all share one process.
That's an operational win — one config, one set of metrics, one
deploy — but contention between those workloads is now our
problem to solve rather than the kernel's. The Grafana stack
side-steps this by splitting workloads into separate services
that can be scaled and resource-bounded independently; we keep
the unified process and enforce isolation inside it.

Five mechanisms, all reflected in the new "Resource isolation"
section of ARCHITECTURE.md and the corresponding config blocks:

- **Named Tokio runtimes per workload class** (`query`, `ingest`,
  `background`, `control`). Cross-runtime calls go through
  channels. A pegged compaction loop cannot stall query workers
  because they're on different schedulers.
- **Named memory pools with hard caps** (`query`, `caches`,
  `wal_builders`, `ingest_buffers`). A pool that hits its
  ceiling does not steal from another — it spills, evicts, or
  applies backpressure. The process cannot OOM from one
  subsystem saturating, because every allocator has a named
  home with a known cap.
- **Per-signal WAL subdirectories.** Each signal gets its own
  segment sequence so fsync on a fat trace segment doesn't
  delay a metric append, and a stuck logs builder cannot pin
  trace segments.
- **Token-bucket fair scheduler across signals at ingest.**
  Default is equal-weight fair share (no effect under normal
  load, prevents monopolisation under contention); explicit
  byte-rate caps and `unlimited` exemptions are configurable.
- **Compaction throttled by self-observed query P99.** Instead
  of operators sizing compaction parallelism in advance, each
  server tracks its own rolling P99 query latency and pauses
  new compactions when latency exceeds a threshold. Reactive,
  not predictive, but it has the "no knob" property: compaction
  uses whatever headroom queries leave it.

The compaction throttle deserves a note on the decision itself.
Two reasonable options exist: a *static* concurrency cap, or a
*dynamic* feedback loop on observed latency. A combined "static
ceiling + dynamic backoff under the ceiling" is technically
strictly more conservative, but it forces operators to size the
ceiling — which is exactly the kind of "you must understand and
tune this" knob the project exists to avoid. The dynamic-only
path has one knob (`pause_if_query_p99_above`) whose meaning
("how much query latency are you willing to trade for faster
compaction catch-up") is a product decision, not a hardware
sizing exercise. We accept the worst case where idle servers
might run a lot of parallel compactions; bound that with a small
`max_concurrent` floor (default 2) sized to avoid saturating
object-store connection pools rather than to throttle CPU.

The cost of this whole section is real: more config surface
(`[runtime]`, `[memory]`, `[ingest.rate_limits]`, `[compaction]`),
more code to keep workloads on the right scheduler, and a P99
tracking loop with its own correctness properties. It's still
within the "one screen of config" target, and every block has a
direct user-visible failure mode it prevents.

The alternative we rejected: rely on cgroups and the OOM killer
as the backstop. That works in the abstract — Linux is happy to
kill a process that misbehaves — but a server that dies during a
compaction is one that has to recover its WAL, re-warm its
caches, and re-establish its place in the worker pool, all of
which add latency to the queries the kill was supposed to
protect. Better to fail at the subsystem level (a single query
spills or fails; a single ingest batch gets backpressure) than
at the process level.

## D-028: Profiling and performance as a development principle

**Date:** 2026-05-26
**Status:** accepted

Added as Guiding Principle #7. Paired with D-026 (resource
discipline): #6 says "stay within the budget"; #7 says "and be
fast enough within it." Neither holds up without the other —
bounded memory doesn't help if a query takes ten minutes, and a
fast query that OOMs the worker isn't fast.

Concretely:

- Hot paths ship with Criterion benchmarks that run in CI.
  Regressions are bugs, not metrics drift.
- Flamegraphs are checked into `bench/baselines/` so regressions
  are visible as a diff. Without checked-in baselines, "the
  flamegraph looks weird" is unfalsifiable.
- Per-item allocation in hot loops is treated as a defect class,
  not a style preference. The pattern shows up repeatedly across
  hot-loop code (and is called out at length in CLAUDE.md);
  baking it into the principles means every PR review can cite it.
- The boundary between "ours to profile" and "trust the engine":
  DataFusion's execution layer is treated as a black box that
  does the right thing; the glue we write around it (projection
  construction, postings application, scatter-gather merge) is
  not. That's where the profiling effort goes.
- Stale benchmarks get deleted, not preserved. A benchmark that
  no longer reflects the real workload creates false confidence.

We do not adopt a hard "no performance regressions ever" policy
— sometimes the right design is slower in microbenchmarks and
better in production (e.g. fewer allocations at the cost of one
extra index). The policy is "regressions get *noticed* and
*argued*," not "regressions get rejected."

The cost is real: maintaining benchmarks is work, and CI time
goes up. The alternative is the classic "ship, profile when
users complain" loop, which for an observability system means
the users complaining are the ones whose own observability is
broken. We'd rather pay the development tax.

## D-029: v0.1 storage layer — minimum viable scope

**Date:** 2026-05-26
**Status:** accepted

The full storage layer in `ARCHITECTURE.md` (bucket pool, sealing,
Valkey convergence, signal-specific paths, postings index, catalog
snapshots) is too much to land in one milestone. v0.1 ships the
**smallest pipeline that exercises the architecture end-to-end**:
one dummy record type, one bucket, one writer, no signals, no query.
Details in [`v0.1-storage.md`](./v0.1-storage.md).

Three sub-choices pinned here because they're the language-level ones
future readers will want the rationale for:

- **Object-store client: apache `object_store` (arrow-rs).** Speaks
  S3-compatible out of the box (works with Garage), includes a local
  filesystem backend for unit tests, and means we don't write S3
  retry / multipart / signing logic ourselves. The cost is one more
  large dependency and an opinion about async-trait-shape we don't
  fully control. Acceptable; the alternative (rolling our own `trait
  ObjectStore` over `aws-sdk-s3`) is more code we'd have to keep
  correct against every provider's quirks.

- **SQLite client: `rusqlite` (bundled feature).** Synchronous, no
  compile-time SQL checks, no `.sqlx/` cache to commit, no system
  sqlite required. The catalog is four tables and a handful of
  queries; `sqlx`'s compile-time guarantees aren't worth the build
  complexity at this size. The catalog API hides the choice — we
  can swap to `sqlx` later if a real reason appears.

- **Crate split: four crates per concern (`scry-objstore`,
  `scry-wal`, `scry-block`, `scry-catalog`).** Each owns one piece
  of the architecture, none depends on another except through narrow
  type seams. Composition lives in the existing `noise-sink` for
  v0.1; an eventual `scry-server` crate gathers them in v0.2 when
  the first real signal arrives. The alternative — a single
  `scry-storage` crate with submodules — is fewer Cargo.tomls but
  worse for isolated testing and harder to reason about ownership
  in. Four small crates is the right grain.

The dummy record itself (`{ ts_unix_nano, key, value }`) is a v0.1-only
artefact. It does not appear in any wire-protocol decision; the
spewer reuses the existing `Batch` frame with a `Signal::Dummy = 0xFE`
sentinel that is removed when real signals come online (0xFF was
already taken by `SIGNAL_ALL` in `FlowControl`).

## D-030: v0.1 storage layer — complete

**Date:** 2026-05-26
**Status:** accepted

The pipeline described in D-029 is in. `scripts/smoke.sh` is the
scripted exit criterion: it empties the dev Garage bucket, runs
noise-sink (`--storage --wal-dir --catalog`), sends a known number
of dummy batches through noise-spewer (using `--max-batches` for an
exact count — `--rate × --duration` is off-by-one in practice), then
runs `scry-list` against a fresh empty catalog and asserts that the
reconciled row count equals exactly the number of records sent and
that at least one block landed. The smoke run at `--max-batches 2000`
(× 256 records/batch = 512,000 records) passes with `total_rows=512000
blocks=1`.

What that proves, in architecture terms:

- The wire path decodes a `DummyBatch` correctly under zstd.
- The WAL durability boundary works in both directions: a SIGKILL
  mid-stream leaves the most recent few records lost (consistent
  with the "fsync on rotation, not per record" doc), but everything
  earlier replays into a fresh block on next start.
- The block builder produces a parquet that round-trips through
  `object_store` to Garage, sorted by `ts_unix_nano`, with a sidecar
  that's parseable as `BlockMeta`.
- The catalog can be **rebuilt from the bucket alone**
  (`reconcile_from_bucket`). That's the property that lets multi-
  writer work later without coordination, and v0.1 demonstrates it
  with one writer and three blocks across separate process runs.

What's deferred to v0.2 (still applies as written in
`v0.1-storage.md § Open questions parked for v0.2`):

- Label-fingerprint bloom in the catalog `fingerprint BLOB` column —
  decided when the first signal with labels lands.
- WAL replay across `(signal, day)` boundary — no day boundary in
  v0.1 because every record is "now".
- Signal-specific block builders — likely a trait per signal that
  produces a `RecordBatch`; details when signal #2 arrives.
- Whether `scry-server` is its own crate or a binary inside
  `scry-storage` — defer until composition pressure shows up.

`Signal::Dummy = 0xFE` is the only piece of v0.1 that goes away when
real signals land. Everything else (WAL framing, sidecar schema,
catalog schema, object-storage path layout) is forward-compatible.

## D-031: Query daemon speaks binschema, not Arrow Flight

**Date:** 2026-05-27
**Status:** accepted (reverses the client↔daemon portion of D-024)

The v0.3 query daemon (`scry-queryd`) speaks the same length-prefixed
binschema framing pattern as ingest, not Arrow Flight. `QueryFrame`
is defined in `proto/query.schema.json` alongside the existing
ingest schema; the wire shape is `client → server: QueryRequest`
followed by `server → client: SchemaMsg, BatchMsg*, EndOfStream |
StreamError`. The Arrow IPC payload itself (schema + record batches)
is unchanged from D-024 — binschema is purely the envelope. We
keep zero-copy decode (the client feeds `arrow_ipc::reader::Stream
Decoder` directly), drop `arrow-flight`/`tonic`, and run one
framing layer across the product instead of two.

What we keep:
- Same TCP transport pattern as ingest. One framing layer in the
  codebase, one set of frame helpers (`scry-proto::framing::{
  read_frame, write_frame}` generalised over a `Framed` trait).
- The Arrow IPC payload itself, byte-for-byte. `IpcDataGenerator`
  on the server, `StreamDecoder` on the client.
- Per-batch streaming, mid-stream error mapping (DataFusion
  `ResourcesExhausted` → `StreamError(QUERY_ERR_RESOURCES)`),
  `scan_complete` observability surface unchanged.

What we lose (acknowledged, deferred):
- Plug-and-play with Arrow-native tools (`pyarrow.flight`,
  `datafusion-cli --flight`, `arrow-js`). No current caller needs
  them; if one shows up we can re-introduce a Flight gateway in
  front of the binschema daemon later.

**Scope.** This decision covers the client↔daemon transport (CLI
talking to a single `scry-queryd`). The worker↔coordinator transport
inside scatter-gather (D-024) is still hypothetical — v0.6+ work —
and will be re-decided at that time. The binschema migration here is
evidence in favour of also doing worker↔coordinator on binschema for
the same one-vocabulary reason, but that's not a commitment.

The migration also surfaced a real gap in binschema: the Rust
generator emits `NotImplemented` for `optional` fields inside
discriminated_union variants. We worked around it with explicit
`*_present: uint8` companion fields in `QueryRequest`; the gap is
filed for the binschema project to fix upstream. Doing the migration
exposed this, which is one of the reasons we did it now rather than
waiting.

## D-032: Logs as the second real signal (v0.4 step 1)

**Date:** 2026-05-28
**Status:** accepted

Until v0.4 there was exactly one fully-implemented signal end-to-end
(metrics: ingest → block → catalog → query daemon → CLI, plus the
postings cache and the binschema query transport). Until a second
signal exists, every "signal-agnostic" boundary in the codebase is
only ever exercised in one shape — which is to say, untested. This
step lights up logs as the second real signal specifically to force
out the abstractions that had been hardcoded "metrics" everywhere.

The intent here is architectural validation, not feature parity with
the logs ecosystem (Loki, ClickHouse, Elastic). v0 logs answer
"what entries match these stream labels in this time window, plus
optionally arbitrary SQL on the resulting table" — that's enough to
exercise every per-signal seam.

Four design choices, recorded so the v0.5/v0.6 work doesn't
re-litigate them:

1. **Log indexing mirrors metrics.** Postings sidecar on
   `LogStream.labels` only — service, host, env — playing the same
   role as a metrics series-label inverted index. Per-entry attributes
   (`LogEntry.attributes`: trace_id, status, …) become a flat
   `Map<Utf8,Utf8>` column on the main parquet, queryable through SQL
   but not pushdown-eligible at the postings layer. This is the same
   "per-series indexed, per-sample not" split metrics has, intentionally
   — per-entry indexing is a different problem (per-entry attribute
   cardinality is unbounded) and not blocking v0.4.

2. **Body-substring search is deferred.** `body LIKE '%pat%'` works
   today, but as a full column scan after time-range + label pruning.
   Real substring / phrase / RE2 search will be a tantivy-backed phase
   later (tantivy is already used elsewhere in the codebase and is
   strong at this). Deliberately staged: v0.4 step 1 proves the
   two-signal shape; the indexing answer can be its own decision when
   we have a real query mix to size against. **(Superseded by D-035: v0.7
   shipped full-text as a scan path + inline bloom skip sidecar, not a
   tantivy inverted index.)**

3. **Duplicate-first for signal-divergent code; share only the
   genuinely-shared envelope.** `LogsBlockBuilder`, `LogsTable`, the
   per-signal `decode::logs` adapter, and the postings-resolve dance
   are all parallel-and-similar to their metrics counterparts rather
   than abstracted behind a "signal-shaped trait." This is the right
   v0 shape — once logs picks up body-search resolution, the
   builder and table provider will diverge enough that an early
   abstraction would have to be rewritten anyway. *But* the
   `(matchers, ts_min, ts_max)` query envelope is genuinely the same
   shape for both signals today, and the duplication would look like
   a bug — so that one struct is shared (renamed from `MetricsQuery`
   to `Query` in `scry-query::lib`). When a signal diverges, `Query`
   either grows new optional fields (everyone ignores what they don't
   need) or splits into a signal-tagged enum; today the share is
   honest.

4. **Wire dispatch via an explicit signal byte.** `QueryRequest`
   gained a `signal: uint8` field (required, not present-gated; 0
   is not a valid signal and the server rejects it with
   `QUERY_ERR_BAD_REQUEST`). The CLI grew `--signal logs|metrics`
   defaulting to `metrics`. The `Signal` enum in
   `scry-proto::constants` already had the byte values from the
   ingest path (`Metrics=1, Logs=2, …`) so the same constants serve
   both directions.

The single non-trivial architectural change this step required was a
new `all_fingerprints: Option<Vec<u64>>` field on `BlockMeta`. The
empty-matcher postings fallback used to read `meta.series_types`
(metrics-specific, carries counter-vs-gauge metadata). That doesn't
generalise — logs has no per-stream type metadata. `all_fingerprints`
is the signal-agnostic shape both block builders populate, and
`scry-query::postings::resolve_fingerprints` now drives off it. The
old `series_types` field stays populated for metrics blocks (type-
aware queries don't exist yet but will) but is no longer the
empty-matcher read path. *(Superseded 2026-12: a query without matchers
applies no fingerprint filter, so it no longer reads either list.)*

The catalog (`signal` is just a column; index already covers
`(signal, date, ts_min, ts_max)`), the WAL (subdirectory is keyed off
`B::SIGNAL` of the pipeline's block builder type), `scry-list`, the
postings cache (keyed by block UUID, globally unique), and the
ingest server's `Pipeline<B>` generic all needed zero changes — every
abstraction that was claimed to be signal-agnostic actually was.
That's the exit criterion this step was set up to test, and it
passed.

## D-033: v0.4 logs vertical — complete

**Date:** 2026-05-28
**Status:** accepted

The logs signal described in D-032 is in, end to end, and sealed by the
same `scripts/smoke.sh` that sealed v0.1/v0.2 — extended with a **query
round-trip leg**. The script now, for `SIGNAL=logs`, `metrics`, and
`both`, reconciles a fresh catalog from the bucket and then drives it
through `scry-query --signal <sig>` (implicit `SELECT * FROM <table>`,
stream-drained), asserting the scanned row count equals exactly the
sink-accepted count for that signal. v0.1 only proved *bytes landed in
the bucket*; v0.4's headline is *querying logs back*, so the seal proves
the full `ingest → WAL → block → bucket → catalog → DataFusion query`
loop is loss-free for both signals through one shared plumbing.

What that proves, in architecture terms, on top of D-030:

- The per-signal postings sidecar (`build_postings` / `encode_postings`)
  works identically for logs' stream labels and metrics' series labels —
  `SIGNAL=both` lands ≥1 block of each with a non-empty postings file.
- The shared `(matchers, ts_min, ts_max)` `Query` envelope (D-032) and
  the `signal: uint8` wire byte route to the right table provider
  (`LogsTable` vs `MetricsTable`) and read back the right rows.
- The `all_fingerprints` empty-matcher fallback on `BlockMeta` (the one
  non-trivial new field D-032 needed) drives correctly for a signal with
  no per-series type metadata.

Two things were *not* required by v0.4 but landed during it, triggered by
running the live saturation harness against the new logs path: the live
stats endpoint (`/stats.json` + bottleneck classifier) and a chain of
ingest-throughput work — lock-free WAL segment release, an 8-way sharded
ingest pipeline, a contiguous-sort metrics encode, decode-out-of-lock +
column merge, and tunable/adaptive block compression (`--compression
dense|fast|auto`). These are performance, not signal scope; they're
captured in their own commits, not gated on this seal.

Deferred from v0.4 to later, unchanged:

- **Body-substring search** for logs — deferred to v0.7. v0.4 logs query is
  label-predicate + time-range only. *(Shipped in v0.7 as a bloom skip path,
  not a tantivy index — see D-035.)*
- **Profiles payload schema** (native pprof vs. denormalised
  one-row-per-sample) — see Deferred / open; decide as v0.5/v0.6 design
  starts.

## D-034: traces + profiles query verticals (v0.5 / v0.6) — complete

**Date:** 2026-05-29
**Status:** accepted

scry stored all four signals before it could query all four. Traces and
profiles ingest + block storage landed ahead of their query paths (the
traces/profiles `BlockBuilder`s + the `scry-gateway` foreign-protocol
push front-end shipped as unnumbered milestones between D-033 and here),
so for a window the catalog held traces/profiles blocks that no query
table could read — `query_service.rs` accepted only `Signal::Metrics |
Signal::Logs`, and `scry-query --signal` rejected the rest. This decision
lights up the **query** side for both and renumbers the roadmap to a
storage-then-query split: **v0.5 = traces query, v0.6 = profiles
retrieval query.**

**Scope, traces (v0.5):**

- `SELECT *` round-trip + the shared `(matchers, ts_min, ts_max)` `Query`
  preselect, plus a dedicated **`--trace-id <hex>`** by-id lookup (a new
  `trace_id: Option<[u8;16]>` field on `Query` and a `trace_id` bytes
  field on the wire `QueryRequest`; empty = absent, same sentinel as
  `sql`). The block is sorted by `trace_id`, so the by-id equality on the
  `FixedSizeBinary(16)` column prunes via row-group min/max stats.
- Promoted resource columns (`service.name`, `service.namespace`,
  `deployment.environment[.name]`) are first-class `--matcher` targets;
  any other matcher key is **rejected up front** (pointing the user at
  `--sql`) rather than silently ignored, which would over-return rows.

**Scope, profiles (v0.6):** retrieval only — select profile rows by time
(and, via `--sql`, by label against the `labels` Map) and stream them
back including the raw pprof `data` blob, loss-free like logs. Label
matchers are rejected up front for the same reason as traces' unknown
keys.

**No postings for either.** Unlike metrics/logs, traces/profiles blocks
carry no postings sidecar (`has_postings = false`). Their query modules
(`crates/query/src/{traces,profiles}.rs`, mirroring `logs.rs`) skip the
postings resolve entirely; matcher / trace-id / time filters become
DataFusion **row-filter predicates** pushed into `ParquetSource`
(`with_predicate` + `with_pushdown_filters(true)`), and row-group
statistics do the pruning. The query-side schemas reuse the block
writers' `main_schema()` verbatim, so the registered table type can never
drift from the on-disk parquet type.

**Seal.** `scripts/smoke.sh` now runs its query round-trip leg for
`SIGNAL=traces` and `SIGNAL=profiles` (and all four under `SIGNAL=all`):
reconcile a fresh catalog, drive `scry-query --signal <sig>`, assert the
scanned row count equals the sink-accepted count. For traces it
additionally picks the densest `trace_id` from the landed block (hex via
DataFusion's `encode()`) and asserts a `--trace-id` lookup returns
exactly that trace's spans — proving the predicate prunes, not just that
the count happens to match. The remote (`scry-queryd`) path is covered by
`crates/server/tests/query_e2e.rs::traces_round_trip`, which proves the
`Signal::Traces` daemon dispatch and that `trace_id` survives the
binschema wire round-trip into a server-side prune.

**Profiles payload schema — decided.** The "native pprof vs. denormalised
one-row-per-sample" open question (below, from v0.4) is resolved in favour
of **one row per profile blob with the pprof carried as an opaque
`Binary` column** (`ts_unix_nano`, `duration_nano`, `labels` Map,
`format` u8, `data` Binary). Rationale: nothing in scry parses pprof yet,
and retrieval round-trips the blob untouched.

**Flamegraph aggregation — deferred.** Parsing pprof and merging stacks
over a time range into a flame-tree is explicitly *not* in v0.6. Grafana's
flamegraph panel renders *pre-aggregated* data — the Pyroscope/Phlare
backend parses pprof and merges stacks server-side; the UI never parses
raw pprof. So aggregation is backend/query work, but with no UI and no
query language consuming it yet, retrieval is the useful step. Aggregation
becomes its own stage (needs a pprof-parser dep + the nested-set output a
UI consumes) when something consumes it.

Deferred elsewhere: full-text/body-substring logs search (v0.7 — shipped, see
D-035), PromQL (demoted; own-UI removes the Grafana-compat driver),
compaction/retention (v0.8).

## D-035: full-text log search — scan path + inline bloom skip sidecar (v0.7)

**Date:** 2026-05-29
**Status:** accepted

**Supersedes the "tantivy-backed phase" framing in D-032 point 2 and
D-033's deferred-items list.** Those decisions deferred body-substring
search to "a tantivy-backed phase later." When v0.7 came up for design we
revisited that and chose a different shape — driven by a roadmap change:
PromQL was the original v0.7, justified by Grafana compatibility, but scry
now has its own query UI (the `desktop/` Tauri app), which removes the
Grafana-compat driver. Full-text log search ("grep the bodies") is the more
valuable logs operation, so it takes v0.7 and PromQL is demoted.

The mechanism is **not** a stored inverted index (tantivy / Elasticsearch
style). It is a **scan path accelerated by a per-block bloom skip
sidecar**:

- **Storage.** Bodies stay where they already are — the `body` Utf8 column
  in the logs main parquet (zstd, Loki-class ~0.1× raw). Each block gains
  one extra sidecar object, `<uuid>.body.bloom`, alongside the existing
  postings sidecar. The bloom runs ~1–3% of body size at the default 1%
  FPR, so total storage is roughly an order of magnitude below a full
  inverted index.
- **Query.** `body LIKE '%pat%'` was reachable in v0.4 only via hand-written
  `--sql`, as a full column scan. v0.7 adds a first-class surface
  (`Query::body_contains`, the `--grep` CLI flag, a `body_contains` field on
  the wire `QueryRequest` — empty = absent, the same sentinel convention as
  `sql`/`trace_id`). The bloom lets a query *skip whole blocks* that cannot
  contain the term before any parquet (or even postings) I/O, so selective
  searches beat a Loki-classic full-window scan.

**Why a hand-rolled bloom, not a crate or tantivy.**

1. **One-sided error is exactly the correctness property we need.** A bloom
   yields false positives (a wasted scan) but **never** false negatives
   (never drops a block that matches). The exact `contains(body, pat)`
   predicate stays in the scan as the backstop on survivors, so the bloom
   is a pure accelerator — a stale, missing, or unparseable bloom can only
   cost a scan, never a result. Every failure path (`body_bloom`,
   `bloom_cache`) resolves to "keep the block."
2. **Built offline from the complete body set at seal time.** Because the
   block builder sees every body, it sizes each filter optimally for its
   exact distinct-gram count (`m = -n·ln p / (ln2)²`, `k = (m/n)·ln2`,
   `p = 1%`) and the bloom exists the instant the block does — no
   recent-data gap like Loki's out-of-band bloom-compactor, and no extra
   service (fits the single-binary thesis).
3. **`unsafe_code = "forbid"` workspace-wide** rules out most bloom crates;
   we already depend on `twox-hash` for fingerprinting. The filter is ~60
   lines (`crates/block/src/bloom.rs`): byte-trigram tokenization,
   Kirsch–Mitzenmacher double-hashing (`g_i = h1 + i·h2` from two seeded
   xxh3 hashes), a `magic|version|ngram|k|m_bits|bitset` serialised form.

**Tokenization: byte-level trigrams (n=3), case-sensitive** — chosen to
match the `contains` predicate's semantics exactly, which is what makes the
superset guarantee hold: if a pattern P (len ≥ 3) occurs in a body, every
trigram window of P was inserted, so all of P's grams test present and the
block is kept. Patterns shorter than 3 bytes can't be trigrammed →
`contains_pattern` returns `true` (the bloom can't rule them out) → those
blocks are scanned. Regex / case-insensitive / phrase search are future
work.

**Granularity: per-block**, mirroring the postings sidecar and slotting into
the same `build_logs_table_from_candidates` prune loop. Per-row-group
granularity is a documented future refinement.

**Catalog.** `BlockMeta` gained `has_body_bloom: bool` and
`body_bloom_size_bytes: Option<u64>` (mirroring `has_postings` /
`postings_size_bytes`); the catalog table gained the matching columns. Fresh
schema, no migration (Rule #8 — smoke wipes the catalog).

**Caching.** A `BloomCache` (`crates/query/src/bloom_cache.rs`) mirrors the
postings cache — byte-budgeted, LRU, single-flight, keyed by block UUID —
but with its own budget (`SCRY_BLOOM_CACHE_BYTES`, default 64 MiB) so cheap
blooms aren't evicted by larger postings. The daemon constructs one at
startup beside the postings cache and logs per-query hit/miss deltas in
`scan_complete`; the one-shot CLI passes `None` and takes the direct fetch
path. A cached `None` records "this block has no usable bloom" so a
known-bad block isn't re-fetched every query.

**Seal.** `scripts/smoke.sh` (logs / both / all) now asserts (a) every logs
block carries a `body.bloom` sidecar (`has_body_bloom = 1`,
`body_bloom_size_bytes > 0`); (b) a `--grep <token>` query returns *exactly*
the same row count as an un-accelerated `body LIKE '%token%'` scan — the
"skip never loses a match" equivalence on a real bucket; (c) a `--grep` of
an absent token prunes to zero rows. The no-false-negative property is
additionally proven exhaustively over random bodies in
`crates/block/src/bloom.rs` unit tests and the skip≡scan equivalence in
`crates/query/tests/logs_end_to_end.rs::logs_body_contains_bloom_skip_equals_scan`.

**Future storage optimization, noted:** binary-fuse filters would be ~30%
smaller for immutable data; deferred, the classic bloom is simpler and the
sidecar bytes are already a small fraction of the block.

## D-036: size-tiered compaction — single-instance, DataFusion sort-merge (v0.8)

**Date:** 2026-05-30
**Status:** accepted

Every milestone through v0.7 only ever *writes* immutable blocks; nothing
reorganises them. A busy writer fans out into many small L0 blocks (one per
WAL rotation per shard), and every query opens all of them — object count
and per-block metadata load grow without bound. v0.8 closes that loop with
**compaction**: merge many small same-level blocks into fewer larger ones.
The full design (tiered levels L0→L3, size-tiered policy, per-merge
sequence, per-partition object-store leases) already lives in
`ARCHITECTURE.md § Compaction`; this decision records the **single-instance
subset** that shipped, and what was deliberately deferred.

**Scope shipped.** Size-tiered merge + the supersede→grace→delete lifecycle,
as a standalone `scry-compact` tool (engine = `scry-compact` lib, CLI =
`--once` one pass / `--watch` loop). **Not** shipped: the distributed
object-store lease (v0.8 is one compactor), retention/TTL reaping, and the
in-`scry-ingestd` background loop — all deferred, listed below.

**Decisions, with rationale:**

- **Standalone tool first.** The engine is a library so the eventual
  in-daemon background loop reuses it verbatim; the CLI mirrors `scry-list`
  (construct store + catalog from `SCRY_OBJSTORE_*`, run to completion).
  Shipping the tool first keeps compaction operable and testable in
  isolation before it's wired into the long-running daemon.

- **Size-tiered, fanout 8, L3 ceiling.** A `(signal, date, level)`
  partition with ≥ `fanout` blocks merges its `fanout` *smallest* into one
  block at `level + 1`. Size-tiered (vs levelled) bounds write
  amplification to ~`log_fanout(total)` rewrites per byte, which suits
  append-mostly observability data. `max_level` (default 3) stops merging
  past L3, where individual parquet files get large enough that
  random-access reads suffer. One merge per partition per pass keeps a pass
  bounded and predictable; repeated passes (or `--watch`) converge a
  backlog.

- **DataFusion sort-merge, not hand-rolled k-way.** The merged main parquet
  is the K inputs read back via `read_parquet` and re-sorted by the
  signal's sort key with `ORDER BY`, streamed (and spilled to disk under
  memory pressure) into a new parquet. This reuses the query crate's
  object-store registration pattern and never holds the whole partition in
  RAM. A hand-rolled streaming k-way merge over the already-sorted inputs
  would cut the re-sort cost, but DataFusion's spilling sort is correct and
  bounded today; the k-way merge is a noted later optimisation. **One
  subtlety:** the merge `SessionContext` sets
  `parquet.schema_force_view_types = false`, because DataFusion otherwise
  reads string columns back as `Utf8View` — which both breaks the
  body-column downcast (for the bloom rebuild) and would make the merged
  block's schema differ from a freshly-written L0 block. The merged block
  must be schema-identical to an L0 block so every reader treats it the
  same.

- **`superseded_by IS NULL` is the safety mechanism.** The single change
  that makes compaction safe for *all four* query signals is `list_blocks`
  filtering `WHERE deleted_at IS NULL AND superseded_by IS NULL`. The
  per-merge lifecycle is: merge → `insert_block(merged)` →
  `mark_superseded(inputs, merged)` → (grace) → delete input objects →
  `delete_blocks(inputs)`. The instant step 3 commits, queries read the
  merged block and skip the inputs — *atomically, before any object is
  deleted*. That's what lets the grace period default to **0** for the
  single-instance tool: there's no window where both the merged block and
  its inputs are live. A non-zero `--grace` only matters once a *concurrent
  reader* might be mid-scan against an input it listed before the
  supersede; that's the multi-instance follow-up's concern.

- **`level` promoted into the `meta.json` sidecar.** The catalog is derived
  state (reconcilable from the bucket), so the block's level must live in
  the sidecar or a reconcile would demote every compacted block back to
  L0. `BlockMeta` gains `#[serde(default)] level: u32` (old sidecars
  deserialise to 0); `insert_block` writes it; `row_to_entry` reads it
  back. `series_types` and `all_fingerprints` remain sidecar-only (not
  promoted to catalog columns) — the merge rebuilds them and the reconcile
  path already ignores them.

- **Sidecars rebuilt, not copied.** postings (metrics/logs) are the union
  of the inputs' postings, re-sorted/deduped via the shared
  `scry_block::postings` encode/decode (lifted out of the logs/metrics
  builders so all three call one implementation); the logs body bloom is
  re-accumulated from the merged body column during the same streaming pass
  via a new streaming `BodyBloomBuilder` (memory stays bounded to the
  distinct-gram set); metrics `series_types` is unioned from the inputs'
  `meta.json`. `all_fingerprints` is the distinct fingerprint set
  accumulated during the stream. traces/profiles carry no sidecars.

**Why a stale-lease double-merge is harmless (forward-compatibility).**
Blocks are immutable and content-addressed under a compactor `writer_id`,
and meta.json is uploaded *last* (the "block exists" signal for reconcile).
If a merge dies partway, the worst case is an orphaned merged block the next
pass treats as just another input at its level — correctness is never at
risk. This is exactly the property the multi-instance lease relies on, so
v0.8's single-instance engine is already forward-compatible with it.

**Seal.** `scripts/smoke.sh` (logs / both / all) gained a compaction leg:
after ingest seals several small L0 logs blocks (forced via
`--block-max-rows`), `scry-compact --once --fanout 2 --grace 0` runs, then a
*fresh reconcile from the bucket* asserts (a) the live logs block count
dropped, (b) ≥1 logs block now sits at level ≥1, (c) the reconciled catalog
still queries back exactly the pre-compaction logs row count — which, because
reconcile rebuilds purely from bucket sidecars, proves *both* losslessness
and that the superseded inputs' objects were deleted, and (d) `--grep` still
matches every body through the rebuilt bloom. The merge correctness is
additionally proven in `crates/compact/tests/compaction_e2e.rs` (lossless +
sorted + postings union + `series_types` union + catalog transitions +
input-object reaping, for both logs and metrics), with `postings`
encode↔decode roundtrip and streaming-bloom≡one-shot equivalence in
`crates/block` unit tests.

**Deferred (tracked below):** the per-partition object-store compaction
lease (multi-instance), retention/TTL, the in-`scry-ingestd` background
loop, the hand-rolled k-way streaming merge, and per-row-group sidecar
granularity.

## D-037: per-signal TTL retention — single-instance, dry-run by default (v0.8)

**Date:** 2026-05-30
**Status:** accepted

The second half of v0.8. Compaction (D-036) reorganises blocks; retention
reclaims storage by *deleting* them. Without it a scry deployment grows
without bound — every block ever written stays in the bucket and the catalog
forever. Retention drops blocks whose data is entirely past a per-signal age
limit, removing their objects and catalog rows.

Retention is the **delete tail of compaction's lifecycle with no merge**, so
it reuses compaction's machinery rather than reinventing it: the
`delete_block_objects` helper (lifted into `scry-block` so both tools share
it — see below), `Catalog::delete_blocks`, the standalone-tool skeleton
(`scry-retention`, lib + bin, `--once` / `--watch`), and the same
object-before-row deletion ordering (the catalog is derived state). Like
compaction it is **single-instance** — no distributed lease; that's the
shared multi-instance follow-up.

**Decisions, with rationale:**

- **Opt-in, no implicit deletion.** A signal is reaped only if a TTL is
  configured for it — per-signal (`--ttl-logs 30d`) or via a blanket
  `--ttl 30d` default applying to all signals. A signal with no TTL is
  **never** touched (`RetentionConfig::ttl_for` returns `None` → skipped).
  The CLI refuses a run with *no* TTL configured at all. Retention deletes
  data irreversibly; the default posture is "touch nothing unless explicitly
  told which signal and how old."

- **Dry-run by default; `--apply` to delete.** A normal run only *previews*:
  it lists the candidate blocks and bytes and touches nothing. Deletion
  requires `--apply`. This makes the dangerous path opt-in and the safe path
  the default — the opposite of compaction (which has no destructive-preview
  concern because its deletes are always of just-superseded inputs).

- **Whole-block `ts_max` criterion.** A block is reaped only when its
  *newest* record (`ts_max_unix_nano`) is strictly older than `now - ttl`.
  Using `ts_max` (not `ts_min` or the block date) guarantees a block still
  holding any in-window data is never dropped — retention only ever removes
  blocks that are entirely expired. We do **not** rewrite a block that
  straddles the TTL to drop its old prefix (partial-block rewriting is
  deferred); whole-block granularity is simpler and, with compaction keeping
  blocks time-bounded, wastes little.

- **`now` is injected, not read internally.** `plan_reaping` and
  `retain_once` take `now_unix_nano` as a parameter; only `main.rs` reads
  `SystemTime::now()`. This makes the age policy a pure, deterministic
  function — the e2e test plants a 90-day-old and a 1-hour-old block against
  a fixed `now` and asserts the exact cutoff, no clock games.

- **`deleted_at` gives a correct grace window.** Because `list_blocks` already
  filters `deleted_at IS NULL` (added for compaction in D-036), a new
  `Catalog::mark_deleted` lets the reaper soft-delete expired blocks — queries
  stop listing them *immediately* — then wait the configured `--grace` before
  removing objects, so a concurrent reader that already listed a block keeps
  its objects for the grace window. At the single-instance default
  (`--grace 0`) this step is skipped and objects+rows go straight away.

**Shared helper move.** `delete_block_objects` (delete a block's parquet +
meta.json + flagged sidecars, NotFound-tolerant) was lifted from
`scry-compact`'s `merge.rs` into `scry-block` (next to `block_path`, the
block-layout knowledge it depends on). Both compaction and retention now call
`scry_block::delete_block_objects`; retention does not depend on the
compaction crate.

**Seal.** `scripts/smoke.sh` (logs / both / all) gained a retention leg after
the compaction leg: against the real bucket, (a) a **dry-run** with
`--ttl-logs 0s` reports every logs block as a candidate yet a fresh reconcile
shows the live count unchanged (dry-run is inert), and (b) `--apply` with
`--ttl-logs 0s` reaps every logs block while the **metrics blocks are
untouched** (signal-scoping, end-to-end). The precise age cutoff, dry-run
inertness, signal-scoping, lossless survival of the in-window block, and
idempotent re-runs are all proven in `crates/retention/tests/retention_e2e.rs`
with controlled timestamps; the policy edges (boundary `<`, opt-in,
override-beats-default, saturating huge TTL) in `policy.rs` unit tests, and
`mark_deleted` query-skip in `crates/catalog`.

**Deferred (shared with compaction / tracked below):** the multi-instance
coordination lease, the in-`scry-ingestd` background reaper loop, partial
(row-prefix) block rewriting at the TTL boundary, and size/quota-based
eviction (retention here is purely age-based).

## D-038: Valkey lease for multi-instance maintenance (supersedes D-013) (v0.9)

**Date:** 2026-05-31
**Status:** accepted

v0.9 makes scry multi-instance: 1–N identical `full`-mode instances share one
bucket; every instance ingests, queries, converges its catalog, and contends
for the leases that gate destructive maintenance. This decision is the
**exclusion** half (coordination); D-039 is the **convergence** half.

**Why a lease at all (correctness, not efficiency).** Blocks are addressed by
random **UUID v7, not by content hash** (D-029). So if two instances compact
the same `(signal, date, level)` partition, they each produce a *distinct*
merged block containing the same rows — both live, both queried, rows
double-counted; a later merge of the two **unions** them (no dedupe). D-013's
"benign double-merge" only holds if exactly one committer wins. So single-winner
maintenance is a hard correctness requirement.

**Why Valkey, not the D-013 object-store lease.** D-013's `If-None-Match: *`
lease is **not implementable on Garage**: Garage has no consensus and silently
ignores conditional-write preconditions between concurrent writers (the same
reason D-029 dropped `put_if_absent`). Rather than restrict scry to S3-class
backends, v0.9 coordinates through **Valkey**, which the architecture already
assumes for the (future) service registry.

**Mechanism (`scry-valkey`):**
- **Acquire** = `SET key holder NX PX ttl` (server-side expiry → client clock
  skew is irrelevant). Key granularity: one lease per `(signal, date,
  input_level)` for compaction (independent partitions proceed in parallel
  across instances) and **one global lease** `scry/lease/retention` for
  retention (a pass spans all signals and is cheap).
- **Renew** every `ttl/3` via a Lua compare-and-`PEXPIRE` (extends only if the
  value is still our holder id). The guard **latches its fence invalid on the
  first renewal failure**, strictly before server-side expiry, so the old
  holder stops acting before any peer can acquire.
- **Release** = Lua compare-and-`DEL` (delete only if still ours), on drop.

**Engines stay Valkey-agnostic.** `scry-compact`/`scry-retention` take only a
`&dyn Fence` (`scry-block`) and a `&dyn BlockEventSink`; `scry-cluster`'s
maintenance loop is generic over a `LeaseProvider` trait (static dispatch →
native `async fn` in trait, no `async-trait`). Production injects
`ValkeyLeaseProvider`; tests inject an in-process `LocalLeaseProvider`.

**The load-bearing invariants (why single-winner actually holds):**
- **Commit-point fence.** `merge_blocks` uploads `main → [postings] → [bloom]`
  then **`meta.json` last**; reconcile keys on `meta.json`, so a block with no
  `meta.json` is invisible. The fence is checked immediately before the
  `meta.json` PUT — a lease lost during the minutes-long merge ⇒ no `meta.json`,
  no catalog row, inputs untouched; only uncommitted data objects leak
  (reclaimable by a future full-walk/orphan-GC). This is what makes a
  *concurrent* double-merge benign.
- **grace=0 closes the *sequential* re-merge window.** The lease serialises
  concurrent merges, but `compact_partition` plans from a catalog snapshot and
  does **not** re-validate inputs after acquiring the lease. With the
  lease-default grace (600 s) a stale peer that planned the same inputs could,
  in the window after the winner committed but before it deleted the inputs,
  re-merge them into a second live block. The smoke runs **`--compact-grace 0`**:
  the winner deletes inputs immediately, so a stale peer's re-merge **404s on
  the GET and aborts** before its own `meta.json` commit — no duplicate. (With
  grace > 0 the brief duplicate is the documented D-039 soft edge, bounded by
  convergence latency.)
- **No-lease ⇒ pause, never race.** `try_acquire` returning `Err` (backend
  unreachable) or `Ok(None)` (peer holds it) skips that unit; with Valkey
  absent maintenance pauses entirely (unless `--allow-unfenced-maintenance`,
  which asserts sole ownership via `LocalLeaseProvider`). The standalone
  `scry-compact`/`scry-retention` CLIs are unchanged (sole-instance, unfenced).

**Seal.** `MULTI=1 scripts/smoke.sh` (→ `scripts/smoke-multi.sh`) runs two
`scry-ingestd` on one bucket + one Valkey: it asserts each instance's catalog
converges to the union of both instances' rows, that the live row total is
**exactly** the ingested total after both run compaction (a duplicate merge
would inflate it) with a block reaching level ≥ 1 (compaction actually ran), and
that coordinated retention reaps every block to zero with no panic / pass
failure — only the lease winner logs actual deletes. Lease mutual exclusion,
renew-past-TTL, and fence-on-release are also covered by gated
`#[ignore]` integration tests against a real Valkey (`crates/valkey/tests`).

**Follow-up (2026-09-26): the commit PUT is fenced for its whole duration.** One
fence check before the `meta.json` PUT did not bound when the PUT lands. The
object-store client retries a failing request for up to its retry budget (three
minutes by default), so a commit begun under the lease could land after the lease
expired, a peer acquired it, reconciled the partition, and planned the same
inputs. The two merges would then both be live. The PUT now runs under
`scry_block::run_fenced`, which re-checks the fence every 100 ms and **drops** the
request, and every retry after it, when the lease is lost. The outcome is
ambiguous: bytes already sent may still be applied. It is therefore handled like a
failed commit PUT. It is an `Err`, the partition counts as failed, and the staged
data objects are **kept** so that a commit that did land is complete. The next
holder's `reconcile_partition` adopts a landed commit before it plans. No Valkey
change is needed. The fence reports loss at `ttl − ttl/3` since the last confirmed
renewal, a third of a TTL before the key can expire. The residual window is a
request whose bytes were fully sent before the drop and that the server applies
more than that margin later. Closing it fully would need a store-side fencing
token, which S3 does not offer.

`reconcile_partition` also now refuses to let compaction proceed when any committed
sidecar in the partition could not be fetched (a non-404 GET failure), or when the
partition listing itself failed. The unreadable sidecar may be the prior holder's
committed output, whose inputs would otherwise look live and be merged again. An
unparseable sidecar still does not block, because it is invisible to every reader
and its inputs are the only live copy. The standalone `scry compact` CLI and
`compactd`'s startup reconcile likewise refuse to stage reaps or compact after an
incomplete `reconcile_from_bucket`.

## D-039: Three-tier catalog convergence (pub/sub + cursor poll + full walk) (v0.9)

**Date:** 2026-05-31
**Status:** accepted

The convergence half of multi-instance (D-038 is exclusion). Each instance has
its own SQLite catalog (derived state); a block one instance writes, compacts,
or reaps must become visible to peers, and a peer-deleted block must not be a
404 landmine. **The bucket is the single source of truth; Valkey is only ever a
hint.** Three tiers, all converging on the bucket:

1. **pub/sub apply (low-latency hint).** On every successful upload / supersede
   / delete, the instance publishes a `BlockEvent` (`Created{meta}` |
   `Superseded{inputs,by,by_meta}` | `Deleted{signal,uuids}`) on
   `scry/blocks/<signal>`. Peers apply each idempotently: `Created`→`insert_block`
   (`INSERT OR IGNORE`); `Superseded`→insert `by_meta` (satisfy the FK) then
   `mark_superseded`; `Deleted`→`delete_blocks`. `Created` is byte-identical to
   a `meta.json`, so the event reuses `BlockMeta`'s serde.
2. **incremental cursor poll (dropped-event backstop).** Per `(signal, writer,
   date)` the catalog keeps a high-water `poll_cursors` row; the poller lists
   only objects after that UUID (`list_with_offset`) and upserts them. Cursors
   are a high-water mark (monotonic UPSERT) — they never regress on delete.
3. **full walk (ultimate backstop).** Periodic `reconcile_from_bucket`
   discovers brand-new prefixes no event or cursor has seen.

**Idempotency is the whole game.** Events may duplicate, reorder, or
self-deliver; every apply is a no-op when already applied. The one **soft
edge**: a `Superseded` arriving before its inputs' `Created` causes a brief
double-count (both inputs and the merged block momentarily live) — bounded by
the poll interval / full walk, and harmless given queries union live blocks.
(D-038's grace=0 turns the analogous *compaction* re-merge hazard from a
permanent duplicate into a clean 404-abort.)

**404-tolerant reads close the loop.** A peer can delete a block this instance
still lists. The `EvictOnNotFound` object-store decorator (`scry-query`) catches
a `NotFound` during a scan read, parses the block UUID from the path, and
records it; the driver (`scry-query` CLI and `scry-queryd`'s `QueryService`)
`delete_blocks` the stale row and does **one** transparent re-plan. For
metrics/logs the 404 surfaces at postings-sidecar fetch (before any wire
output) → fully transparent re-plan; for traces/profiles it can surface
mid-scan (schema already sent) → the row is evicted to heal the next query and a
clean `StreamError` is returned.

**Topology.** `scry-ingestd` runs all three tiers + the D-038 maintenance loop
(`--mode full`), or convergence only (`ingest-only` / `query-only` / when no
lease is available). `scry-queryd` is query-only: it runs the three convergence
tiers but never leases (no destructive work). The `writer_uuid` is persisted to
`<wal_dir>/writer_id` so a restart reuses its prefix rather than bloating the
per-`(signal, writer, date)` poll fan-out with a fresh UUID each restart.

**Follow-up (2026-09-26): blocks commit out of UUID order.** "List only objects
after the cursor" assumed a prefix's blocks commit in UUIDv7 order. They do not.
Concurrent uploads finish out of order, a retried upload keeps the UUID it was
encoded with, and a compaction output's UUID is minted when its merge starts. A
block committing behind its prefix's cursor was invisible to the poll, and with
its event dropped it waited for the next full walk. Four changes follow:

- **Look-back window.** Each prefix is listed from `min(cursor time, now −
  lookback)`, not from the cursor itself. The default look-back is 15 minutes
  (`--poll-lookback-secs` on ingest, query and compact). Listed keys whose UUID
  the catalog already holds are filtered by primary-key probe, so a converged poll
  still costs one LIST per prefix and no GETs. A prefix whose cursor is older than
  the window (a finished day) still lists only from its cursor, so the per-poll
  cost does not grow with retained history beyond the pre-existing one-LIST-per-
  cursor. A compaction merge that runs longer than the look-back is covered by its
  `Superseded` event (which carries `by_meta`) and then the full walk.
- **Only UUIDv7 moves a cursor.** WAL-recovery blocks are named by a v4-shaped
  content hash so a replayed upload is idempotent. As a cursor, such a UUID usually
  sorted above every future block in its prefix and blinded the poll to all of
  them. `advance_cursor` ignores non-v7 UUIDs and replaces a legacy non-v7 cursor
  on the next v7 observation. The poll lists a whole prefix once for such a
  cursor.
- **Recovery blocks are announced.** The event sink is now a pipeline constructor
  argument, not attached after open, so blocks uploaded during WAL replay emit
  `Created` like any other upload. Their hash-derived UUIDs sort randomly against
  the look-back window, so the poll cannot be relied on to find them.
- **Incomplete listings fail.** A LIST that errors part-way is an incomplete view
  of the bucket. `reconcile_from_bucket`, the poll, the full walk and the
  partition reconcile all return `Err` instead of treating it as complete.
  `reconcile_from_bucket` also reports committed sidecars it could not fetch or
  insert as `unapplied` (`ReconcileReport::is_complete`). Read-only callers log it,
  retention proceeds (TTL deletion does not depend on other blocks), and
  compaction refuses to proceed (D-038 follow-up).

## D-051: Grafana-Explore log volume + label drill-down, on a server-side result cache

**Date:** 2026-07-03
**Status:** accepted

The query UI became discoverable in D-050 (you can see *what* labels exist) but
stayed tabular: you never saw **how much** a slice weighs or **how it trends**,
and every repeat of the same range re-scanned parquet from scratch. D-051 adds
Grafana Explore's two signature moves — a **log-volume histogram** (count over
time, split by severity) and a **label drill-down** (per-value counts, click to
refilter the graph) — and the thing that makes a dashboard cheap: a **server-side
query result cache** so identical/replayed requests return from memory in ms.

**The cache lives in the queryd, not the client (Bart's explicit call).** A
browser dashboard "just keeps making requests but gets results in 2 ms instead of
2 s." So the cache is in `crates/server/src/query_service.rs`, shared by every
client of a daemon, memory-bounded with a sensible default.

**Correctness comes from the key, not from invalidation.** The cache key is
`hash128(kind, signal, sorted matchers, ts_min, ts_max, sql, limit, trace_id,
body_contains) ⊕ hash128(sorted candidate block UUIDs)`. The second half folds in
**which blocks the range actually touches** — listed anyway, cheaply, at the top
of every plan. Any ingest / compaction / retention that changes that set changes
the key, so a stale entry is simply never looked up again (it ages out of the
LRU); a **closed past range** has a stable candidate set and hits. There is no
block-event wiring, no explicit invalidation, and no TTL required for
correctness. `request_id` is deliberately excluded from the key so two clients
issuing the same logical query share the entry. This is the same
"derived-data-keyed-by-immutable-blocks" discipline as D-050's label cache.

**Streaming is preserved by a capped tee.** On a miss the existing
plan/execute/stream path runs unchanged, but each framed byte slice is also
pushed into a `ResponseTee` (a `Vec<u8>` with a per-entry byte cap, default
8 MiB). If the response outgrows the cap the buffer is dropped and the entry is
never cached — so a giant raw-log dump still streams row-by-row and only small
aggregation/metadata results (the dashboard case) are retained. On a clean
`EndOfStream` the intact buffer is inserted verbatim; a **hit** is then just
`write_all(&bytes)` — no `SessionContext`, no scan. Metadata responses
(`LabelNames`/`LabelValues`) ride the same cache (a distinct `kind` byte), since
drill-down fires them repeatedly.

**Cache type mirrors `PostingsCache`.** `crates/query/src/result_cache.rs` is a
`Mutex<Lru>` byte-weighted by entry size, with atomic `hits/misses/inserts/
evictions/bytes_in` and a `delta()` so the numbers fold straight into the
existing `scan_complete` telemetry next to the postings/bloom gauges — every scan
now logs `cache = "hit"|"miss"` plus the cache deltas. Config mirrors
`--postings-cache-bytes`: `--query-cache-bytes` (default 256 MiB; `0` disables)
and `--query-cache-entry-bytes` (default 8 MiB), constructed in
`crates/scry-queryd/src/lib.rs` and logged at startup. A "percent of RAM" knob was
floated but deferred — the existing budget flags are all absolute, and there's no
total-memory source wired in yet.

**Live "now" ranges are made cacheable client-side.** A naive "last 15m" sends a
fresh `ts_max = now` every refresh → a new key every time → never hits. So quick
ranges **snap** `ts_max` down to the histogram's bucket step (`ts_min = ts_max −
span`), so repeated refreshes within one step reuse the exact bounds and hit.
`snapQuickRangeNs` (`desktop/src/volume.ts`) is pure and unit-tested for both the
snap and the intra-bucket stability.

**Volume + drill-down need no wire change — they ride `QueryRequest.sql`.** The
logs table is registered with the request's matchers/time regardless of `sql`, so
a `SELECT CAST(date_bin(INTERVAL '<step>', to_timestamp_nanos(ts_unix_nano)) AS
BIGINT) AS bucket_ns, severity, count(*) … GROUP BY bucket_ns, severity` respects
the current filter for free. `severity` is a real `UInt8` column (no map access);
the `CAST(... AS BIGINT)` keeps nanos as a JS-friendly `Int64`. The step is chosen
from a fixed ladder (1 s … 1 d) targeting ~120 buckets (`chooseStepMs`). The panel
is uPlot (`desktop/src/components/VolumePanel.tsx`): stacked-by-severity bars via
the cumulative-sum + reverse-paint recipe, colored by the shared `severity`
palette, with drag-to-zoom that sets `[ts_min, ts_max]` and re-runs the table +
volume together (the Explore brush loop). **Logs only** in v1 — metrics results
carry no label/severity column yet.

**Drill-down counts reuse the same SQL path.** Expanding a label in the
`LabelBrowser` fires one grouped count — `SELECT labels['<key>'] AS v, count(*) AS
c FROM logs GROUP BY v ORDER BY c DESC` — under the current matchers/range;
DataFusion 53 bracket map access (`labels['key']`) returns a scalar (verified;
`map_extract` returns a list and is avoided). Counts render as a chip suffix
(biggest first, `k`/`M` formatted); clicking a value adds the matcher and re-runs
the query + volume so the graph refilters to the slice. All of these queries are
small and cache-backed, so the drill-down loop is cheap.

**Deferred:** metrics/traces/profiles label-in-results and their volume graphs
(metrics needs a fingerprint→label join in the scan path — a real engine change);
IndexedDB client persistence and the percent-of-RAM knob; saved/pinned queries.

**Status.** Backend cache + flags + tee wired; `result_cache` unit tests and a
`logs_round_trip` replay-hits-cache assertion in `query_e2e`; `scripts/smoke.sh`
gains a `scry-query-probe`-driven leg (`QCACHE=1`, logs) asserting a `date_bin`
volume query returns stable bucket rows and a second identical request logs
`cache="hit"` with `result_cache_hits_delta=1`. Frontend volume/severity/snap
helpers unit-tested; `MULTI=1` still green (each instance caches its own).

## Deferred / open

These are not decisions yet; they're flagged for "we'll decide when the
constraint shows up":

- **Profiles flamegraph aggregation.** pprof parse + stack-merge over a
  time range → the flame-tree shape a UI consumes. Deferred from v0.6 by
  D-034 (Grafana renders pre-aggregated data; nothing consumes it yet).
  Becomes its own stage when a UI / query language lands.
- **Multi-instance compaction lease.** ✅ **Done in v0.9 (D-038).** A Valkey
  per-`(signal, date, level)` lease (not the unbuildable-on-Garage D-013
  object-store lease) gives single-winner compaction; the commit-point fence +
  grace=0 delete keep it correct under UUID (not content) addressing.
- **Retention multi-instance.** ✅ **Done in v0.9 (D-038):** a single global
  Valkey retention lease coordinates reaping across instances. Still deferred:
  rewriting a block that *straddles* the TTL to drop only its expired row prefix
  (today retention only drops wholly-expired blocks).
- **In-`scry-ingestd` background compaction/retention loop.** ✅ **Done in v0.9
  (D-038/D-039):** `scry-ingestd --mode full` runs the lease-guarded
  compaction + retention loops as background tasks sharing the pipeline's store
  + catalog. The standalone `scry-compact`/`scry-retention` CLIs remain for
  single-instance / ad-hoc use.
- **Orphan-object GC.** A lost lease mid-merge (or a crash after data-object
  upload but before the `meta.json` commit) leaks uncommitted parquet/sidecar
  objects with no `meta.json` and no catalog row. They are invisible to queries
  and reconcile; a full-walk-based reaper that deletes data objects with no
  sibling `meta.json` past some age would reclaim them. Deferred (the leak is
  bounded and harmless).
- **Hand-rolled k-way streaming merge.** D-036 merges via a DataFusion
  `ORDER BY` re-sort, which is correct and memory-bounded but re-sorts
  already-sorted inputs. A streaming k-way merge over the sorted inputs
  would cut that cost; do it if merge CPU shows up in profiles.
- **High-cardinality metrics index.** Per-block label-fingerprint blooms
  may suffice; if not, we add a sketch (HLL? cuckoo filter?) — decide
  based on measurement during v0.5.
- **TLS / auth model.** Probably mTLS with a CA file. Mini-design
  before v0.2 ships outside Bart's homelab.
- **Read-replica catalog coherence.** Polling `ListObjects` is fine
  initially; revisit if query staleness becomes a complaint.
- **License.** TBD. Probably MIT or Apache-2.0; pick before any
  external contributor shows up.

---

## D-040: Browser query UI as a password-gated byte-pipe (`scry-webui`) (v1.0-wip)

**Context.** The query UI already exists as a Tauri + SolidJS desktop app
(`desktop/`). Crucially, its architecture puts the *entire* query wire protocol
(binschema framing, the `QueryFrame` union, Arrow IPC decode) in TypeScript; the
Tauri Rust shell is a **dumb byte-pipe** — its one `run_query` command opens a
TCP socket to `scry-queryd`, writes the framed request, reads to EOF, and returns
the bytes. The transport is already abstracted behind a `Transport` interface.
Bart wanted to reach the UI from a phone / other machines without running the
desktop binary there: serve it as a web service on his home machine that
connects to `scry-queryd` exactly the way the desktop app does, gated by a simple
password.

**Decision.** Add a standalone **`scry-webui`** crate (axum 0.8) that (a) serves
the SolidJS bundle (embedded via `rust-embed`, so the binary is self-contained)
and (b) exposes `POST /api/query` as the same dumb byte-pipe the Tauri shell
implements — dial the server's *own configured* `--queryd`, write the framed
request, and stream bytes to EOF with HTTP backpressure. The relay has bounded
concurrency plus setup and response-idle timeouts, so it neither materializes a
whole query response nor queues an unbounded outage backlog. Auth is a single shared password
(`SCRY_WEBUI_PASSWORD`, never argv) → a signed session cookie (`axum-extra`
`SignedCookieJar`, key HKDF-derived from the password so sessions survive a
restart and a password change invalidates them). The frontend stays
**dual-mode**: the `Transport` interface gets two impls in separate modules —
`TauriTransport` (native socket, desktop) and `HttpTransport` (`fetch` to
`/api/query`, browser) — selected at runtime by `isTauri()` via a dynamic
`import()`, so the browser bundle never pulls in `@tauri-apps`.

**Rationale.**
- *Byte-pipe symmetry.* The server having zero protocol knowledge means the web
  path can never drift from the desktop path — both ship the identical framed
  bytes the TypeScript client produces. New signals / protocol changes need no
  server change.
- *SSRF-safe.* The browser cannot choose the upstream: the server ignores any
  client-supplied address and always dials its configured `--queryd`. The
  desktop `addr` field is hidden in the browser shell.
- *Single binary.* `rust-embed` over `ServeDir` keeps deployment to one file
  (run `bun run build` in `desktop/` before `cargo build -p scry-webui`; debug
  builds read `desktop/dist` from disk for fast frontend iteration).
- *Cookie hardening level matches the threat.* `HttpOnly` + `SameSite=Strict`,
  but **not `Secure`** — the server speaks plain HTTP on a home LAN and a
  `Secure` cookie is dropped over `http://`. Put it behind a TLS reverse proxy
  to harden, then flip `Secure`.
- *502 on upstream failure* so a down `scry-queryd` is a clear gateway error,
  not a hung request or a 500.

**Alternatives weighed.** Folding the server into `scry-queryd` (rejected: keeps
the query daemon free of HTML/auth/static-asset concerns, and the UI host is a
home-machine deployment, not part of the clustered query tier — it is
deliberately **not** in the Docker image / k8s manifests). A WebSocket bridge
(unnecessary — the one-request-per-connection lifecycle is a clean
request/response, so plain `POST` suffices). Browser-only (rejected: Bart wanted
to keep the desktop app too).

**Status.** Implemented. Sealed by `scripts/smoke-webui.sh` (builds the bundle +
release binary, stands up a stub upstream, asserts the SPA serves and the
login → `/api/me` → `/api/query` relay → logout surface) plus the `scry-webui`
Rust integration tests (`tests/auth.rs`, `tests/query.rs`). The real protocol
round-trip is covered by `scripts/smoke.sh`'s per-signal query legs.

---

## D-041: `scry-gateway` becomes a fan-out hub (native + foreign in; scry / Loki / OpenSearch out, all opt-in)

**Delivery update (2026-12-03).** A configured Scry sink now requires the ingest
server's batch acknowledgement before the gateway acknowledges the inbound
request. A full queue, unavailable upstream, or missing acknowledgement
produces a retryable error. Compatible best-effort sinks are offered the batch
after Scry accepts it, so a failed Scry attempt does not enqueue another copy
for those sinks. If the acknowledgement is lost after the batch was accepted,
a retry can duplicate the batch at ingest.

**Context.** `scry-gateway` was a one-way, single-destination foreign-protocol
*terminator*: it accepted OTLP/HTTP traces, Pyroscope profiles, and Prometheus
remote-write over HTTP, mapped each request to a typed `*Batch`, and forwarded it
to **one** upstream scry ingest server over a single shared wire client.
Separately, `scry-agent` tails k8s logs and ships native binschema **straight to a
scry ingest server** — never touching the gateway. Bart wanted to run the agent
against a cluster, point it at the gateway, and have the gateway deliver every
record to the scry backend **and** to Loki and/or OpenSearch in the formats those
systems consume — so an existing Loki/OpenSearch-based stack keeps working while
scry runs alongside.

**Decision.** Generalize the gateway from "terminate → forward to one" into a
**fan-out hub**: decode each inbound into a typed `*Batch`, then tee it
best-effort to *every* configured sink it is compatible with.

- **Native inbound, opt-in.** Add `wire.rs`, a trimmed native binschema listener
  (Hello/HelloAck + Batch/Ping/Goodbye), so the agent (and anything that speaks
  the wire) can point at the gateway. It is enabled only when `--listen-wire` is
  set — no default bind — so existing HTTP-only deployments and the smoke are
  unchanged, and there is no surprise grab of a well-known port. `scry-server`'s
  `Server` is **not** reused: it is hardwired to the WAL+parquet
  `ShardedPipeline` and its dispatch is private, so the ~150-line handshake is
  duplicated deliberately (the gateway is a fan-out, not a store).
- **All in → all out, zero routing config.** Every accepted record goes to every
  compatible sink. No per-source/per-destination rules; "more complicated stuff =
  run two gateways." This keeps the gateway a dumb, predictable tee.
- **Every sink is opt-in; scry is not special.** `--upstream`, `--loki-url`, and
  `--opensearch-url` are all `Option`s with no default; a sink exists only when
  configured, and at least one must be (else a startup `bail!`). A logs-only
  gateway that tees to Loki/OpenSearch needs **no scry server at all** — scry is
  one optional best-effort sink among several, not a mandatory backend. (Earlier
  the scry sink was always built against a default `127.0.0.1:4000` and connected
  eagerly at boot, which wrongly made a scry server a hard dependency of running
  the gateway.)
- **The scry sink connects lazily, like the HTTP sinks.** Its worker connects on
  first use (and reconnects after a drop), so a down/absent scry server at startup
  is a per-item connect error, not a fatal boot error — symmetric with
  Loki/OpenSearch, which connect per request. All three sinks behave uniformly:
  configured ⇒ best-effort delivery that tolerates a down target; unconfigured ⇒
  absent.
- **Logs-only foreign sinks.** Loki and OpenSearch receive **logs only**; metrics,
  traces, and profiles go to the scry sink alone. Loki has no metrics model that
  fits scry's sample shape, and OpenSearch is scoped to logs for now. Sinks carry
  a `SIGNAL_BIT_*` accept-mask; a non-matching signal is skipped at offer time.
- **Best-effort, independent per-sink delivery.** Each sink owns its own bounded
  `mpsc` queue + worker task; `offer` is a non-blocking `try_send` that drops +
  counts on a full/closed queue. A slow or down Loki never blocks scry, the other
  sinks, or the inbound.

**Consequence (accepted).** With best-effort fan-out the inbound **ACKs on
enqueue**, not on downstream confirmation. The scry sink is just another
best-effort sink, so the agent's reconnect/retry no longer provides end-to-end
backpressure *through* the gateway — durability across a downstream outage is
bounded by each sink's in-memory queue depth (`--sink-queue-cap`). This is
inherent in the chosen topology (one inbound → N independent sinks) + semantics
(no head-of-line blocking). A synchronous-scry variant (ACK only after scry
accepts, Loki/OpenSearch still best-effort) is a small change if the trade-off
ever bites; not built now. There is no on-disk spool (v0 was already best-effort
with no spool).

**Rationale.**
- *Typed `*Batch` is the natural seam.* Every inbound already decodes to a typed
  batch; fan-out is "offer that batch to N sinks" — the mappers (`map_traces`,
  `map_remote_write`, `to_push_request`, `to_bulk_ndjson`) stay pure and
  unit-tested, the workers are thin shells.
- *Independent queues over a shared one.* A shared queue would let the slowest
  sink stall the others; per-sink queues isolate failure and make "drop + count"
  a local decision.
- *Arc the payload once.* `Fanout` wraps the batch in an `Arc` so fanning to N
  sinks is N refcount bumps, not N deep copies.
- *Opt-in native listener.* Defaulting it on would unconditionally bind a port,
  risking a startup failure / smoke flake for zero benefit to HTTP-only users.
  Opt-in is the least-surprise, no-regression choice.
- *Lazy scry connect over eager.* An eager connect made the gateway unable to
  boot without a reachable scry server even when scry wasn't a configured target.
  Lazy connect keeps the gateway's start independent of any one sink's
  availability — the whole point of a best-effort fan-out.

**Loki/OpenSearch mapping.** Loki: one stream per scry `LogStream`; label keys
sanitized to Loki's `[a-zA-Z_][a-zA-Z0-9_]*` grammar (illegal chars → `_`, leading
digit gains a `_` prefix); each entry → `[ts_unix_nano_string, body]`, with entry
`attributes` + severity carried as **structured metadata** (the optional 3rd tuple
element, dropped when empty so the push is valid against a Loki without structured
metadata). OpenSearch: `_bulk` NDJSON, one `{"create":{"_index":<index>}}` action
+ doc per entry; `@timestamp` as ISO-8601 millis (auto-detected as a date), plus
`body`, `severity`, stream labels, and entry attributes as fields.

**Status.** Implemented in `crates/gateway` (`sink.rs`, `sink_scry.rs`, `loki.rs`,
`opensearch.rs`, `wire.rs`; `upstream.rs` removed). The pure mappers and a wire
`LogsBatch` encode/decode round-trip are unit-tested; `scripts/smoke-gateway.sh`
(unchanged) still asserts the HTTP inbounds → scry sink path end to end with exact
row counts. Live Loki + OpenSearch delivery is manual out-of-CI verification (the
plan documents the steps). Out of scope: routing/filtering rules, metrics/traces
to Loki/OpenSearch, remote-write-out, on-disk spool, auth to Loki/OpenSearch
beyond a static URL/header cred, and any `scry-server`/wire-protocol change.

## D-042: the OpenSearch sink self-manages per-service rolling data streams

**Context.** The OpenSearch sink (D-041) initially wrote every log to a single
static index named by `--opensearch-index`, and assumed an operator had set up the
index, mappings, and any lifecycle policy out-of-band. Bart's lived experience is
that this is exactly what breaks: *"these things always break for me if I don't
have the service control them — people randomly change them on the cluster."* An
operator widens a rollover threshold, deletes a template, or a dynamic mapping
locks a label field to the wrong type and docs start silently dropping at `_bulk`.
A single shared index also conflates every service's logs into one mapping space,
which is where the type conflicts come from in the first place.

**Decision.** The sink **owns** its lifecycle assets and **routes per service**.

- **`--opensearch-index` is a prefix, not a name.** Each scry `LogStream` is
  written to the data stream `<prefix>-<service>`, where `<service>` is the first
  present, non-empty, sanitized value of `service.name` → `service` → `app` →
  `k8s_app`, else `general`. This covers the OTLP/Pyroscope convention
  (`service.name`) and the scry-agent k8s convention (a pod's `app` label surfaces
  as `k8s_app`); logs with no service identity land in `<prefix>-general` rather
  than being force-fit to a label that isn't there. Segments are lowercased and
  coerced to OpenSearch's index-name grammar (`[a-z0-9_-]`, illegal → `-`,
  collapsed, trimmed).

- **Data streams, not plain indices.** Append-only time-series is exactly the
  data-stream model; the bulk action was already `create` (required by data
  streams). Rollover/date handling is therefore the cluster's job, driven by ISM,
  not a date suffix we compute.

- **Self-management is the default** (`--opensearch-unmanaged` opts out). The sink
  asserts three things and keeps re-asserting them — **at startup, on a schedule
  (`--opensearch-reconcile-interval`, default 5m), and after any write error** —
  *not* boot-only, because the whole point is to correct drift that happens while
  running:
  1. an **ISM rollover policy** `<prefix>-rollover`: a single `hot` state with a
     `rollover` action keyed on `--opensearch-rollover-size` (30gb) +
     `--opensearch-rollover-age` (1d) and **no delete state** (Bart chose
     "size+age rollover, no auto-delete" — deletion stays a human/retention
     decision). It auto-attaches via `ism_template.index_patterns ["<prefix>-*"]`.
  2. an **index template** `<prefix>` (`index_patterns ["<prefix>-*"]`,
     `data_stream: {}`, priority 200) with **explicit mappings**: `@timestamp`
     date, `body` text, `severity` short, and crucially `labels`/`attributes` as
     **`flat_object`** — arbitrary label keys can never explode the mapping or
     conflict on type, the root cause of the silent-drop failure mode.
  3. the per-service **data streams**, created lazily on first sight (tracked in a
     worker-local set, cleared on each reconcile so a wiped cluster re-bootstraps).

**Why these specifics.**
- *`ism_template` auto-attach, never manual attach.* For a data stream the policy
  must match the *data-stream name pattern* and auto-attach; manually attaching to
  the current write index does **not** survive rollover (the new backing index
  comes up unmanaged). Validated live: after rollover the backing indices
  `.ds-<prefix>-<svc>-000001` all report `policy_id = <prefix>-rollover`.
- *ISM policy is read-then-write, the template is idempotent.* OpenSearch refuses
  an unconditional overwrite of an existing ISM policy; correcting drift requires
  GET `_seq_no`/`_primary_term` → conditional PUT. A concurrent-edit `409` is
  non-fatal (next reconcile retries). The index-template PUT just overwrites.
- *Reconcile on error, not just on a timer.* A `_bulk` failure is the strongest
  signal that an asset is wrong *right now*; waiting up to the interval would keep
  dropping logs. The worker sets a `needs_reconcile` flag the loop drains
  immediately.
- *`flat_object` over dynamic/object/nested.* Dynamic mapping is precisely the
  drift vector; `nested` is overkill and query-hostile for free-form labels;
  `flat_object` keeps subfields keyword-searchable by dot-path
  (`labels.service`, `attributes.status`) with one stable mapping entry.

**AWS SigV4 (managed OpenSearch / Serverless).** Amazon OpenSearch Service domains
and OpenSearch Serverless collections reject unsigned requests, so a self-managing
sink that fires management calls (ISM policy, index template, data streams) *and*
bulk writes must sign **all** of them. `--opensearch-aws-sigv4` turns on AWS SigV4
signing via `crates/gateway/src/aws_sign.rs` (`SigV4Signer`, built on `aws-sigv4` +
`aws-config`):
- **Credentials + region from the standard chain.** `aws-config`'s default provider
  resolves env vars, the shared profile, EKS IRSA (web-identity), or EC2/ECS IMDS —
  whichever the deployment offers — so nothing secret ever reaches argv. Region is
  taken from the resolved config or `--opensearch-aws-region`; absence is a startup
  error rather than a silent unsigned request.
- **Signing name is explicit.** `--opensearch-aws-service` selects `es` (managed
  domains) vs `aoss` (Serverless) — they sign under different service names.
- **Sign just before send.** Each request is built as a `reqwest::Request`, a
  `SignableRequest` view (method/url/headers/body) is signed, and the resulting
  `Authorization` + `X-Amz-*` headers are copied back. `host` is derived by aws-sigv4
  from the URL (matching what hyper sends), and `x-amz-content-sha256` is emitted
  (`PayloadChecksumKind::XAmzSha256`) so the body is covered — required by Serverless,
  accepted by managed domains. Credentials are cached in the single-threaded worker
  and refreshed only within 5 min of expiry, so steady-state signing never round-trips
  to IMDS/STS. When the flag is off the sink sends plain requests (self-hosted
  OpenSearch with basic/no auth), so the signing path is zero-cost for non-AWS users.

**Status.** Implemented in `crates/gateway/src/opensearch.rs` (pure
`service_segment`/`data_stream_name`/`to_bulk_ndjson`/`ism_policy_doc`/
`index_template_doc` + the `OpenSearchSink` worker) and wired in `main.rs`
(`--opensearch-unmanaged`/`--opensearch-rollover-size`/`--opensearch-rollover-age`/
`--opensearch-reconcile-interval`). Unit tests cover service-key priority, the
`general` fallback, segment sanitization, per-stream bulk routing, and the
policy/template JSON shapes, plus `aws_sign.rs` (SigV4 header structure for both `es`
and `aoss` signing names). Validated live against `opensearchproject/opensearch:
2.17.1`: per-service data streams auto-created, policy auto-attached to backing
indices, `flat_object` subfields + full-text `body` queryable, and an operator's
hand-edit to the ISM policy (min_size `999gb`, edited description) reverted on the
next reconcile. SigV4 against Amazon OpenSearch is not exercised by the smoke (no AWS
endpoint in CI); the signer is covered by a deterministic header-shape unit test.
Still out of scope: auto-delete/retention in ISM (deliberate), non-log signals to
OpenSearch, and auth beyond a static URL/header cred or AWS SigV4.

## D-043: scry-agent keep-only label allow-list (node-side admission control)

**Context.** `scry-agent` tails every container log file under `/var/log/pods` on
its node and ships all of it over the wire. On a busy node that means forwarding
the world — including chatty system/sidecar containers nobody queries — which
wastes node→upstream bandwidth and upstream ingest/storage. The forwarding work
needed a way to say "only forward these streams." This is the agent counterpart to
the gateway's all-in/all-out stance (D-041): the gateway deliberately has *no*
routing config ("run two gateways"), but the agent is the volume source, so a valve
belongs here.

**Decision.** Add an opt-in, node-side, **keep-only (allow-list)** label filter to
the agent.

- **Where: the agent, at admission.** Confirmed with Bart against the alternatives
  (gateway-side, per-sink). Filtering at the per-node tailer cuts volume at the
  source — the dropped bytes never enter a batch, never go on the wire, never reach
  the upstream. A gateway-side filter would still pay the node→gateway hop; a
  per-sink filter would reintroduce exactly the routing config D-041 rejects.
- **Semantics: keep-only, global, AND-of-matchers.** A stream is forwarded only if
  its labels satisfy **every** configured matcher (logical AND). "Global" because
  the agent has a single upstream — there is nothing to route *between*. Cross-label
  OR is expressed with a regex alternation (`namespace=~"a|b"`); the rarer
  cross-label OR is out of scope (run intent through labels, or a second concern).
- **Opt-in, keep-all default.** No `--keep` flags ⇒ the filter is empty ⇒ everything
  ships, byte-for-byte today's behavior. The feature can never silently start
  dropping logs.
- **Matcher syntax: Prometheus-style + regex.** `key=value` | `key!=value` |
  `key=~regex` | `key!~regex`. scry-query's existing `--matcher` is equality-only and
  returns a bare `(String,String)` for SQL, so it can't carry an op/regex and isn't
  worth generalizing across crates for one consumer — the agent gets its own small
  `filter.rs`. Regex is genuinely needed for an allow-list that "cuts the world"
  (`namespace=~"prod-.*"`), justifying a new `regex` workspace dependency. Regexes
  are **whole-string-anchored** (`^(?:…)$`) exactly like Prometheus, so `=~"prod"`
  does not match `production`. Values may be optionally double-quoted. A label the
  stream doesn't carry is treated as the empty string, so `key=~".+"` means
  "present and non-empty".

**Why these specifics.**
- *Drop before any batch state changes.* The check lives in `ingest()` right after
  `stream::stream_labels` computes `(fingerprint, labels)` and before the ts/byte/
  count updates and the per-fingerprint `LogStream` insert — so a dropped line
  leaves zero trace and cannot be shipped.
- *Cache the verdict per fingerprint.* A stream's label set (and thus its
  fingerprint) is stable, so the keep/drop decision is computed once per distinct
  stream and cached in a `HashMap<u64, bool>` that lives across flushes (not in
  `Pending`, which is drained each flush). This keeps the possibly-regex matchers
  off the per-line hot path — steady state is one map lookup, zero allocations per
  line. (`stream_labels` already allocates per line today; that pre-existing cost is
  not addressed here.)
- *Observability.* A dropped-line counter is emitted on a sparse `info!` (every
  100k) and in the final `agent done` log, so operators can confirm the filter is
  cutting volume without flooding the log.

**Consequence.** A dropped log is gone — there is no node-side spool and the agent
is already at-most-once (a batch in flight during a crash is lost). The allow-list
is a deliberate, operator-chosen data-loss valve, not a buffering or sampling
mechanism.

**Status.** Implemented in `crates/agent/src/filter.rs` (`MatchOp` / `Matcher` /
`LabelFilter` with `parse`/`keeps`, all pure + unit-tested) and wired into
`crates/agent/src/main.rs` (`--keep`, the keep-cache, and the drop in `ingest`).
Unit tests cover the four operators, quoted values, malformed/invalid-regex specs,
AND semantics, absent-label-as-empty, whole-string anchoring, and the empty-filter
keep-all case. Out of scope: per-sink/gateway-side filtering, deny-list semantics,
dynamic/hot-reloaded matchers, and dropping non-log signals.

## D-044: gateway Mimir metrics sink + custom CA for the HTTP sinks

**Context.** The fan-out hub (D-041) grew a gap as producers started pushing
metrics through it: the gateway *accepts* metrics (the Prometheus remote-write
inbound and the native wire) but the only sink that consumes them is the scry sink.
A deployment that sends metrics through the gateway could land them in scry but not
in Mimir — the metrics counterpart to the Loki/OpenSearch logs sinks was simply
missing. Separately, all three HTTP sinks reach their endpoints with a stock
`reqwest::Client` trusting only the built-in webpki roots, so any endpoint fronted
by a private/internal CA fails TLS.

**Decision.** Add a **Mimir remote-write output sink** (metrics only) and a
**custom CA certificate** option shared by every HTTP sink.

- *Mimir sink is the inverse of the remote-write inbound.* `mimir::to_write_request`
  reverses `promwrite::map_remote_write`: build a `fingerprint → labels` map from the
  batch's series dictionary, group `samples` by fingerprint into one `TimeSeries`
  each (first-seen order), ns → ms timestamps, drop a sample whose fingerprint has no
  dict entry. It **reuses** `promwrite`'s prost wire types + `encode_snappy` rather
  than redeclaring the protobuf, so encode is guaranteed symmetric with decode (a
  round-trip unit test asserts it). POST to `{url}/api/v1/push` (the Mimir
  distributor remote-write path) with `Content-Type: application/x-protobuf`,
  `Content-Encoding: snappy`, `X-Prometheus-Remote-Write-Version: 0.1.0`, and
  `X-Scope-OrgID: <tenant>` when `--mimir-tenant` is set (multi-tenant Mimir). Mask
  `SIGNAL_BIT_METRICS`; best-effort drop-on-failure like the other sinks (D-041).
- *Custom CA augments, not replaces.* `tls::build_http_client(timeout, ca_cert)`
  parses a PEM bundle (`reqwest::Certificate::from_pem_bundle`) and *adds* each cert
  as a trusted root — public-CA endpoints keep working, the private CA is trusted on
  top. One global `--ca-cert` applies to all HTTP sinks; the scry sink uses the
  native binschema TCP wire (no TLS) so it's unaffected. A bundle file covers the
  "different CA per endpoint" case without per-sink flags.

**Why these specifics.** Reusing the remote-write codec keeps a single source of
truth for the wire format; same v1 limits as the inbound (no remote-write v2, native
histograms, exemplars, per-series metadata). Augmenting the trust store (rather than
a `--tls-insecure` skip-verify) is the correct mechanism for private CAs and keeps
verification on. Per-endpoint CA files and mTLS client certs are out of scope.

**Status.** Implemented in `crates/gateway/src/mimir.rs` (`to_write_request` +
`MimirSink`, pure mapper unit-tested incl. a remote-write round-trip) and
`crates/gateway/src/tls.rs` (`build_http_client`), wired into `main.rs` (`--mimir-url`
/ `--mimir-tenant` / `--ca-cert`, shared HTTP client across Loki/OpenSearch/Mimir,
sink registration + `bail!` guard). Verified end-to-end against a stub Mimir server:
metrics pushed to the remote-write inbound arrive at `/api/v1/push` snappy-encoded
with the tenant + version headers and a non-empty body.

## D-045: scry-agent scrapes Prometheus endpoints (Alloy-replacement for metrics)

**Context.** `scry-agent` was logs-only: it tails CRI container logs and ships
`LogsBatch`. Metrics reaching scry therefore had to come from *some other* collector
(Alloy, the Prometheus agent, an OTel collector) pushing through `scry-gateway`'s
remote-write inbound. To "go full scry" — one node agent, no second collector — the
agent needs to *pull* Prometheus `/metrics` endpoints itself and ship `MetricsBatch`.
The pod watch it already runs for log-label enrichment makes Kubernetes
annotation-based target discovery a natural extension.

**Decision.** Teach the agent to scrape, over the **same wire connection** as logs
(Hello declares `SIGNAL_BIT_LOGS | SIGNAL_BIT_METRICS` when scraping is active).

- *Discovery = annotations + static, unioned.* `prometheus.io/{scrape,port,path,scheme}`
  pod annotations (extend `apply_event` to also capture `metadata.annotations` +
  `status.podIP` and build a `ScrapeTarget`) **plus** repeatable `--scrape-target <url>`
  for non-k8s targets. `spawn_scrape_scheduler` mirrors `spawn_log_scanner`: reconcile
  the desired set (static ∪ discovered) against running per-target scrape tasks (spawn
  new, abort vanished), each task feeding a `metrics_tx` mpsc the batcher folds into a
  `MetricsBatch`. Target labels follow the `stream_labels` convention
  (`namespace`/`pod`/`node` + `k8s_<label>`) plus the Prometheus-conventional
  `job`/`instance`.
- *Hand-rolled text-exposition parser.* `promparse.rs` parses the format ourselves —
  no parser dependency. Bart's call: this is fundamental to ingest and we want to be
  able to modify it. Lenient (malformed sample lines skipped + counted, not fatal);
  handles HELP/TYPE, all four metric families + untyped, Go floats (NaN/±Inf/exponents),
  escaped label values, optional ms timestamps; type resolution strips
  `_bucket`/`_sum`/`_count` to the family. The pure mapping `scrape_to_series` is
  unit-tested in isolation from the HTTP fetch.
- *Label semantics match the remote-write inbound.* Every series carries
  `__name__=<metric>` as a label, fingerprinted with the same `fingerprint()`, so a
  metric ingested via scrape is byte-identical in identity to the same metric ingested
  via the gateway. Target labels are authoritative: a colliding exposed label is
  renamed `exported_<key>` (Prometheus `honor_labels: false`).
- *Synthesize `up` + `scrape_duration_seconds`.* Like Prometheus, so a down/erroring
  target is recorded as `up=0` data rather than silent absence.
- *Auth = plain HTTP + optional bearer.* `--scrape-bearer` accepts `@/path` to read the
  token from a file (keep secrets off argv). HTTPS/mTLS to targets is deferred.

**Why these specifics.** Sharing the existing connection + batcher (rather than a
second client) keeps the agent one process, one socket; the `--keep` allow-list and
the per-fingerprint decision cache extend to metric series unchanged. Reusing the
fingerprint convention is what makes scrape-ingested and push-ingested metrics
interchangeable at query time.

**Known gaps vs Alloy (deferred, not built).** Relabeling / `metric_relabel`;
Service/Endpoints/EC2/Consul/DNS SD; HTTPS/mTLS to targets; native (sparse)
histograms; exemplars/OpenMetrics extras; per-target `honor_labels`/`honor_timestamps`;
scrape WAL/durability — the agent stays at-most-once, same as the log path. A
deployment needing any of these still runs a real Alloy/Prometheus and pushes through
the gateway.

**Status.** Implemented in `crates/agent/src/{promparse.rs,scrape.rs}` (new, fully
unit-tested) + `discovery.rs` (annotation SD + `spawn_scrape_scheduler`) + `main.rs`
(metrics batcher arm, `flush_metrics`, shared `ship_frame` reconnect helper,
dual-signal Hello, `--scrape-*` flags). Sealed by `scripts/smoke-agent-metrics.sh`:
a stub `/metrics` (3 exposed samples) → agent (`--no-discovery --scrape-target`) →
scry-ingestd → bucket → `scry-list`/`scry-query` asserts exactly 5 rows land (3 exposed
+ synthesized `up` + `scrape_duration_seconds`) and query back loss-free.

## D-046: scry-webui multi-target — pick one of N configured queryds by id

**Context.** D-040's `scry-webui` dialed a single `--queryd`. Bart runs more than
one `scry-queryd` he wants to query from the same browser tab — a local
dev daemon and the remote gothab one (reached via an SSH `-L` forward) — and
switching between them meant restarting the server with a different `--queryd`.
The constraint from D-040 stands: the browser must **never** be able to name a
raw upstream address (SSRF).

**Decision.** Make `--queryd` **repeatable** as `id=host:port`
(`--queryd local=127.0.0.1:4101 --queryd gothab=127.0.0.1:4100`); the first
listed is the default. A single bare `host:port` is still accepted (id
`default`) for the common one-target case; once there's more than one, every
entry must be named. The server holds a `Vec<Target { id, label, addr }>`
allowlist where `addr` is `#[serde(skip)]` — it never crosses the wire. A new
auth-gated `GET /api/targets` returns the `{id, label}` list + the default id.
`POST /api/query` reads the selected target from the **`X-Scry-Target` header**
(a target *id*, resolved server-side against the allowlist): absent/empty → the
default target; unknown id → **400** (distinct from the 502 an unreachable
upstream gives). The frontend gains a `target` form field + a `targets()` signal
seeded from `/api/targets` after login; in browser mode `HttpTransport` sends the
selected id as `X-Scry-Target`, and `QueryForm` always shows a target `<select>`
(even with one target, so it's clear which daemon answers). The desktop shell is
unchanged — `TauriTransport` still dials a raw `addr`.

**Rationale.**
- *SSRF invariant preserved.* The browser only ever sends an opaque id; the
  address mapping lives server-side. An attacker-controlled header can at worst
  pick another already-allowed upstream or get a 400 — never reach an arbitrary
  host. The raw address is `serde(skip)` so it can't leak through `/api/targets`.
- *Symmetry with the byte-pipe.* Routing is a one-line id→addr lookup before the
  existing relay; the server still has zero protocol knowledge.
- *Always-shown selector.* Even a single target renders the dropdown, so the
  answering daemon is never ambiguous and adding a second target needs no UI
  change.

**Status.** Implemented in `crates/scry-webui/src/{lib.rs,query.rs,main.rs}`
(`Target`/`parse_targets`/`resolve_target`, `/api/targets`, `X-Scry-Target`
routing) + frontend (`store.ts` `target`/`targets`/`fetchTargets`,
`transport-http.ts` header, `QueryForm.tsx` selector). Sealed by the extended
`scripts/smoke-webui.sh` (two stub queryds with distinct markers; asserts
`/api/targets` lists both + default and never leaks the addr, header routing hits
the right upstream, default when header absent, unknown id → 400) + new
`tests/query.rs` integration tests.

## D-047: Config-driven agent pipeline (TOML)

**Date:** 2026-06-08
**Status:** accepted

The scry-agent's processing pipeline — how labels are reshaped and which
fields are extracted before records go on the wire — is owned by a **TOML
config file** (`--config`, `SCRY_AGENT_CONFIG` env), usually mounted from a
Kubernetes ConfigMap. The file is read once at startup; a ConfigMap change is
applied by restarting the DaemonSet (no live reload).

**Decision.** Split the agent's configuration into two domains:

- **Flags own runtime.** Where to connect (`--server-addr`), intervals,
  batch sizes, `--scrape-target` URLs stay on CLI flags (or their env
  equivalents). These are deployment-specific but don't need team-level
  review.
- **Config owns the pipeline.** Label manipulation, field extraction, and
  per-signal keep filters go in the TOML file. These are the "how" of
  processing and benefit from review/version-control.

Six features in the first cut:

1. **Per-signal `keep`** — the global `--keep` flag is rejected when
   `--config` is set; move matchers into `[logs] keep` and `[metrics] keep`.
2. **`label_map`** — surface a pod label (`k8s_<key>`) under a chosen
   stream-label name, suppressing the `k8s_<key>` twin so the value isn't
   double-indexed.
3. **`static_labels`** — inject fixed labels on every log stream / metric
   series (e.g. `cluster = "gothab-prod"`).
4. **JSON body fields → stream labels** (`[logs.json] labels`) —
   low-cardinality fields promoted to stream identity (fingerprinted →
   postings). Each unique value spawns a distinct stream fingerprint, so a
   high-cardinality field here is expensive (sparse streams, many postings).
   Deliberately no hard cap — operators are expected to choose low-card
   fields.
5. **JSON body fields → per-entry attributes** (`[logs.json] metadata`) —
   high-cardinality data stored in the `Map<Utf8,Utf8>` attributes column,
   SQL-queryable without stream proliferation.
6. **Metric `label_map`** — rename exposed metric label keys (e.g.
   `container_name` → `container`), applied before the `exported_<key>`
   collision check.

**Label precedence** (low→high, later wins):

1. Non-core base labels (`k8s_<key>` from pod labels)
2. `label_map` surfaced names (moved from `k8s_<key>` slots)
3. `json.labels` extracted fields
4. `static_labels`
5. Core keys (`namespace` / `pod` / `container` / `node`) — always
   authoritative

**`deny_unknown_fields`** is set on every section so a typo'd key
(`static_label` vs `static_labels`) fails loudly at startup rather than
silently no-op.

**Rationale.**

- *ConfigMap-native.* Kubernetes operators are used to editing YAML/TOML in
  ConfigMaps; adding yet another `--flag` for every pipeline concern would
  bloat the `Args` struct and make per-cluster overrides painful.
- *Single source of truth for the pipeline.* A team can PR the config file
  the same way they PR anything else; the `--config` + `--keep` bail ensures
  there's never ambiguity about which keep filters are active.
- *No wire/storage changes needed.* The scry backend already stores
  arbitrary stream labels (→ postings) and per-entry structured metadata
  (→ `Map<Utf8,Utf8>` column). All six features are purely agent-side
  transforms.
- *No live reload.* A restart is cheap and avoids the complexity of
  watching for file changes, hot-swapping `LabelFilter`s mid-stream, and
  reasoning about partial application. The DaemonSet is already a restart
  boundary.

**Status.** Implemented in `crates/agent/src/config.rs` (`FileConfig`,
`LogsSection`, `JsonSection`, `MetricsSection`, `LogPipeline`,
`JsonPipeline`, `MetricPipeline`, `resolve()`, `load()`, `compile()`,
`from_global_keep()`). Integrated in `crates/agent/src/main.rs`
(`--config`/`SCRY_AGENT_CONFIG` flag, `config::resolve` at startup,
`enrich_cache` in the batcher loop), `crates/agent/src/stream.rs`
(`enrich_labels`, `enrich_entry`, `json_scalar`, `json_attr`),
`crates/agent/src/scrape.rs` (`relabel_scrape`), and
`crates/agent/src/discovery.rs` (static_labels/label_map parameters on
`spawn_scrape_scheduler`, `stamp_target`). 20+ unit tests. Sealed by
`scripts/smoke-agent-config.sh` (CRI log fixture + stub `/metrics` + TOML
config → agent → scry-ingestd → bucket → scry-query, 10 assertions covering
features 1/3/4/5/6; feature 2 proven by the `enrich_labels` unit test).

## D-048: scry-agent kubelet/cadvisor scraping + label-selector pod SD

**Date:** 2026-06-08
**Status:** accepted

D-045 made the agent a Prometheus scraper (static `--scrape-target` +
`prometheus.io/scrape` annotation SD). Two pieces needed for real k8s parity
with Prometheus/Alloy were deferred because they need TLS, a ServiceAccount
bearer token, and new RBAC: **kubelet/cadvisor scraping** (per-container and
kubelet-self metrics, served over HTTPS on :10250) and **node-exporter-style
discovery** (scrape pods by a label selector, no annotation required). D-048
adds both, agent-side, reusing the existing scrape→wire pipeline.

**Decisions (locked with Bart).**

- **node-exporter SD = pod-label selector, node-local.** Reuses the existing
  node-field-selected pod watch — **no new pod RBAC**. A `[[metrics.scrape_pods]]`
  job names a `selector` (`matchLabels` AND semantics), `port`, and optional
  `path`/`scheme`/`job`; a matching pod on this node becomes a scrape target.
  Annotation SD still takes precedence when both apply. Cluster-wide
  Service/Endpoints SD stays out of scope (it would need cluster RBAC the
  per-node DaemonSet shouldn't hold).
- **Kubelet reached via `https://${NODE_IP}:10250`,** with `NODE_IP` from the
  **downward API** (`fieldRef: status.hostIP`) wired to the new `--node-ip` /
  `NODE_IP` flag. The address is a template — `${NODE_IP}` / `${NODE_NAME}`
  are interpolated at startup, erroring if a referenced token is empty.
- **Kubelet TLS = configurable, default `insecure_skip_verify = true`.** The
  kubelet serving cert rarely has a SAN matching the IP we dial, so skip-verify
  matches Prometheus' stock cadvisor job. A `ca_file` (PEM bundle) opts into
  verification instead. We dropped a TLS `server_name` override — reqwest+rustls
  can't cleanly override the verified hostname, and `insecure_skip_verify` /
  `ca_file` cover the practical cases.
- **Kubelet endpoints = `/metrics/cadvisor` (job=cadvisor) + `/metrics`
  (job=kubelet),** both on by default, individually togglable.
- Consistent with D-047: **config owns the pipeline** (the `[metrics.kubelet]`
  block + `[[metrics.scrape_pods]]` jobs live in the TOML file), **flags own
  runtime** (`NODE_IP` is a flag/env).

**Per-target TLS + rotating bearer.** reqwest bakes TLS config at client-build
time, so a single shared client can't vary verification per request. The agent
keeps a `ClientPool` — `Mutex<HashMap<TlsProfile, reqwest::Client>>` —
lazily building (at most) one client per distinct `TlsProfile`
(`{insecure_skip_verify, ca_file}`). Standard targets all share the default
verify-on profile (one client); kubelet adds one skip-verify client. The
`ScrapeTarget` bearer becomes a `BearerSource` (`Literal | File(PathBuf)`),
and `BearerSource::File` is **re-read inside `fetch` per scrape** — so a
projected ServiceAccount token (rotated hourly) is followed for free, and the
existing `--scrape-bearer @file` form folds into the same path. A file read
every scrape interval is negligible.

**RBAC.** Kubelet scraping needs a new ClusterRole rule —
`apiGroups:[""] resources:["nodes/metrics","nodes/proxy"] verbs:["get"]` —
because the kubelet delegates authz to a SubjectAccessReview on those
resources. Pod-label SD needs **no** new RBAC (the existing pod watch already
covers it).

**Frozen.** `scrape_to_series` / `relabel_scrape` (the pure scrape→wire
mapping) and `stamp_target` (static-labels + relabel application) are unchanged
— their existing tests are untouched. New functionality is layered around them
(`BearerSource`, `TlsProfile`, `ClientPool`, `pod_matches`,
`assemble_pod_target`, `build_kubelet_targets`, `resolve_kubelet_address`) to
minimize regression risk.

**Status.** Implemented in `crates/agent/src/config.rs` (`KubeletSection`,
`TlsSection`, `PodScrapeJobSection` file structs; `KubeletConfig`,
`PodScrapeJob` runtime forms on `MetricPipeline`), `crates/agent/src/scrape.rs`
(`BearerSource`, `TlsProfile`, `ClientPool`, per-scrape bearer re-read in
`fetch`), `crates/agent/src/discovery.rs` (`pod_matches`, selector path in
`build_scrape_target`, `assemble_pod_target`; `spawn_scrape_scheduler` takes a
`ClientPool`), and `crates/agent/src/main.rs` (`--node-ip`,
`build_kubelet_targets`, `resolve_kubelet_address`, `resolve_bearer` →
`BearerSource`). Manifests: `deploy/k8s/agent-rbac.yaml` (nodes/metrics+proxy
rule), `deploy/k8s/agent-daemonset.yaml` (`NODE_IP` env + `--config` arg +
ConfigMap mount), new `deploy/k8s/agent-config.example.yaml`. Sealed by
`scripts/smoke-agent-kubelet.sh` (self-signed HTTPS + bearer-gated stub serving
`/metrics/cadvisor` + `/metrics` → agent `[metrics.kubelet]` config → scry-ingestd
→ bucket → scry-query; asserts 6 rows land, both endpoints scraped, both
scrapes auth'd over TLS-skip-verify, and the `cluster` static label rides all
rows). Pod-label SD needs the k8s pod watch the smoke omits → proven by the
`pod_matches` / `build_scrape_target` unit tests (same approach as D-047
feature 2). Known gaps vs Prometheus/Alloy (deferred): Service/Endpoints SD,
per-job TLS for pod-SD targets, mTLS client certs, hot config reload.

## D-049: One `scry` multicall binary — the operator bins are subcommands

**Date:** 2026-06-15
**Status:** accepted

scry has always been framed as an "opinionated **single-binary** replacement for
the Grafana stack," but the workspace shipped nine separate operator binaries
(`scry-ingestd`, `scry-queryd`, `scry-query`, `scry-list`, `scry-agent`,
`scry-gateway`, `scry-webui`, `scry-compact`, `scry-retention`). D-049 makes the
single-binary promise real: one `scry` binary dispatches every operator role via
a clap subcommand.

**Subcommand map (locked with Bart).**

| subcommand      | former binary    | role |
|-----------------|------------------|------|
| `scry ingest`   | `scry-ingestd`   | ingest server daemon |
| `scry query`    | `scry-queryd`    | query **daemon** (binschema wire on :4100) |
| `scry get`      | `scry-query`     | one-shot query **CLI** |
| `scry list`     | `scry-list`      | catalog inspector / reconciler |
| `scry agent`    | `scry-agent`     | k8s log-collection + scrape agent |
| `scry gateway`  | `scry-gateway`   | foreign-protocol fan-out hub |
| `scry web`      | `scry-webui`     | browser query UI + relay |
| `scry compact`  | `scry-compact`   | size-tiered compaction |
| `scry retention`| `scry-retention` | per-signal TTL retention |

The **`query` vs `get` split** resolves a naming collision: the daemon and the
one-shot CLI both wanted "query." The daemon keeps `scry query` (it's the
long-lived counterpart to `scry ingest`); the one-shot CLI becomes `scry get`
(you *get* a result and exit). The website's two-role mental model — `scry
ingest ×N`, `scry query ×N`, both scaling independently — drove the daemon
keeping the `query` name.

**Mechanics.** Each former-bin crate is now **library-only**: it exposes a
`pub struct Args` (still deriving `clap::Parser`, so it embeds as a
subcommand-variant payload) and a `pub async fn run(args: Args) ->
anyhow::Result<()>` carrying the old `main` body minus the `Args::parse()` and
the per-crate `tracing_subscriber` init. The new `crates/scry` bin owns the
clap `Subcommand` enum, a **single** `tracing_subscriber` init, and the **single**
process-global `#[global_allocator]` (jemalloc, shared through `scry-alloc`) — a
binary may declare only one, so the per-daemon allocators all collapse here.
Package names are unchanged
(`scry-ingestd` is still the crate; it just no longer has a `[[bin]]`), so the
dispatcher imports `scry_ingestd::{Args, run}` etc. **Hard replace** (Rule #8):
no compat shims, no old binary names — the Dockerfile builds one `scry`, k8s
manifests set `command: ["scry","<role>",…]`, smoke scripts invoke `scry
<role>`, and the StatefulSet/Deployment were renamed `scry-ingest`/`scry-query`
to match the site.

**Dev harnesses stay separate.** `noise-spewer` (load generator) and
`scry-gateway-probe` (gateway fixture builder) are NOT folded in — they're
test-only and keep their own `[[bin]]` targets, built explicitly by the smoke
scripts.

**Status.** Implemented: `crates/scry/{Cargo.toml,src/main.rs}` (dispatcher);
the nine role crates lib-ified (`Args` + `run`, `[[bin]]`→`[lib]`, allocator/
tracing-subscriber deps dropped where they only served the bin); `Dockerfile`
builds/copies one `scry`; `deploy/k8s/*` commands + resource names updated;
`scripts/smoke*.sh` + `scripts/profile-query*.sh` rewritten to subcommand form;
website hero one-shot example → `scry get`. The full smoke suite is the exit
criterion — a green run proves subcommand dispatch is behaviour-identical to the
old per-bin invocations.

## D-050: Label discoverability — metadata frames over a catalog label cache

**Date:** 2026-07-02
**Status:** accepted

The query UI let you type a matcher `name=value` but never showed you what you
*could* match on. You learned matchable labels only by running a query and
eyeballing columns — and for **metrics** even that failed (results carry
`fingerprint/ts/value`, never the labels). D-050 adds a first-class "what can I
match on?" capability, surfaced in the UI as both inline autocomplete on the
matcher fields and a browsable Labels panel.

**The label truth already exists — it just wasn't queryable.** Every
metrics/logs block ships a **postings sidecar** (`label_name, label_value,
fingerprints`); the in-memory `PostingsIndex` holds `name → value →
fingerprints`. That is the authoritative label surface. Enumerating every
block's postings on each metadata request would defeat the point, so the answer
is a **materialized view, not a new source of truth.**

**Cache = catalog tables, warmed lazily, reaped on block lifecycle.** Two new
catalog tables keyed by block UUID: `block_labels(block_uuid, label_name,
label_value)` and `block_labels_warmed(block_uuid)` (a block with zero labels is
still marked warmed so it isn't refetched forever). A metadata request lists the
candidate blocks for the signal + time window (the same `list_*_candidates` path
a data query uses), fetches the postings of any not-yet-warmed block through the
shared `PostingsCache`, enumerates the pairs, and upserts them. The answer is
then a `SELECT DISTINCT … WHERE block_uuid IN (…)` union, sorted. **Expiry is
free:** `delete_blocks` already runs when a block is compacted away or reaped by
retention, and it now also deletes that block's cache rows. The cache can never
outlive its source data because it is keyed by, and reaped with, the block.

**Multi-instance is a non-issue precisely because it's derived data.** Under
v0.9 each instance's catalog converges independently. Each instance therefore
warms its *own* label cache off the same immutable blocks; a cold instance is
only slower on the first hit, never wrong. No cross-instance coordination, no
Valkey involvement — the metadata path is deliberately Valkey-agnostic like the
rest of the query engine.

**Locking discipline.** `Catalog` is `!Sync` (rusqlite `RefCell`); the daemon
wraps it in a `Mutex`. The warm path is three phases so the guard is never held
across an `.await`: (1) lock → list candidates + read warmed set; (2) drop lock
→ async postings fetches; (3) re-lock → upsert. A block whose postings fetch
fails (a peer deleted it mid-flight) is skipped *without* being marked warmed,
so a later request retries it.

**Per-signal fidelity.** Metrics + logs get full-fidelity discovery from
postings. **Traces** carry no postings — names are the static promoted-column
set (`service.name`, `service.namespace`, `deployment.environment`) and values
come from a `SELECT DISTINCT arrow_cast(col,'Utf8')` over the candidate trace
blocks. **Profiles** carry their labels inside the opaque pprof blob, so
metadata is empty (the form directs you to SQL). Trace-attribute discovery
beyond the three promoted columns, and profile labels, are deferred.

**Wire shape.** Four new `QueryFrame` variants (`proto/query.schema.json`):
`LabelNamesRequest` (0x02) / `LabelValuesRequest` (0x03) carry the signal + an
optional `[ts_min, ts_max]` window (same `*_present` companion convention as
`QueryRequest`, per the binschema-optional caveat); `LabelNamesResponse` (0x20)
/ `LabelValuesResponse` (0x21) each carry one sorted, deduplicated string list
and are terminal (one request → one response → close). scry-webui stays a **dumb
byte-pipe** — the metadata frame rides the exact same relay as a query, so
D-040/D-046 are preserved and the browser sends only an opaque target id.

**One implementation, two callers.** The warm/enumerate/DISTINCT core lives in
`crates/query/src/metadata.rs` (`collect_label_names` / `collect_label_values`,
both taking `&Mutex<Catalog>`). The `scry query` daemon's wire handlers and the
`scry get --list-label-names` / `--label-values <name>` CLI mode are thin
wrappers over it, so the daemon and the one-shot CLI can never disagree about
what a signal exposes. The CLI mode also gives `scripts/smoke.sh` a clean
assertion path: the metrics/logs legs assert the spewer's label keys appear and
a deterministic key's values match.

**Frontend.** `fetchLabelNames`/`fetchLabelValues` (`desktop/src/protocol/
client.ts`) build the frames and ride the existing `Transport`. The store
(`desktop/src/store.ts`) caches names per scope (signal/time/target) and values
lazily per name, resetting on scope change under a monotonic sequence guard so a
stale in-flight response can't clobber a newer scope. The matcher inputs
autocomplete via native `<datalist>`; the new `LabelBrowser` panel lists
keys → values and click-adds a matcher.

**Status.** Implemented across proto/catalog/query/server/CLI/frontend; sealed
by the `query_e2e` metadata test and the `SIGNAL=metrics|logs|both` smoke legs.
Deferred: an age/size cap on the cache (block-lifecycle reaping is the only
expiry today), regex/non-promoted trace-attribute discovery, and profile labels.

## D-052: `scry tail` — a separate, best-effort live-tail surface (never merged with history)

**Date:** 2026-07-03
**Status:** accepted

Stored records only become queryable after a block seals (`--block-max-age-secs`,
default 60s → visible in ~60–90s). That lag is fine for the query engine's
correctness contract but makes "what is happening *right now*?" hard. `scry tail`
adds live visibility **without touching that contract**: it is a distinct surface,
not a query mode.

**Why not fold live data into query results.** Every earlier design we sketched
(replay the WAL tail into a query, stream ingesters → queriers and union with S3)
died on the same rock: the moment live data must *merge* with stored data, you owe
deduplication — a record can be both in a writer's in-memory buffer and in a block
it already uploaded. Dedup here is not row-identity (blocks are UUID-addressed, not
content-addressed) but a per-writer **segment watermark**, and it needs a
restart-safe WAL sequence and a `wal_seg_max` in block meta that today's format
doesn't carry. A **pure live tail has no correctness contract at all** — it is
explicitly lossy, unordered across servers, and "roughly now" — so it never
touches S3, never merges, and has nothing to dedup. That is the entire reason it's
easy to reason about, and the reason we built *only* this and deferred the merged
"history + gap + live in one pane" view.

**Subscription-as-a-stream: the request socket IS the delivery socket.** A tail
client opens a normal native-wire connection, does the Hello handshake, and sends
one `Subscribe { signal, matchers[] }` frame. The server then sprays matching
`TailRecord` frames back down that same connection until the client hangs up
(socket EOF = unsubscribe) or sends `Goodbye`. No reverse dial, no callback
endpoint, no lease/TTL, and **no Valkey on the data path** — Bart's explicit
steer ("an extra pointless hop"). Two new `Frame.msg` variants (`Subscribe`=0x50,
`TailRecord`=0x51) in `proto/ingest.schema.json`; `ERR_BAD_MATCHER`=8 for an
unparseable matcher spec.

**Zero cost when nobody is tailing.** A process-local `SubscriptionRegistry`
(`crates/server/src/tail.rs`) holds an `AtomicUsize` subscriber count. The logs
ingest path reads it **once per batch** (one relaxed load); `== 0` → the exact
pre-tail decode path, byte-for-byte. Only with ≥1 subscriber does a batch decode
through `TappingLogsAppender`, a `LogsAppender` decorator that snapshots the
subscriber handles **once per batch** (a single read-lock, not per entry),
attaches stream labels by fingerprint, evaluates each subscriber's `LabelFilter`
per entry, and forwards matches. Storage is authoritative and untouched — the tap
only *reads* records as they flow into the scratch builder, so the sealed block is
identical to the untapped path. The idle overhead is one relaxed atomic load **per
batch** (~60 records), not per record; the perf sentinel
(`SIGNAL=logs scripts/smoke.sh`) reads **3.08 CPU-µs/record** with the tap present
but no subscriber — within noise of the pre-tail baseline, as expected.

**Delivery is `try_send` — drops, never blocks.** Each subscriber owns a bounded
channel (4096). The tap `try_send`s; a full/closed channel bumps a drop counter and
moves on. A slow tail client can never backpressure ingest — losing records under
load is the contract, not a bug.

**Matcher reuse.** The agent's Prometheus-style keep-matcher grammar (D-043 —
`key=value|!=|=~|!~`, whole-string-anchored regex, AND semantics) was the right
language for "which streams do I want?", so it was lifted verbatim out of
`crates/agent/src/filter.rs` into a shared `scry-match` crate (`LabelFilter` /
`Matcher` / `MatchOp`) that both the agent and the tap depend on. Kept out of
`scry-proto` so `regex` doesn't leak into every proto dependent.

**The tap also works without storage.** The forward path lives in *both* the
storage-backed and the count-only logs branches, so a storage-less
`scry ingest --listen` still serves `scry tail`. This is what lets
`scripts/smoke-tail.sh` be **self-contained — no Garage, no Valkey**: it stands up
a bare ingester, a filtered tail (`service="api"`) and an unfiltered tail, spews
`--signals logs`, and asserts the filtered tail sees only `service=api` while the
unfiltered tail sees all three services (and that records only arrive for a
subscription that was live when they were sent).

**Client (`scry tail`, crate `crates/tail`).** One TCP connection per `--ingest`
(repeatable); trailing positional args are the matchers. Records fan into one
`mpsc` and print to **stdout** — `<rfc3339 ts> <LEVEL> {labels} body` — while every
diagnostic goes to **stderr** via `eprintln!`, deliberately *not* `tracing` (the
shared `scry` subscriber routes tracing to stdout, which would interleave logs with
the record stream). Ctrl-C aborts the tasks, closing the sockets → the server sees
EOF and deregisters.

**Scope.** v1 is **logs only** (Bart's actual complaint) and **static
`--ingest` discovery**. Deferred: metrics tail (a structurally identical
`MetricsAppender` tap), Valkey instance-registry auto-discovery, a queryd
front-door fan-in, and the merged history+live view (the `wal_seg_max` +
restart-safe WAL seq + segment-granular dedup milestone). Live tail is a genuine
side-surface — Bart uses live logs "a single hand per year" — so the design bias
throughout was *minimize the blast radius on the ingest hot path and the block
format*, not maximize completeness.

## D-053: queryd live-tail front-door + Valkey ingester registry

**Date:** 2026-07-03
**Status:** accepted

D-052 shipped `scry tail --ingest host:port` — the client dials each ingester by
address. That is the right *debug* primitive but the wrong *blessed* path: an
operator shouldn't have to know (or enumerate) the live ingester set, and in a
multi-instance deployment that set changes as instances come and go. D-053 makes
the query daemon the **front door**: `scry tail --queryd Q:PORT` talks to queryd,
which discovers the live ingesters itself and fans their records back. **Both
paths stay** (Bart's call): `--queryd` is primary/documented; `--ingest` remains
for Valkey-free direct debugging.

**queryd is a transparent relay — the frames are reused, not re-specified.** The
relay speaks the *identical* D-052 tail sub-protocol on both sides: downstream to
the CLI (Hello → HelloAck → Subscribe → `TailRecord`…) and upstream, where it acts
as a tail *client* to each ingester via the shared `scry_tail::dial_subscribe`
primitive (lifted out of the CLI's `tail_one`). No query-schema (`QueryFrame`)
involvement at all — a `TailRecordOutput` read off an upstream is re-emitted
verbatim with `build::tail_record` downstream.

**A separate `--tail-listen` port, not the query port.** queryd's query wire
(`QueryFrame`) and the tail sub-protocol (`Frame`) are different binschema unions
whose first-byte tags collide (both begin at 0x01), so they cannot be
discriminated on one socket. The relay therefore binds its own listener; unset ⇒
no front-door. This keeps the query path byte-for-byte unchanged.

**The ingester registry — the first instance-address use of Valkey.** Nothing
stored an instance's *network address* in Valkey before (the lease and pub/sub
are content/coordination, not topology). `scry-valkey::registry` adds one: an
ingester with `--valkey-url` set `SET`s `scry/tail/ingesters/<writer_uuid> =
<advertised addr>` with a `PX` TTL, renewed every `ttl/3` (reusing the lease
idiom — **server-side expiry, no client clocks**; a crashed instance's key
vanishes within one TTL). Discovery is one **read-only Lua `eval`** that `SCAN`s
the prefix and `GET`s each value — SCAN-in-Lua is allowed because it mutates
nothing. `Drop`/`deregister` best-effort compare-and-`DEL`s (keyed on the
instance's own addr, like the lease release) so a clean shutdown frees the key
immediately rather than waiting out the TTL. No new `fred` features.

**No Valkey ⇒ refuse, loudly.** Without a registry there is nothing to discover.
A `--tail-listen` queryd with no Valkey completes the handshake, reads the
`Subscribe`, then replies `Error(ERR_TAIL_UNAVAILABLE=9)` and closes — an explicit
refusal the client renders, not a silent empty stream that looks like "no logs
match." (`--ingest` direct tailing never hits this; only the relay refuses.)

**Advertise-address resolution — auto-detect where safe, else demand an explicit
IP.** An ingester must advertise an address a *peer* can dial, so `--listen
0.0.0.0` is not directly usable. Resolution (only when Valkey is present — a
no-Valkey ingester never registers, so `--listen 0.0.0.0` stays fine and
backwards-compatible), in order: (1) `--tail-advertise-addr` / `$SCRY_TAIL_ADVERTISE_ADDR`
wins; (2) else a **concrete** `--listen` IP is advertised verbatim (zero-config
bare-metal); (3) else a wildcard bind + `NODE_IP` (the k8s downward-API env
already used by D-048) → `<NODE_IP>:<port>` (zero-config k8s); (4) else a **hard
error at startup** — "cannot determine tail advertise address for a wildcard
`--listen`; set `--tail-advertise-addr` or `NODE_IP`, or bind a concrete IP." No
local-interface enumeration (fragile / wrong on multi-homed hosts, per Bart) —
the common cases are covered and the rest is an explicit ask.

**Live rediscovery.** While a tail streams, the relay reconciles its upstream set
every `--tail-rediscover-interval` (default 5s): dial newly-appeared ingesters,
drop those whose key vanished (or whose upstream task ended — a restarted
ingester is re-dialed), keep the rest. A per-client bounded `mpsc` fans all
upstreams into one downstream writer; client EOF/`Goodbye`/write-error tears down
every upstream (each socket close deregisters that subscription at its ingester).

**Sealed by `scripts/smoke-tail-queryd.sh`** (needs only a dev Valkey — the
ingesters run storage-less and the relay never touches the object store, so no
Garage): two registering ingesters + a `--tail-listen` queryd + `scry tail
--queryd`. It proves **fan-in** by spewing to A only (count rises) then B only
(count rises again — the delta can only be B, since A is idle, so both were
discovered and dialed), the **filter** (`service="api"` excludes worker/scheduler,
every line well-formed), and the **refuse path** (a Valkey-less `--tail-listen`
queryd rejects the subscription with `code=9` and streams nothing).

**Deferred (unchanged from D-052):** metrics tail via the relay (logs-only, as
v1), merged history+live, per-tenant/ACL on the relay, and re-subscribing an
upstream that flaps within one TTL (best-effort).

## D-054: merged history+live query view, with per-writer WAL-segment dedup

D-052/D-053 gave us `scry tail` — a pure best-effort *side-surface*: live-only,
lossy, never merged with stored history, so it needs no deduplication. D-054 is
the piece that was deliberately deferred there — **"request the last minute": one
coherent recent view that unions the stored parquet blocks (history) with the
still-in-flight records at the ingesters (live), deduplicated across the seam.**
`scry query --live` (and `scry-query-probe --live`); **logs only** for v1.

**The hazard.** A query is a separate process from the ingesters, so it samples
the catalog (blocks) and the ingesters' in-flight state at slightly different
instants. Across a block-commit boundary that yields either a **gap** (a record
already drained from the builder but its block not yet visible to the query) or a
**double** (a record visible in both the freshly-committed block *and* the still-
un-drained builder). Because blocks are UUID-addressed, not content-addressed,
you cannot dedup by row identity. You dedup by a **per-writer WAL-segment
watermark**.

**The dedup invariant (the one idea the whole design rests on).** The unit of
dedup is a **WAL instance** = `(writer_id, signal, shard)`. Each signal ingests
across `INGEST_SHARDS = 8` independent WAL sequences per instance (all sharing one
`writer_uuid`), so segment numbers are only comparable *within* one
`(writer, signal, shard)`. Let `H(writer, signal, shard)` be that instance's
**durable segment high-water** — the highest WAL segment fully committed to a
block. A live record `r` tagged `(writer, shard, seg)` is included **iff its
segment is above the high-water**. Blocks cover segments `≤ H`; the retained ring
covers a recent suffix including `seg > H`. Coverage is disjoint at the watermark
⇒ no gap, no double.

**`H` is a persistent, monotonic high-water in the catalog — not recomputed from
live blocks.** Two realities force this: (1) **sharding** — the key must include
`shard`, or a bare `writer_id` key mixes 8 incomparable sequences; (2)
**compaction** groups by `(signal, date, level)` *across writers*, so a merged L1
block can't carry a single writer's scalar watermark, and recomputing
`max(wal_seg_max)` over live blocks would **regress** the moment a watermark-
bearing L0 block is merged away. So a `wal_watermarks(writer_id, signal, shard →
seg_max)` table is advanced *atomically with `insert_block`* (monotonic-max
UPSERT; never decremented by supersede/delete). A block becomes queryable and `H`
advances in the same transaction, so a live record is dropped exactly when its
block is visible. Merged blocks carry `wal_seg_max = None` harmlessly — the L0
blocks they merged already advanced `H`. Peers' blocks arriving over pub/sub
advance `H` in `apply_event`'s `Created` arm too, so a query-only queryd's catalog
carries every writer-shard's high-water.

**Absent-watermark is `None`, not `0` (the segment-0 gap).** WAL segments are
**0-based** (`Wal::open` starts a fresh instance at seq 0). So "no block yet for
this `(writer, shard)`" cannot be represented as `H = 0` — that would claim
segment 0 is durable and silently drop a fresh ingester's first-segment records
from the live view *before its first flush* (a gap, defeating the whole purpose).
The dedup selector is therefore `Option`-aware: `get_watermark → None` ⇒ **nothing
durable ⇒ keep every live record**; `Some(h)` ⇒ drop `seg ≤ h`. `Some(0)` (first
block sealed segment 0) legitimately covers segment 0; `None` must not.
`live_record_is_durable(seg, wm)` is a pure, unit-tested helper
(`crates/server/src/query_service.rs`) exactly so this boundary can't silently
regress.

**Components.**
- **Watermark plumbing** (all signals, cheap, signal-agnostic): `BlockMeta`
  gains `wal_seg_max: Option<u64>` + `wal_shard: Option<u32>` (both
  `serde(default)`); `BlockBuilder::{set_wal_seg_max,set_wal_shard}`; the
  `Pipeline` stamps them in `spawn_upload` right after it `rotate()`s the WAL
  (the sealed segment id) and before `finish_and_upload`, so both land in the
  `meta.json`. `insert_block` writes the two columns *and* `advance_watermark` in
  one transaction; `reconcile_from_bucket` advances from every meta seen.
- **Retained recent-window ring** (the live source, logs only): `LiveRing`
  (`crates/server/src/live_ring.rs`) — a bounded, per-writer, always-on deque of
  `LiveLogRecord { wal_shard, wal_seg, ts, severity, labels, body, attributes }`,
  evicting by age (`--live-window-secs`, default 90) **and** a hard byte cap
  (`--live-window-max-bytes`, default 128 MiB). The segment is only known *after*
  commit, so a `RetainingLogsAppender` `LogsAppender` decorator (sibling of the
  D-052 `TappingLogsAppender`, nesting inside it when both are active) collects
  the batch's entries during phase-1 decode; `ingest_decoded` now **returns the
  `SegmentId`** it appended to, and phase 2 stamps that seg + the connection's
  shard onto the collected records and pushes them into the ring. Storage path
  unchanged; always-on but bounded, independent of whether anyone is querying.
- **Ingester live-query endpoint** (reuses the ingest `--listen` port + the
  D-053 Valkey registry): two new frames on the ingest union — `LiveQuery`
  (**0x52**: signal + matchers + optional ts range + optional `body_contains`)
  and `LiveBatch` (**0x53**: `writer_uuid` once + records each carrying
  `wal_shard` + `wal_seg` + ts/severity/labels/body/attributes). The server
  snapshots the ring, applies the predicate (`scry_match::LabelFilter`, substring,
  ts range), and replies with one `LiveBatch`. An ingester that advertises for
  tail advertises for live-query too (same addr/port) — no new registry, no new
  advertise flag.
- **Query daemon merge + dedup** (`scry query`): on `live && logs`, plan blocks
  as usual (EvictOnNotFound one-replan preserved), then — **no Valkey ⇒ reply
  `QUERY_ERR_LIVE_UNAVAILABLE` (0x0005) and close** (refuse, not silently degrade)
  — discover ingesters via Valkey, fan out `LiveQuery` with a short deadline and
  bounded parallelism (dead/slow ingester skipped + logged), convert each reply
  immediately, and enforce per-peer plus aggregate row/byte limits before dedup
  survivors with `live_record_is_durable`. Resource-limit breaches return
  `QUERY_ERR_RESOURCES` rather than silently truncating. Build a logs
  `RecordBatch` schema-identical to the
  block-backed table, register it as a `MemTable` (`logs_live`), and expose a
  `CREATE VIEW logs AS SELECT * FROM __logs_blocks UNION ALL SELECT * FROM
  logs_live` so both the default `SELECT * FROM logs` **and** any user SQL
  referencing `logs` transparently span the seam. `scry-server` stays Valkey-
  agnostic — it takes a `&dyn LiveDiscovery` (mirroring the engines' `&dyn
  Fence`); `scry query` injects the Valkey-backed impl over the D-053 registry.
  Live queries bypass the result cache entirely (results are time-varying).

**Sealed by `scripts/smoke-live.sh`** (needs Garage + a dev Valkey): one storage
+ Valkey ingester (short `--block-max-age-secs`, long `--live-window-secs`) and a
Valkey-backed query daemon *sharing the ingester's SQLite catalog* (so the
watermark advanced by `insert_block` is immediately visible to the dedup via the
SQLite WAL — no convergence needed, intervals set huge). With `N` ≡ total logs
ingested, it asserts: **(a) live half** — before any flush, `probe --live` sees
all `N` in-flight rows while blocks-only sees `< N` (the segment-0 gap the
`unwrap_or(0)` bug used to drop); **(b) history half** — after the flush, blocks-
only sees exactly `N`; **(c) dedup exact** — after the flush the ring *still*
holds all `N` (window ≫ elapsed) yet `probe --live` sees exactly `N`, not `~2N`
(the watermark dropped the now-durable ring copies — no double across the seam);
**(d) refuse** — `probe --live` against a Valkey-less daemon is refused with
`0x0005` and streams nothing, while a plain query against it still works.

**Deferred:** metrics/traces/profiles merged view (logs-only v1); `scry get`
local one-shot live-merge (daemon-only, mirroring D-053's front-door); per-
tenant/ACL on the live endpoint; partial-block rewrite at the TTL boundary
(unrelated); making the live endpoint a streaming subscription (bounded request/
response snapshot for v1). Cross-ref D-052/D-053 (the tail surface this reuses).

## D-055: catalog snapshot bootstrap — fast query-daemon cold start

**The problem.** A `scry query` daemon keeps its catalog on an ephemeral
`emptyDir` (the catalog is derived state, fully rebuildable from the bucket — no
PVC). But rebuilding it means `Catalog::reconcile_from_bucket`, which issues **one
network GET per `*.meta.json` for every block in the bucket, unconditionally** —
the `insert_block` dedup only saves the SQLite write, not the round-trip. So cold
boot costs O(total blocks) GETs, every restart, and "takes ages" once the bucket
is large.

**The fix (stateless, no PVC).** A writer with an authoritative catalog
periodically uploads it as **one object** — `_catalog/snapshot.sqlite` — and a
cold consumer **restores that one object on boot** (a single GET), then lets its
existing incremental cursor-poll fill the small delta since the snapshot. The
`emptyDir`/rebuildable property is kept; only the *bootstrap mechanism* changes.

**Why one SQLite object.** The snapshot is produced with `VACUUM INTO` on a
**separate read-only connection** to the live catalog (a consistent, defragmented
copy taken through a read transaction — safe against the concurrent
writers/readers on the shared connection, and never touches the shared `Mutex`).
It's uploaded as a single object, so a reader always sees a whole, valid catalog —
a torn read is impossible. No JSON sidecar (that would reintroduce a two-object
consistency window); the schema version rides *inside* the db.

**Producer needs no lease.** Uploading a snapshot is **non-destructive** — it
overwrites one key, last-writer-wins, and every copy is a valid full catalog. So
unlike compaction/retention (D-036/D-037, single-winner for *correctness*),
snapshot production is safe on every instance and is deliberately **not** hooked
into the lease-guarded maintenance loop (which pauses without a Valkey lease). It
runs as an independent `--catalog-snapshot-interval` background task in `scry
ingest` (default 300s, `0` disables; requires `--storage --catalog`). In the
single-instance home deployment that's exactly one uploader; multi-instance just
means N redundant uploads (a bandwidth cost, noted as a future lease-gate
optimization).

**Cross-version safety — the load-bearing subtlety.** `Catalog::init_schema` has
**no `ALTER` migrations** (`CREATE TABLE IF NOT EXISTS` only). That is safe today
*only because* the catalog is always created fresh by the current binary — an
assumption snapshots break (a snapshot written by binary vX, restored by vY). So
the catalog schema version travels in the db as `PRAGMA user_version`
(`CATALOG_SCHEMA_VERSION`, stamped on every open); `restore_snapshot` reads it and
**refuses a snapshot whose version doesn't match**, and the caller falls back to a
full reconcile. Bump `CATALOG_SCHEMA_VERSION` whenever the DDL changes. (A real
`ALTER`-migration framework is deferred — until then, a version bump costs one
cold reconcile, then the next snapshot is written at the new version.)

**Reserved prefix.** `_catalog/` is reserved for snapshots and explicitly skipped
by every block walk (`reconcile_from_bucket`, the cluster `poll_once`/`full_walk`)
so a snapshot object is never mis-parsed as a block sidecar.

**Consumer.** `scry query`, before opening the catalog, if the local file is
absent, calls `restore_snapshot`; `Restored{blocks}` logs and serves immediately,
while `NoSnapshot` / `VersionMismatch` / any error fall through to an empty catalog
exactly as before (the daemon's own poll + full-walk loops — spawned
unconditionally, Valkey or not — repopulate it). `--no-snapshot-restore` forces a
cold catalog. Manifests updated: the ingest statefulset adds
`--catalog-snapshot-interval=300s`; the queryd deployment **drops** the
`catalog-seed` init container and the `catalog-reconcile` sidecar (restore-on-boot
+ the daemon's built-in convergence replace both), keeping the `emptyDir`.

**Sealed by `scripts/smoke-catalog-snapshot.sh`** (Garage only — no Valkey): one
storage ingester with a 3s snapshot interval; asserts **(a)**
`_catalog/snapshot.sqlite` appears once the catalog is populated; **(b)** a cold
`scry query` (catalog absent, full-walk disabled) logs "restored catalog from
bucket snapshot" and a probe returns the ingester's `N` rows immediately (restore,
not reconcile); **(c)** after a second spew, the daemon's poll loop lifts the
count to `N+M` (snapshot + delta, no double-count); **(d)** a fresh reconcile over
the bucket counts exactly the block sidecars (the `_catalog/` object is never a
block) with no parse failures.

**Deferred:** a real `ALTER TABLE` migration framework (v1: version mismatch ⇒ one
full reconcile); lease-gating snapshot production to cut redundant multi-instance
uploads; snapshot history/GC and compression; folding restore into `scry get` /
one-shot query paths. No wire-protocol change — object-layout + boot-path only.

**Follow-up (2026-09-26): snapshots stream instead of buffering.** Both directions
used to hold the whole database in memory, which conflicts with the bounded-memory
principle for a catalog that grows with the bucket. Upload now streams the
`VACUUM INTO` file as an 8 MiB-part multipart upload (a single PUT when it fits in
one part), and verifies the size did not change. Restore streams into the
temporary file and refuses an object larger than 16 GiB before reading it. It
verifies the length, fsyncs, and removes stale SQLite `-wal`/`-shm`/`-journal`
sidecars of both the temporary and the target path before the rename. A leftover
WAL from an earlier catalog must never be replayed into the restored database. The
parent directory is fsynced after the rename. The transfer helpers
(`scry_objstore::upload_file` / `download_to_file`) live in `scry-objstore` so
other snapshot producers reuse them.

---

## D-056 — `scry replay-opensearch`: high-speed OpenSearch → scry replay bench

**Problem.** We want to know *where scry gives up* — the ingest throughput
ceiling — against a realistic corpus, and the most realistic corpus available is
an existing multi-TB OpenSearch cluster. scry already speaks OpenSearch as a
*sink* (`crates/gateway/src/opensearch.rs` writes via `_bulk`), but there was no
*reader* — nothing to scroll documents *out* of a cluster and replay them into a
`scry ingest` server at a controlled rate.

**Decision.** A new first-class multicall role `scry replay-opensearch` (lib
crate `scry-replay-opensearch`, wired into `crates/scry`): read a whole index
oldest→newest via **PIT + `search_after`**, map each `_source` to a scry log
record by convention (overridable field flags), and ship it over the native wire
at an **auto-ramping** record rate that **holds at the knee** the moment scry
sustains back-pressure. A progress bar over the `_count` corpus plus a rolling
stats line show the ceiling hands-off.

**Reader (`os.rs`).** `POST /<index>/_count` seeds the progress-bar length;
`POST /<index>/_pit?keep_alive=…` opens a point-in-time; `POST /_search` pages
with `sort:[{<ts_field>:asc},{_shard_doc:asc}]` + `search_after` (cursor = the
last hit's `sort` array), `track_total_hits:false`; `DELETE /_pit` closes it
best-effort. `_shard_doc` is the PIT tiebreaker. Auth is one of none / HTTP basic
(common on self-hosted OS, absent from the sink) / bearer / AWS SigV4 — the last
three via the shared `scry-httpsig` crate (see below). PIT (not the legacy
`scroll`) is the v1 API; a `scroll` fallback for pre-2.4 clusters is deferred.

**Mapping (`map.rs`, pure + unit-tested).** `doc_to_record`: **timestamp** from
`--timestamp-field` (default `@timestamp`) — RFC3339 string *or* epoch number
(s/ms/µs/ns auto-detected by magnitude) → unix-nanos; **missing/unparseable ⇒
carry-forward the previous doc's timestamp** (docs arrive in sort order, so the
cursor is monotonic; seeded with ingest-now before the first valid ts), counted
as `ts_inherited`. **body** = first present of `--body-field` (default
`message,body`); missing ⇒ empty, counted `body_missing`. **severity** =
`--severity-field` (default `severity,log.level,level`) — numeric passthrough
(already OTel 1–24) else string level mapped to the band start (inverse of
`scry_tail::severity_name`); absent ⇒ INFO(9). **service label** = first present
of `--service-field` (default `service.name,service,app,k8s_app` — the sink's
`SERVICE_KEYS` priority, so an OS-sink→replay round-trip is stable). **Stream
labels** (low-card, fingerprinted via `scry_proto::fingerprint`) = `service` +
`--label-field` values; **attributes** (per-entry, high-card OK) = every other
scalar flattened to dotted keys, capped at `--max-attrs` (64). The original
`@timestamp` is preserved as the record timestamp — a **faithful copy**, not
ingest-now.

**Wire (`wire.rs`) — hand-rolled, not `scry-client`.** The bench needs per-ack
**status** (`ACK_THROTTLED`/`ACK_REJECTED`) and **latency**, which
`scry_client::Client` deliberately hides (it collapses acks to `()` credits). So
the loop is the spewer's proven Hello/HelloAck + `build::batch` +
`zstd::encode_all(_, 3)` + framing, with a reader task that stamps a send-`Instant`
per `batch_id` and reports `(status, latency)` back; one reconnect-and-resend on
link drop. `scry-client` is left untouched.

**Pacing + auto-ramp (`pace.rs`).** A per-record token bucket (`Pacer`) advances a
deadline by `n/rate` and `sleep_until`s. The `RampController` starts at `--rate`
(500 rec/s), adds `--rate-step` (500) every `--rate-step-interval` (15s) up to
`--rate-max` (0 = unbounded) — **but freezes permanently** the first interval that
saw sustained `ACK_THROTTLED` *or* ≥90% inflight saturation (`Stats::interval_pressure`).
Hold-at-knee auto-finds the ceiling without overshooting into a rejection storm.

**Observability (`stats.rs`).** An `indicatif` bar (len = `_count`) whose message
is refreshed each second: target vs achieved rec/s, inflight/max, ok/throttled/
rejected counts, ack p50 latency, and the `ts_inherited`/`body_missing` tallies.
The final summary is also logged via `tracing::info!` so it survives a non-TTY
(the bar itself is hidden when stderr isn't a terminal).

**Pipeline (`lib.rs`).** Two stages over a bounded `mpsc(4)`: a **fetcher** task
runs the PIT `search_after` loop and streams pages of `_source`; the **sender**
maps each doc, groups consecutive records into per-fingerprint `LogStream`s,
flushes at `--batch-records` (5000), paces, and ships. `tokio::select!` folds in
the ramp tick and the 1s UI tick. Drain-once-to-PIT-open-time is the core;
`--follow` past open-time is deferred.

**Shared HTTP+SigV4 → new leaf crate `scry-httpsig` (D-056a).** `build_http_client`
(custom-CA trust, was `gateway/src/tls.rs`) and `SigV4Signer` + `build_sigv4_signer`
(was `gateway/src/aws_sign.rs`) are exactly what the reader needs and must not be
duplicated (Rule #2). Both moved **verbatim** into `crates/httpsig`
(`client.rs`/`sigv4.rs`), pulling the `aws-config`/`aws-sigv4` deps out of gateway
into it; gateway now depends on `scry-httpsig` and its call sites in
`cli.rs`/`opensearch.rs` repoint to `scry_httpsig::…`. A reader depending on the
fan-out-hub crate would be the wrong dependency direction — a shared leaf crate is
correct.

**Sealed by `scripts/smoke-osreplay.sh`** (Garage only, no Valkey): a python3 stub
OpenSearch implementing `_count`, `_pit` (POST open / DELETE close), and `_search`
`search_after` over M=50 synthetic docs (ascending epoch-ms `@timestamp`,
round-robin `api`/`worker`/`scheduler`, 2 docs missing `@timestamp` and 2 missing
`message`) → `scry replay-opensearch --page-size 10` (forces multiple pages) →
`scry ingest --storage` → Garage → `scry list`/`scry get`. Asserts the reconciled
catalog holds exactly 50 rows in ≥1 logs block, `scry get` scans 50 back,
`--matcher service=api` selects 17 (labels preserved), `--grep "log line"` selects
48 = 50 − 2 empty-body (bodies preserved), and the replay summary reports
`ts_inherited=2` / `body_missing=2` (carry-forward + empty-body accounting). No
wire-protocol change — reuses the existing `Batch`/`LogsBatch`.

**Deferred:** `--follow` live-tailing past PIT open-time; PIT `slice` parallelism /
multi-connection fan-out for when a single reader caps below scry's ceiling; the
legacy `scroll` fallback for pre-2.4 clusters; metrics/traces/profiles replay
(logs-only); resumable checkpointing of the `search_after` cursor.

## D-057: daemon status pages + Valkey-aggregated fleet view

**The problem.** Only `scry ingest` had an operator status surface — the hand-rolled
HTTP/1.1 server in `crates/server/src/stats.rs` (`serve_stats` + a `StatsProvider`
trait + `ServerMetrics`). `scry query` had nothing; its observability was logs only.
And in a multi-instance deployment (v0.9: 1–N instances on one bucket coordinated
via Valkey) there was no single place to see the whole fleet — you'd curl each
instance's endpoint separately, and query instances had no endpoint at all.

**The shape.** Both daemons expose an **opt-in** status HTTP endpoint,
`--stats-listen` (a bare flag defaults to `127.0.0.1:4098`; pass `host:port` to
override). Opt-in preserves the ingest hot-path: with the flag absent, no
`ServerMetrics` is built and the ingest path pays zero metrics cost — byte-for-byte
the pre-D-057 behaviour. Query metrics are always built, and a Valkey-connected
queryd always heartbeats its snapshot regardless of whether its optional HTTP page
is enabled. When both an ingest and a query instance publish into Valkey, **each
heartbeats its full status snapshot**, and **either page renders the whole fleet from
Redis** — every ingest and query instance — marking which entry
is the local reporter. Per the design call: *no privileged local rendering path when
Valkey is present* — every field that could come from the local instance is also in
Redis, so the page is a pure function of the fleet snapshot set (self included via
the same SCAN), not a local-first merge. With no Valkey, the page falls back to a
single local snapshot (`source: "local"`).

**Keeping `scry-server` Valkey-agnostic.** The seam discipline of D-038/D-039 holds:
`scry-server` never depends on `scry-valkey`. The serde envelope `StatusSnapshot
{ role, instance_id, addr, now_unix_ms, uptime_secs, rss_kib, data }` (with a
role-specific `data: serde_json::Value`) and two traits live in `scry-server`:
`LocalStatus` (produce this instance's snapshot — implemented by `ServerMetrics`
role=`ingest` and the new `QueryMetrics` role=`query`) and `FleetSource` (async;
supply the *other* instances' snapshots as opaque JSON blobs). `serve_status(addr,
local, fleet, self_id, shutdown)` serves `GET /stats.json` (`{ source, self_id,
instances: [StatusSnapshot…] }`) and `GET /` (a self-contained dashboard that polls
`/stats.json` every 1s, groups instances into Ingest/Query sections, diffs
successive polls keyed on `instance_id` for per-instance rates, and badges the
`self_id` entry "this instance"). `scry-valkey` only ever stores/returns opaque JSON
strings — exactly like the tail registry stores opaque addrs — via the new
`status.rs`: `StatusRegistration::spawn` `SET`s `scry/status/<uuid> = producer()`
with a `PX` TTL (6s) and, **unlike the tail registry whose value is static**,
re-invokes the producer and re-`SET`s the fresh JSON every `ttl/3` (~2s) so the live
counters actually reach Redis; `discover_status_blobs` is one read-only Lua `SCAN`
over `scry/status/*`. Each daemon crate owns a tiny `ValkeyFleetSource` newtype
implementing `FleetSource` over `discover_status_blobs` (the small duplication that
keeps the dependency arrow correct).

**Query metrics.** Most of what a query dashboard wants is already live state on
`QueryService`, read at snapshot time with no hot-path cost: postings/bloom/result
cache hit-miss (`*CacheStats`), `GreedyMemoryPool.reserved()`, catalog block count +
live row count (new `Catalog::live_row_count`), and a Valkey-connected bool (from the
client's health watch). The only genuinely new counters — queries aren't per-record
hot, so plain atomics — are `queries_total`, `queries_in_flight` (an RAII
`QueryInFlight` guard that on drop decrements the gauge, folds wall-time into
`query_nanos_total`, and counts an error unless `mark_ok` was called), plus
`rows_returned_total` / `bytes_scanned_total` bumped once per terminal path in
`emit_scan_complete`. Attached via `QueryService::with_metrics(Option<Arc<QueryMetrics>>)`.

**Identity.** An ingest instance keys its status on its persistent `writer_uuid`
(the same id it uses for blocks / tail registration). A query instance has no
persistent writer id, so it mints one ephemeral `Uuid::now_v7()` at startup and
reuses it as its Valkey client id, its status-registry key, and its `self_id`.

Sealed by `scripts/smoke-status.sh` (dev Valkey only — no Garage): a storage-less
`scry ingest --stats-listen --valkey-url` + a `scry query --stats-listen
--valkey-url` on one Valkey, asserting each page's `/stats.json` (source `valkey`)
lists **both** instances with the correct role and a `self_id` that resolves to
exactly one listed entry — i.e. fleet aggregation works from either side — plus a
Valkey-less `scry query --stats-listen` serving a one-entry `source: "local"` page.

**Deferred:** auth (the endpoint is loopback-only, no auth, like the old stats
page); a persisted history / time-series of the counters (the page diffs live polls
client-side, nothing is retained server-side); gateway/agent status surfaces
(ingest + query only for now).

## D-059: query safety net — default 1h look-back window + always-on activity log

**Problem.** A `scry query` (daemon or local `scry get`) with **no time bounds**
(`Query.ts_min`/`ts_max` both `None`) is a footgun: `table::time_overlaps(meta,
None, None)` lets *every* block through, so candidate selection fans out over the
entire catalog. In production this looked exactly like a hang — the webui relay
504'd at 30s and the 1536Mi queryd pod periodically OOMKilled — while a probe with
even a 5-minute window returned in 3s. Two gaps: (a) an unbounded query silently
does O(catalog) work, and (b) nothing logs mid-scan, so a legitimate heavy query
is indistinguishable from a dead process.

**Decision.** Two independent guard-rails, both on by default.

**(A) Default look-back window.** A pure, injected-`now` helper
`scry_query::apply_default_window(&mut Query, now_unix_nano, window_nanos) -> bool`
(next to `Query` in `crates/query/src/lib.rs`, mirroring retention's testable-clock
pattern): when the query carries **neither** bound it sets `ts_min = now - window`
(leaving `ts_max` open so recent data is never excluded by clock skew) and returns
`true`; an explicit bound of *either* kind is a no-op, and `window == 0` disables.
`DEFAULT_QUERY_WINDOW_SECS = 3600` (one hour). Scanning three years stays possible
— you just ask for it explicitly (`--from/--until`, or `--default-window-secs 0`).
Applied at **both** entry points: the daemon (`QueryService::run_query`, *before*
the tracing span + `list_candidates`, so the span logs the effective bounds; window
from the `default_query_window_nanos` field / `with_default_window` builder /
`--default-query-window-secs` flag) and local `scry get`
(`crates/query/src/cli.rs`, right after building `Query`, covering the local-bucket
*and* `run_remote` paths — idempotent with the daemon's own apply; `--default-window-secs`
flag). Both `info!` when a default is applied.

**(B) Always-on activity log + candidate counter.** `QueryMetrics` gains
`blocks_scanned_total: AtomicU64` (bumped by `record_candidates(n)` from
`candidates.len()` — the pre-pruning fan-out, exactly what explodes on an unbounded
query) and an `activity_snapshot() -> (queries_total, in_flight, blocks_scanned)`.
Crucially, `QueryMetrics` is now **always built** in `scry query` (previously
D-057-gated on `--stats-listen`): the lightweight query atomics are a few `Relaxed`
ops. The HTTP page remains opt-in, while the Valkey fleet heartbeat is always enabled
when queryd is connected to Valkey so `FleetStatusRequest` includes queryd itself. A
background task (`tokio::time::interval` + `MissedTickBehavior::Skip`,
like the convergence loops) logs the per-interval delta every
`--stats-log-interval` secs (default 30; `0` disables): `queries_in_flight`,
`queries_started`, `blocks_scanned`, so a runaway query is visible in `kubectl logs`.

**No deployment change.** The new defaults (1h window, 30s activity log) activate on
image upgrade; the existing `scry query --listen … --catalog …` command needs no new
flags.

**Deferred:** a per-query cost budget / admission control (hard row/byte cap that
aborts a scan mid-flight); a `slow query` log keyed on elapsed time; surfacing the
default-applied fact to the client (it's server-log-only today).

## D-060 — Agents relay stateless host status through ingestd (2026-08-20)

**Decision:** Scry agents report current operational status over their existing native
TCP ingest session. Agents do not connect to Valkey and do not persist an identity.
The logical fleet identity is `agent/<node>` where `node` is `--node-name`/`NODE_NAME`
when configured and otherwise the machine hostname. The UUIDv7 generated at process
startup remains a boot identity used to distinguish and fence restarts, not a fleet
key.

A new best-effort `AgentStatus` frame contains the live session id, a monotonically
increasing sequence, and an existing `StatusSnapshot` JSON document. It is negotiated
with `CAP_AGENT_STATUS` in `HelloAck`; an agent sends no such frames to an older ingest
server or gateway that does not advertise the bit. This keeps protocol v0.1 and permits
a server-first rolling upgrade despite old decoders rejecting unknown frame tags.
Status frames receive no acknowledgement and consume no batch inflight credit.

The agent sends an initial report and refreshes it every five seconds. Reports cover
accurately available runtime state: queues and pending batches, successful batches,
records and wire sizes, filter drops, reconnects, RSS and uptime. Prometheus-scrapable
`scry_*` metrics remain separate future work: status is current internal accounting,
not a historical telemetry transport.

The ingest connection authenticates the report's host/version/boot identity through
`Hello`, validates its session and sequence, canonicalizes the envelope, and hands it
to a non-blocking relay. ingestd retains a local copy so its status endpoint shows
connected agents without Valkey. When Valkey is configured it also publishes the
snapshot under the existing `scry/status/*` discovery prefix with a server-controlled
20-second TTL. Updates and deletion are fenced by a random per-connection owner token
stored in a second expiring owner key, so a late old connection cannot overwrite or
delete its replacement.

A graceful protocol `Goodbye` immediately removes the report if that connection still
owns it. EOF, process death, network partition, and ingestd death do not actively
delete it; the TTL removes it within 20 seconds. ingestd never renews an agent report
without receiving a fresh frame. Status/Valkey failures never block or fail data
ingestion.

The standalone `/stats.json`/HTML status surface includes agents. D-057 Phase 2 now
also exposes the same live registry through `FleetStatusRequest` / `FleetStatusResponse`
on the queryd wire. The fleet source is attached whenever queryd has Valkey,
independently of the opt-in `--stats-listen` HTTP page; without Valkey queryd returns
`QUERY_ERR_FLEET_UNAVAILABLE`. scry-webui remains a dumb authenticated byte-pipe and
the SolidJS Fleet screen polls the selected queryd through the shared browser/Tauri
transport.

## D-061 — Durable compaction lineage and retractable query attempts (2026-08-23)

**Decision:** A compacted block's committed `meta.json` contains the sorted,
deduplicated full transitive UUID closure it replaces. The closure includes direct
and intermediate inputs and is bounded to 584 UUIDs / 24 KiB, matching fanout 8
through L3. Startup rejects a compaction fanout/level policy that cannot fit this
contract. Local SQLite lineage is a rebuildable index over sidecars, not the source
of truth; conflicting incomparable terminal descendants are a fork and fail closed.

The output `meta.json` PUT remains the logical commit point. After it succeeds, the
catalog must atomically publish the output, lineage, superseded inputs, and durable
physical-reap eligibility even if the lease is subsequently lost. Compaction grace
is an eligibility timestamp, never an inline sleep. Maintenance retries pending
input deletion independently and removes data/index objects before `meta.json`, so a
partial reap remains discoverable and repairable.

The query protocol advertises `QUERY_CAP_ATTEMPT_SUPERSESSION`. If an input disappears
after response bytes have begun, queryd may send `ResponseSuperseded` naming the old
and next attempt. The client discards all provisional Arrow schema, dictionaries,
batches, rows, and counts and requires a fresh schema. Queryd re-lists candidates,
reacquires live rows, creates fresh eviction/IPC/cache state, and admits only a fully
flushed final attempt to the result cache. Retries are bounded; incapable clients,
lineage forks, unresolved live inputs, unstable repair, and exhausted attempts fail
terminally rather than returning partial data.

Because Valkey convergence is advisory, a 404 triggers authoritative targeted
signal/day reconciliation. Concurrent repair is single-flight per partition with a
short TTL, process-wide bounded metadata GET concurrency, one wall-clock deadline,
and before/after listing stability checks. Reconciled metadata and stale-row
resolution are applied under one catalog lock. Label metadata requests use the same
planning-time repair and never return a silently incomplete union.

**Rollout:** First deploy lineage-aware writers/queryd and all capable first-party
clients while retaining the existing non-zero compaction grace. Bootstrap and verify
lineage-bearing catalogs, monitor live blocks, pending reaps, lineage claims, repair
failures, resets, and query errors, and run data/metadata/live-query smokes. Only then
set compaction grace to zero. Retention grace remains independent. Do not remove the
compatibility grace path until the fleet has completed this gate.

## D-062: Live log tailing in the UI (browser + desktop)

**Date:** 2026-08-28
**Status:** accepted

D-052 gave scry a live-tail surface, D-053 gave it a front door, D-054 gave it a
merged history+live *query*. None of the three had a client other than
`scry tail`. `QuerySpec.live` existed in the frontend and nothing set it. This
entry is the UI half: a **Live** toggle in Explore that keeps a logs result
growing as records arrive, in the browser (through `scry web`) and in the Tauri
desktop shell, over a real server push stream.

**Real push, not polling.** Bart's call, and the point of the feature: "otherwise
what is the feature for? We need some way to exercise it." Polling would have
been a smaller change that tested nothing the CLI doesn't already test.

**Both transports were request/response by construction.** `HttpTransport.query`
does `await res.arrayBuffer()`; the Tauri `run_query` command reads the socket to
EOF; `deframe()` demands a complete buffer. Nothing was *disabled* — there was no
path for bytes to reach the UI incrementally. So the streaming work is additive:
a `FrameStream` incremental deframer, a `tail(addr, request, onFrame, signal)`
method on `Transport` alongside `query`, and per-shell implementations. `deframe`
and `query` are untouched, so the one-shot path cannot regress.

**Pipeline the handshake, keep `scry web` protocol-free.** The tail sub-protocol
is Hello → HelloAck → Subscribe → records, which *looks* interactive and would
force protocol knowledge into the relay. It isn't: both
`scry-queryd/src/tail_relay.rs::serve_conn` and the ingester read frames
sequentially off a `BufReader` and do not care that the Subscribe arrived before
they replied. The client therefore writes **Hello and Subscribe in one flush**
and validates HelloAck-then-records on the way back. Both transports stay "write
some bytes, read a stream" and `scry web` stays the dumb byte-pipe D-040/D-046
made it — `POST /api/tail` reuses the same connect + `Body::from_stream` relay as
`/api/query`, with a `Semaphore` and an idle timeout of its own.

**A tail address is separate config, and its absence is reported.** queryd's tail
listener is a different port from its query port (D-053: the two binschema unions
collide on their first byte), so a webui target needs two addresses. A repeatable
`--queryd-tail id=host:port` attaches to an existing `--queryd` id; an unknown id
is a startup error. Targets without one simply have no live capability, and
`GET /api/targets` reports that as `live: false` so the toggle can disable itself
with a reason rather than failing on click. The browser still sends only an
opaque id — `Target.tail_addr` is `#[serde(skip)]` like `addr`, so the SSRF-safe
property of D-046 is unchanged. Requesting a tail on such a target is **409**,
kept distinct from 400 (unknown id) and 502 (upstream down).

**Separate admission and a separate idle timeout.** A tail holds its relay slot
for minutes; a query holds it for seconds. Sharing the 32 query permits would let
eight idle browser tabs starve every query, so tails get their own semaphore
(`--max-tails`, default 8). The 30s query idle timeout is equally wrong in the
other direction — a quiet log stream is not a stuck one — so tails get
`--tail-idle-timeout` (default 900s, `0` disables entirely).

**The seam is approximate, on purpose.** Tail records are best-effort: dropped
under load rather than backpressuring ingest, unordered across ingesters, never
deduplicated against stored history. The client subscribes **first**, then runs
the history query, then admits only records strictly newer than the history's
newest timestamp. Subscribing first means nothing logged during the query is
lost; the price is an overlap, which the seam resolves. Equal timestamps are
**excluded** rather than included, because a duplicated line is a visible lie
about what was logged while a line dropped at the exact seam nanosecond is
invisible — and for a best-effort tail, acceptable. This deliberately does not
pretend to be exactly-once: D-054's `live: true` merged query is the surface with
a real watermark, and it remains what the history half runs.

**The row shape is the seam between the two sources.** `LogRow` and its decoders
moved out of `ResultsTable.tsx` into `desktop/src/logs.ts`, joined by
`tailRecordToLogRow`. A query row and a pushed record become the same struct, so
the reader view, the severity chips, the ANSI stripping, the filter box and the
inspector rail work on live rows with no changes at all. The client-side buffer
is capped (5000 rows) and DOM updates are coalesced to ~4 Hz, because on a busy
stream the browser tab — not the server — is what falls over first. Overflow
drops the **oldest**: a running tail must scroll, not freeze.

**Auto-refresh for the other three signals.** The server tails logs only, so
Metrics/Traces/Profiles get the honest alternative: a re-run on a timer
(`off / 5s / 10s / 30s / 1m`). A tick re-applies the active *quick range* before
re-running, so "last 15m" slides forward instead of freezing at the minute it was
picked, and it skips while a run is in flight so a slow query can't stack ticks.
Only one of the two controls is ever offered, because only one of them is real.

**One generator quirk worth knowing.** binschema 0.6.x mangles a schema type
whose name collides with a JS global — the ingest schema's `Error` frame is
emitted as `class Error_Encoder` — but every *reference site* still says
`ErrorEncoder`, so encoding or decoding that variant dies with a `ReferenceError`.
That is precisely the frame carrying `ERR_TAIL_UNAVAILABLE`, i.e. the path a
Valkey-less queryd takes to explain a refusal. `scripts/gen-proto-ts.sh` appends
an alias per mangled class rather than rewriting generated logic, so the
"generated bindings are the single source of protocol truth" rule holds and the
patch becomes a no-op once binschema mangles its reference sites too.

**Verification.** `crates/scry-webui/tests/tail.rs` (8 tests) covers the auth
gate, 400 vs 409, that the tail address is dialled rather than the query address,
that records stream before upstream EOF, that tail admission is separate from
query admission, that dropping the body closes the upstream socket, and that a
quiet tail survives a disabled idle timeout. `scripts/smoke-webui-tail.sh` is the
end-to-end criterion: a real ingester → Valkey discovery → queryd front-door →
`scry web` → the **shipped** TypeScript client (`desktop/scripts/tail-probe.ts`
imports `HttpTransport` and `runTail` unmodified), asserting the target live
flags, that matching records decode while the subscription excludes the others,
that a target with no tail address surfaces as `LiveUnavailableError`, and that a
Valkey-less front-door's `ERR_TAIL_UNAVAILABLE` survives both relays as a typed
error. It needs only a dev Valkey — a ~30-line python stub answers the two
object-store requests a cold queryd boot makes.

## D-063: Staged deletions are published to a Valkey registry, not just pub/sub

**Date:** 2026-08-28
**Status:** accepted

Retention deletes a block in two steps: **stage** it (`mark_deleted` sets
`deleted_at`, so queries stop listing it) and, once the grace deadline passes,
**reap** it (DELETE the objects, drop the row). D-037 made the grace window
durable; D-039's `BlockEvent::SoftDeleted` tells peers about the staging so they
hide the same rows for the same window instead of discovering the deletion by
planning a query and hitting a 404.

That event only reaches instances **listening at that instant**, and pub/sub is
never replayed. Three situations slip through, and none is recoverable from
bucket state — because a staged deletion is *deliberately invisible* in the
bucket, the objects being exactly what the grace window preserves:

1. An instance that boots after the staging and seeds its catalog by walking the
   bucket. It finds the objects, still there, and inserts the blocks as live.
   Nobody re-announces the staging.
2. An instance that never saw the block's `Created`, so the `SoftDeleted`
   updated no rows, and a later poll or walk then inserts the block as live.
3. A walk that fetched a block's sidecar just *before* the objects were reaped,
   and inserts the row just after. The `Deleted` it may also have heard already
   went by.

**The registry.** Staging is mirrored into one Valkey key per block —
`SET <ns>/deleted/<uuid> "<staged_at>:<delete_eligible_at>" PX <ttl>` — read back
with a client-side `SCAN`. The grace deadline *is* an expiry, so `PX` does all
the housekeeping: an entry becomes irrelevant when the objects are reaped and
vanishes on its own. There is no cleanup pass, and a crashed reaper cannot leak
entries. The TTL carries `STAGED_TTL_MARGIN` (300s) of slack on top of the
window, for ordinary scheduling jitter.

**The value carries `staged_at`, not just the deadline, because deadlines must
never be compared across machines.** Reaping pending deletions is deliberately
lease-free (`scry_cluster::maintain`), so any instance holding a pending row
will eventually delete those objects. An absolute deadline written by an
instance whose clock runs behind therefore looks *already past* to every peer,
and they all reap immediately — collapsing the window everywhere at once. A
reader takes only the **duration** (`eligible - staged_at`) and re-bases it on
its own clock. Erring long is free (a late reap is idempotent and
`NotFound`-tolerant); erring short deletes data out from under live readers. The
same reasoning applies to the `SoftDeleted` event, whose apply path adopts the
duration too.

**Applying it is first-application-wins**, not `mark_deleted`'s `MAX(deadline)`:
the convergence path recomputes `now + grace` on every cycle, so keeping the
later deadline would push it forward forever and the block would never become
reapable. `adopt_peer_deletion` updates only rows with `deleted_at IS NULL`.

**Nothing is ever unstaged.** An entry survives its block's reap and stays for
the rest of its TTL as a **fence** — that is what covers case 3. Applying an
entry for a block nobody has is a no-op, so a lingering entry costs nothing, and
never issuing a multi-key `DEL` keeps the registry usable on a Valkey cluster.
Conversely the entry must not lapse while the work is outstanding: a reap that
stalls (crashed reaper, failing bucket) would leave objects with no entry
naming them, and the next instance to boot would walk the bucket and serve data
retention had hidden. So every retention pass re-announces every block that is
staged-but-not-reaped, and the entry stays alive exactly as long as the work
does.

**Applied *after* the inserts, which is what removes the need to remember
anything.** The obvious alternative was a pending-tombstone table: record a
`SoftDeleted` for a block we do not have, and consult it on insert. Bart's
framing killed it — at boot "we're not serving anything at all yet", so the
walker can insert everything, *then* read the registry and apply it, by which
time the rows exist and a plain update lands. No second place for deletion state
to live, no schema change. The same read covers case 2, and it is **sequenced
after** each convergence poll and full walk rather than run on an independent
timer: an insert immediately followed by the apply that hides it again is a
much smaller window than "whenever the timer next fires", and it cannot
interleave the other way round. At boot there is no window at all, because the
apply runs before the listener opens.

**The `SCAN` runs client-side.** It used to loop inside a Lua script, which was
wrong twice over: a script is atomic, so the server serves nobody — not a lease
renewal, not a publish — until the whole keyspace has been walked; and `SCAN` in
a zero-key script routes to a single node, so on a cluster it silently sees one
shard's entries. (`MATCH` filters what comes back but does not reduce the work.)
Reads and writes are **pipelined** in batches: staging runs inside the single
sink worker, where one awaited round trip per block would stall every other
event behind a large retention pass. A pipeline also routes per command, so it
stays correct on a cluster where one batch spans hash slots. Staging attempts
every uuid even when some fail, and reports how many landed — stopping at the
first error would leave peers holding a prefix of a staging the `SoftDeleted`
announced in full.

**Where the code lives, and why.** The retention engine is untouched: it takes a
`&dyn BlockEventSink` precisely so it never learns Valkey exists, and
`ValkeySink`'s publisher — already the Valkey-aware half of that seam — mirrors
`SoftDeleted` into the registry. The apply is
`scry_cluster::apply_staged_deletions` (pure, catalog-only, unit-tested);
`scry_valkey::converge_staged_deletions{,_logged}` is the list+apply both daemons
call. `scry-valkey` already depended on both `scry-cluster` and `scry-catalog`,
so this needed no new dependency edge.

**queryd now subscribes before its seed walk, and waits until it is actually
subscribed.** Previously the pub/sub consumer was spawned with the other
background loops, long after the boot walk — so during a walk that is O(every
block in the bucket) and can run for minutes, this instance heard nothing at
all. Most such misses self-correct, because the next poll or walk re-reads the
same bucket truth; `SoftDeleted` is the one that does not. Spawning is not
subscribing, though — `run_consumer` does its `subscribe_blocks` inside the task
— so the boot path waits on a `oneshot` the consumer fires on its first
successful subscribe, bounded (10s) so an unreachable Valkey delays readiness
rather than preventing it.

**Kept:** `BlockEvent::SoftDeleted` itself. It still does the work for peers that
already know the block, which is the common case in a converged fleet; the
registry covers the arrivals it cannot reach.

**Sealed by** real-Valkey integration tests in
`crates/valkey/tests/valkey_integration.rs` — the registry round-trips both
stamps, `ValkeySink` mirrors a `SoftDeleted` in and leaves the fence standing
after a `Deleted`, and a catalog holding a block "just seeded from the bucket"
stops listing it after `converge_staged_deletions` — plus `scry-cluster` unit
tests covering the apply, unknown blocks, a stager's slow clock, re-application
idempotency, and the re-announcement of unreaped work (with its counterpart:
once reaped, nothing is announced).

**Not done:** closing the sliver between a periodic insert and the converge that
follows it (would need the tombstone table after all), and any equivalent for
compaction's `Superseded` — that one *is* recoverable from bucket state, since
the merged block's `meta.json` is there to be found.

## D-064: One configurable Valkey key namespace per deployment

**Date:** 2026-08-29
**Status:** accepted

Every key and channel scry used was a hard-coded literal: `scry/lease/…`,
`scry/blocks/<signal>`, `scry/tail/ingesters/…`, `scry/deleted/…`,
`scry/status/…`. Two deployments pointed at one Valkey — a staging and a
production cluster, or two buckets that happen to share a cache — therefore
shared all of them. That is not a cosmetic collision: they contend for each
other's leases (one deployment's compaction blocks the other's), list each
other's instances in the fleet and tail views, and converge each other's block
events. Block UUIDs make a same-UUID data collision vanishingly unlikely, but
the lease and registry keys are not UUID-keyed and collide by construction.

`Keyspace` (in `scry-valkey`) is now the single place any of those strings is
built, and `ValkeyClient` carries one — so a key-building site reads the
namespace off the connection it already holds, rather than from a global or a
parameter threaded through every call. Both daemons take `--valkey-namespace`,
falling back to `$SCRY_VALKEY_NAMESPACE` and then to `scry`, which is exactly
what an existing deployment already has in its keys.

The namespace is validated to `[A-Za-z0-9_.:-]{1,64}`. `/` is our own separator,
and `*`/`?`/`[` are glob metacharacters in `SCAN MATCH` — either would make a
prefix scan match keys it does not own, or miss keys it does.

`scry-cluster` is deliberately Valkey-agnostic, so it keeps naming leases
**logically** (`lease/retention`, `lease/compact/<signal>/<date>/<level>`) and
`ValkeyLeaseProvider` prefixes them on the way out. The alternative — passing a
namespace into the cluster crate — would have put Valkey's addressing scheme
into the one crate written not to know about it.

**Sealed by** `Keyspace` unit tests (the default namespace reproduces the
historical keys verbatim; two namespaces share no key; glob and separator
characters are rejected) and a real-Valkey integration test that runs two
clients in different namespaces and asserts they share no lease, no tail
registration, no staged deletion, and no pub/sub channel.

---

## D-065: Metrics are tailable, through a sibling frame

**Date:** 2026-08-29
**Status:** accepted

Live tail (D-050/D-052/D-053) has been logs-only since it shipped, hard-coded
in four places: the queryd relay refused any non-Logs `Subscribe`, the CLI
rejected any `--signal` but `logs`, the ingest server only wrapped the logs
decode branch in a tap, and the UI's Live pill reported "logs-only" for
everything else. Underneath, though, the machinery was already
signal-parameterised — `SubscriptionRegistry` stores a `signal: u8` per
subscriber and snapshots per signal, the `Subscribe` frame carries a signal
byte, `dial_subscribe` takes one. Metrics tailing was a matter of filling in
the signal-specific parts.

Metrics are the natural second signal: they are the other one with a
high-frequency ingest path worth watching live, and the UI already has a chart
to put them in. Traces and profiles stay untailable — a span or a pprof blob is
not something a scrolling stream serves well — and both the server and the
relay now refuse them explicitly rather than accepting a subscription that
would never yield a record.

### A sibling frame, not a widened one

A log record is a *body* with a severity. A metric sample is a *float*.
`TailRecord` has `severity: u8` and `body: string` and nowhere to put an f64.
Three options:

1. **Widen `TailRecord`** with a `value: float64`. One frame, one decode branch
   — but 8 dead bytes on every log record forever, and each signal ignoring
   half the struct.
2. **Stringify the value into `body`.** No schema change at all, and Rust's
   `{}` on f64 is shortest-round-trip so nothing is lost numerically. But the
   frame's field names would lie about their contents and every client would
   parse a float back out of text.
3. **A sibling `TailSample` frame** (tag `0x54`) in the same union.

We took (3). The union is already how this schema models "different message,
different shape" — `LiveQuery`/`LiveBatch` are their own variants rather than
flags on an existing frame — and it keeps `TailRecord` byte-identical, so a
logs tail pays literally nothing for a feature it does not use. The cost is
that each client learns a second record frame, which is a `match` arm.

```
TailSample: tag(0x54) | signal u8 | ts_unix_nano u64 | metric_type u8
          | series_fingerprint u64 | value float64 | labels [LabelPair]
```

`series_fingerprint` is the server's own xxh3-64 over the sorted labels. It
rides along because the UI chart's grouped mode keys its lines on exactly that
column, so without it a live line could not be matched to a stored series
without re-deriving the hash client-side. `metric_type` comes off the series
dictionary entry, not the sample, so the tap caches it per fingerprint
alongside the labels.

Labels repeat per sample, as they already do per `TailRecord`. For metrics that
is a real cost — a wide scrape has thousands of series — but the tail is
bounded by its drop-on-full channel, not by its encoding, and consistency with
the existing frame beat the byte saving. The UI mitigates it differently: a
live metrics subscription always carries the `__name__` matcher of the charted
metric, so the server sends only the series being drawn.

### The client-side seam

The chart's stored half is **already aggregated**: queryd runs `date_bin(...)`
plus `avg/sum/min/max/count` and returns one value per (series, bucket). The
tail pushes **raw samples**. So the browser has to redo the server's bucketing
and reduction for the live half, and do it identically or the newest bucket
would visibly jump when the next refresh replaces a live value with a stored
one.

Two rules make that work (`desktop/src/metricsLive.ts`):

- **Accumulate, don't pre-reduce.** Each (series, bucket) keeps
  `{sum, count, min, max}`, not a running reduced value. That is what makes
  `avg` exact — you cannot average a stream of averages without their counts,
  and a bucket keeps receiving samples for as long as it is the newest one.
- **Live owns only strictly-newer buckets.** History covers up to some newest
  bucket `H`. A live sample landing *inside* `H` would give that bucket two
  competing values, and ours — computed over the sliver we saw — would be wrong
  and flickery. So samples at or before `H` are dropped; `H` keeps its stored
  value until a refresh completes it.

This is the same best-effort honesty as the logs seam, for the same reason: the
tail is lossy by construction, so the live tip of the chart answers "what is
happening right now", not "here is an exact aggregate".

Unlike logs, a live metrics view still runs the periodic refresh underneath
itself. Logs accumulate rows and a re-run would only reset the seam and blank
the pane; metrics need the stored half to keep advancing, or the chart freezes
everywhere except its right edge and the window never slides. `runMetricsChart`
re-bases the seam and evicts the live buckets the refresh has just made
authoritative, so the two compose. Live buckets are also evicted below the
window's lower bound on every re-derive, so a stream with refresh switched off
still cannot grow an unbounded bucket set.

**Not done here:** D-054's *merged history+live query* (`--live`) stays
logs-only — that is an exact, deduplicated surface with a WAL-segment
watermark, and giving metrics the same treatment is a separate piece of work.
This is the best-effort tail only.

**Sealed by** `scripts/smoke-tail-metrics.sh` (direct tail, front-door relay,
filter, well-formed `<ts> <metric> {labels} <value>` lines with numeric values,
logs unaffected and not cross-delivered, untailable signals refused), a
`TailSample` round-trip in `scry-proto::framing` that pins the tag and proves
the f64 survives bit-for-bit, four metrics-tap unit tests mirroring the logs
tap's, and 18 vitest cases over the bucket accumulator, the seam rule, eviction
and the merge.

## D-066: The full walk lists to learn UUIDs, and query timing rides its own frame

**Date:** 2026-08-30
**Status:** accepted, both halves complete — the walk fix, and the timing frame
end to end: schema, server emit, round-trip tests, the `# timing:` CLI trailer,
the browser decode, and the query-bar disclosure. Local `scry get` is the one
uninstrumented path (it does not go through `QueryService`).

### Part 1 — the full walk fetched 346,000 sidecars to learn nothing

Read off the running gothab cluster, not inferred: both scry pods were
permanently inside a full-bucket catalog walk. `scry-queryd` was walking
346,386 sidecar objects and `scry-server-0` 347,484, against the same Garage.
`poll.rs` fetched them in a plain sequential loop at roughly 5 GETs/sec, so one
walk took 15–20 hours — and the schedule was a fixed-rate 30-minute
`tokio::time::interval`, which a 15-hour job is always overdue for, so the walk
restarted the instant it finished. It had been running continuously for five
days. Every pass logged `inserted=0`.

The fix is that we were never required to fetch those objects at all.
`block_path` puts the block UUID **in the object key**
(`{signal}/{yyyy}/{mm}/{dd}/{writer_id}/{block_uuid}.meta.json`), so the
listing already names every block. The walk now loads the catalog's known UUIDs
once per pass and GETs only the listed keys that are not in that set. In a
converged steady state that is approximately zero GETs, which is precisely what
`inserted=0` had been reporting for five days.

**"Known" deliberately means every row in `blocks`, with no liveness filter** —
`Catalog::known_block_uuids()` exists as a separate method rather than reusing
`list_blocks()`, whose `superseded_by IS NULL AND deleted_at IS NULL` filter
would make the walk re-fetch every superseded block forever *and* re-insert
soft-deleted ones, silently undoing D-063's staged deletions on every pass.
That trap has its own test.

Three smaller corrections ride along. The walk now sleeps **after** completion
rather than on a fixed tick, so an overrunning walk idles instead of restarting
— independently correct even now that walks are cheap. A transient non-404 GET
error is counted and skipped instead of aborting the pass with `Err`, matching
what the unparseable-sidecar path already did; a single flaky GET had three
times in two days discarded ~15 hours of cursor progress. And the residual GETs
run under bounded concurrency (`buffer_unordered`, 16). The concurrency is last
on purpose: on its own it would only make a pointless walk hit the object store
harder, and it is safe only because the walk is now small.

One subtlety worth pinning: on a snapshot-restored boot (D-055) the boot seed
walk is skipped and a restored catalog carries no poll cursors, so the periodic
walk's immediate first tick is the only thing that seeds them. Sleeping *after*
the walk rather than before preserves that.

### Part 2 — timings are a separate frame, not fields on `EndOfStream`

Adding the phase breakdown to `EndOfStream` would have been the smaller diff
and would have been wrong. `EndOfStream` is written through `write_and_tee` and
is therefore baked into the result-cache entry, so timings living inside it
would replay the *original* query's breakdown on every 2 ms cache hit —
misleading exactly when someone is reading the number to chase a slow query.

`QueryStats` (tag `0x1E`) is its own frame, written outside the tee and always
fresh. It is emitted immediately **before** `EndOfStream`, so the terminator
stays the terminator and every existing client's "saw terminator → stop" loop
keeps its shape; a client that does not know the tag skips one frame.

Units are **microseconds**, not milliseconds: ms would round the entire
cache-hit path to 0. The frame is always sent, never opt-in — it is ~120 bytes
once per query, and an opt-in flag guarantees the number is absent precisely
when it is wanted.

**Nothing is smeared.** `server_total_us` is measured independently of the
phases, and the client renders `total − Σphases` as an explicit `other` bucket
rather than distributing the remainder across named phases. DataFusion's
`time_elapsed_opening` / `time_elapsed_scanning_total` / `elapsed_compute` are
summed *across partitions* and can legitimately exceed the wall-clock phase
containing them, so they are a separately labelled group and never timeline
slices.

**A query is not spread across queriers**, contrary to the assumption that
prompted this: each daemon converges its own catalog and reads blocks itself,
and the webui picks exactly one upstream per request via `X-Scry-Target`. The
only outbound fan-out is `fetch_live_from_ingester`, which dials **ingesters**
for the `--live` merge — so per-node timing means that live fan-out (a
`LiveNodeTiming { addr, elapsed_us, rows, ok }` list) plus the
browser → `scry web` → queryd relay hop.

**Consequence: the result cache no longer caches the `EndOfStream` frame.** A
cached blob is `SchemaMsg | BatchMsg…` and the server synthesizes a fresh
`QueryStats | EndOfStream` after replaying it, so `Entry` carries a `rows`
beside its `bytes`. That also fixes a pre-existing wart where `rows_total`
stayed 0 on a hit and `scan_complete` under-reported rows on every one.

**Where the phases come from.** `run_query` records nine of them in a
`PhaseTimers`; `admission_wait` is passed *in*, because queueing behind the
connection semaphore happens before the per-query stopwatch starts and would
otherwise be invisible — it is the phase most likely to be the whole answer on
a loaded daemon. `postings_fetch_us`/`bloom_fetch_us` are obtained without
threading timers through four `register_*_table_from_candidates` functions: a
`fetch_nanos: AtomicU64` on each cache rides the `CacheStarts` delta that
already existed, timed around `get_or_try_init` so it reflects what the caller
waited for (own fill, joined single-flight, or permit wait) and recorded on the
error arm too, so a slow failing store does not read as fast.

**What it said on first measurement**, which is the point of building it: on a
cache miss `execute` was 96.6% of the query (205,724 of 213,027 µs) — the
DataFusion scan, not transfer and not planning. On a hit, `catalog` was 96%
(140 of 146 µs) — the catalog SELECT. Unattributed `other` was 0.26% and 24 µs
respectively, so the phases really do account for the time.

## D-067: gateway fleet status and exact forwarding-stage telemetry

**The problem.** D-041 deliberately acknowledges gateway inbounds after a
non-blocking offer into independent sink queues. Access logs therefore cannot
tell an operator whether a request decoded, whether every compatible sink
queued it, or whether a worker ultimately delivered it. D-057's Fleet registry
covered daemon roles but explicitly deferred the gateway.

**Decision.** A gateway with `--valkey-url` publishes the same canonical
`StatusSnapshot` heartbeat as other roles under `<namespace>/status/<uuid>`;
`--stats-listen` independently serves the shared local/fleet status page. The
gateway remains fully usable without Valkey. Generic status plumbing lives in
the leaf `scry-status` crate and `scry-server` re-exports it, avoiding a
DataFusion/query dependency in the gateway.

Gateway counters describe three separate stages and never collapse them:
protocol+transport inbound accepted/rejected work; per-sink bounded-queue
enqueued/full/closed disposition; and final worker delivery, failure, partial
failure, retry, or local-empty skip. An inbound success still has D-041's
ACK-on-offer meaning and does not imply downstream durability. OTLP/HTTP,
OTLP/gRPC, remote-write/HTTP, Pyroscope/HTTP, and native wire remain distinct.
OpenSearch bulk `errors:true` is a partial failure, not success. Counters use
fixed enum-indexed relaxed atomics; status serialization names them off the hot
path, avoiding per-record allocation and unbounded labels.

The SolidJS Fleet view renders a dedicated gateway card showing these stages
per protocol and configured sink. Status is process-lifetime and ephemeral: no
history, Prometheus exporter, or recursive self-ingestion is introduced.

Sealed by focused `scry-status`/gateway/frontend tests and the gateway leg in
`scripts/smoke-status.sh`. Full design contract: `docs/design/gateway-status.md`.

## D-068: The catalog reports a trend, not just a level

**Status:** accepted.

After D-066 cut a compaction partition from ~13 min to ~57 s on gothab, the
obvious follow-up question had no answer anywhere in the process: *is the
350,000-block backlog actually shrinking?* Compaction cadence says how often
merges fire, not whether they are outpacing ingest.

`QueryMetrics` reported `catalog_blocks` — a level with no slope. Getting a
trend meant reading it twice by hand, hours apart. `ServerMetrics` did not
report it at all, even though `scry ingest --mode full` is the instance holding
the catalog and running compaction. And retention reaps were recorded
**nowhere** (`record_compaction_pass` existed; there was no retention twin), so
half of block removal was invisible.

**Both halves are reported, because neither alone answers it.**

*The level and its slope.* `CatalogGauge` (`crates/server/src/catalog_gauge.rs`)
samples the catalog every 60 s, keeps a 60-entry ring (a one-hour window) and
reports the endpoint-to-endpoint rate alongside the window length. It measures
the shared catalog, so it already includes peers' work.

*The flows.* `created = uploads + compaction blocks_out`;
`reclaimed = compaction reaps + retention reaps`. **Compaction sits on both
sides** — a merge writes a block as well as consuming some. Treating it as pure
removal, the intuitive reading, would report the backlog draining faster than
it is; `blocks_in` deliberately never enters the sum, since those inputs are
counted when *reaped*, not when read. These are per-instance and will not
reconcile exactly with the slope on a multi-instance deployment. That gap is
information, not an inconsistency.

**Three design points that are forced by the measurement, not stylistic:**

1. **The sampler never touches the shared catalog mutex.** It opens its own
   read-only connection (`Catalog::open_read_only`, the flags `save_snapshot`
   already uses to `VACUUM INTO` a live catalog). A full aggregate over a large
   `blocks` table is slow enough that running it under the mutex ingest writes
   and queries contend for would stall real work for the least urgent reader in
   the process. This also fixes a **pre-existing** problem: `query_data()` ran
   `block_count()` + `live_row_count()` + `lineage_row_count()` on *every*
   status heartbeat — three full scans every 2 s, on the query path's own lock.
   The status path is now a struct read.
2. **A slope it cannot justify is absent, not zero.** Under two samples, or a
   window under 120 s, `blocks_per_hour` is `null`. Zero means "measured, and
   steady". An operator staring at a backlog needs those distinguished: "not
   moving" and "not measured" call for opposite reactions.
3. **Every reading carries its own age**, computed at snapshot time on the
   sampling instance's clock (a viewer subtracting its own `Date.now()` would
   be comparing two machines' clocks). Without it the count is unfalsifiable —
   a freshly booted daemon samples before the first block lands, and a real
   catalog reads as empty for a full minute. This was found by running it, not
   by reasoning about it.

`Catalog::live_block_stats` replaces the two separate scans with one
`GROUP BY level`, which also yields the per-level histogram — the diagnostic a
single total hides, since L0 climbing while upper levels drain is exactly the
state where ingest is outrunning merging, and the total can sit still through
all of it. Its predicate is `deleted_at IS NULL AND superseded = 0`, character
for character what `list_blocks` uses, so status cannot count a different set
than queries read; a test pins that.

Interval is a constant, not a flag: nothing downstream reacts faster than a
human refreshing a status page. ingestd samples only with an online catalog and
`--stats-listen` (the existing opt-in rule); queryd always, where 60 s replaces
the old 2 s cadence.

The Fleet card shows both groups on the ingest and query roles, with the trend
signed explicitly (`−441/h` / `+1.2k/h` / `steady` / `—`) since the sign is the
entire question. Counts fall back to the flat `catalog_*` keys a pre-gauge
instance publishes — not for API compatibility but for rolling deploys, when
old and new instances share the fleet and this page is what you are watching
the rollout with.

Sealed by unit tests (slope arithmetic, ring bounds, reading age, the
both-sides block balance, predicate equivalence), `fleetFields` render tests,
and new assertions in `scripts/smoke-status.sh` covering a sampled queryd
gauge, a storage-less ingester reporting no gauge at all, and a single reading
yielding no trend.

## D-069: Queryd owns a bounded, proactively warmed autocomplete view

**Status:** accepted.

The D-050 label cache removed data scans from metadata discovery, but it left
latency on the first client: a cold queryd fetched every candidate block's
postings sidecar serially before it could answer autocomplete. Exact
range-scoped metadata also discarded useful knowledge. A label learned from a
previous range is still a valid suggestion even when it ultimately matches no
rows in the current range.

Each queryd therefore owns one process-wide suggestion view for metrics and
logs. Before opening its query listener it makes a bounded attempt to warm the
latest hour, then refreshes every 30 seconds. A request extending outside that
window warms its cold candidate blocks and merges what it learns into the same
view, so later clients benefit. Suggestions are deliberately inexact and may
include names or values learned from another range; query execution remains the
source of truth.

Warming projects only `label_name` and `label_value` from immutable postings
sidecars. Reads run with bounded parallelism and per-block single-flight, so
latency is no longer `blocks × object-store RTT` and concurrent clients do not
fetch the same block twice. The SQLite `block_labels` materialization remains
the persistent rebuildable cache; the in-memory view is an accelerator shared
by connections, not a new authority.

Names are retained globally. Values are bounded to 1,000 per ordinary label and
10,000 for metrics' `__name__`, preventing identifiers and instance-like labels
from turning autocomplete into an unbounded heap. Queryd status reports retained
name/value counts, saturation, warm progress, and an explicitly estimated
resident-byte figure. It remains distinct from process RSS, DataFusion reserved
memory, and SQLite disk size. Full design contract:
`docs/design/query-label-suggestions.md`.

## D-070: Compaction is bounded, staged, and admission-controlled

**Date:** 2026-09-02
**Status:** accepted.

Compaction must not turn the number or size of partitions into an implicit
memory limit. A large merge can otherwise compete with queries, several
partitions can multiply their DataFusion allocations, and collecting the
merged output before writing makes the peak depend on the entire partition.
The compaction contract is therefore a resource policy, not just a merge
algorithm.

All compaction work uses one process-wide, bounded DataFusion memory pool and
one configured spill area. The pool is shared by concurrently eligible
partitions (and its accounting is the authority for admission); a partition
may not create a private, unbounded DataFusion budget. Spill is part of that
same envelope: its byte capacity, filesystem, and cleanup policy are explicit,
and a full or unavailable spill area is a resource failure rather than a
reason to exceed the memory cap. Query and ingest budgets remain separately
visible and protected; compaction cannot consume their reserved headroom.

A merge is staged and streamed. It reads bounded RecordBatches, writes the
sorted result to a temporary/staged object or file as batches arrive, and
builds sidecars incrementally. It never materializes a whole partition or
whole output in memory. The output is published only after the main parquet
and sidecars are complete, with the commit metadata written last; failed or
cancelled stages are cleaned up and input blocks remain live. Supersede and
reap happen only after that commit point (and the configured grace/fence), so
an output resource failure cannot lose accepted data.

Admission is weighted, not a count of partitions. Before a merge starts it
estimates a weight from the input/partition shape and reserves that weight
from the shared pool. Work waits, or is rejected according to the configured
queue policy, when the reservation cannot be made; bounded concurrency is a
secondary guard, not a substitute for bytes. Reservations are released on
all success, cancellation, and failure paths, and pressure backs off
scheduling rather than allowing an unbounded queue.

The default pool is derived conservatively from the process cgroup limit
(`memory.max` on cgroup v2, with the v1 limit as a fallback), subtracting
explicit query/ingest reservations and safety headroom. An unavailable,
unlimited, or nonsensical cgroup value selects a conservative fixed default
rather than treating host RAM as available compaction memory. Operators may
set the pool, spill, reserve, and admission values explicitly; startup logs
must show both the source and the resolved envelope.

Telemetry is part of the contract: expose the pool limit, reserved and in-use
bytes, weighted queued/running work, wait time, spill bytes/capacity and
cleanup failures, plus per-partition duration, rows/bytes, and outcome.
Resource exhaustion for one partition is an ordinary per-partition resource
failure: record it, release its reservation, clean the stage, leave inputs
untouched, and retry with bounded backoff or defer it. It must not crash the
maintenance loop, mark the partition successful, or be reported as data or
protocol corruption. See `docs/design/capacity-presets.md` for profile
qualification and operator-facing controls.

## D-071: The gateway terminates practical Grafana-stack push protocols into existing typed batches

**Context.** The fan-out gateway carried every native scry signal, but its foreign
receivers covered only OTLP traces, Prometheus remote-write, and legacy
Pyroscope `/ingest`. Loki clients, OTLP log/metric exporters, and modern
Pyroscope/Alloy writers still needed another collector in front of scry.

**Decision.** Add Loki JSON + raw-Snappy protobuf push, stable OTLP logs and
metrics over HTTP and gRPC, JSON/gzip parity for OTLP traces, and the unary
Pyroscope Push v1 endpoint. These are edge adapters only: each request becomes
an existing `LogsBatch`, `MetricsBatch`, `TracesBatch`, or `ProfilesBatch` and
then follows D-041's compatible-sink fan-out unchanged.

OTLP/HTTP accepts protobuf and JSON with bounded optional gzip decompression.
OTLP logs preserve resource/scope identity and carry correlation fields as
entry metadata. OTLP Gauge and cumulative Sum points map to native scalar
series; aggregate metric types and delta sums are counted in an OTLP
partial-success response rather than silently discarded or given invented
semantics. Modern Pyroscope pushes are validated as pprof, indexed from the
profile's own timestamp/duration, and normalized to gzipped pprof storage.

**Consequence.** `scry gateway` is a direct receiver for the established Loki,
Tempo/OTLP, Prometheus, and Pyroscope push paths. Alpha `v1development` OTLP
Profiles and native aggregate OTLP metric representation remain explicit
follow-ups. See `docs/design/gateway-ingestion-protocols.md` for the route,
encoding, mapping, and verification contract.

## D-072: Conditional S3 writes are an explicit control-plane capability; SeaweedFS replaces Garage for local testing

**Date:** 2026-09-07
**Status:** accepted

Scry's existing block data plane uses UUID-addressed immutable paths and does not
need conditional writes. Error monitoring and future control-plane records do:
immutable logical IDs require create-if-absent and mutable revision heads require
ETag compare-and-swap. Depending on a Valkey lease plus an unconditional object PUT
leaves a check-to-write race, while pretending an S3-compatible endpoint implements
preconditions can silently overwrite state.

The object-store layer therefore exposes `PutMode::Create` and
`PutMode::Update(UpdateVersion)` helpers and a semantic capability probe. The probe
requires a rejected duplicate create to preserve the first bytes, a stale ETag
update to preserve current bytes, a current update to succeed, and concurrent
create and ETag-CAS races to each have exactly one winner. Roles that need
control-plane correctness must run this probe and fail closed; ordinary block roles
remain usable without it.

The canonical local backend changes from Garage 1.0.x to pinned SeaweedFS 4.45.
SeaweedFS routes `If-None-Match: *` and strong ETag `If-Match` to atomic filer write
conditions, so local and CI tests exercise the same conditional semantics required
from AWS S3-class production storage. Historical Garage decisions and measurements
remain true for the versions used at the time. Transitional `dev-garage-*` commands
forward to the SeaweedFS harness for one release, but no Garage environment alias is
created.

The consequence is a narrower contract for future control-plane roles than for the
existing data plane: "S3-compatible" alone is insufficient; the semantic probe is
the authority. See `docs/design/conditional-object-storage.md`.

**Follow-up (2026-09-25):** ETag compare-and-swap writes send the ETag without its
surrounding double quotes. Hetzner Object Storage (Ceph RGW) compares a PutObject
`If-Match` against the bare ETag literally, so the quoted form S3 returns, and
`object_store` forwarded verbatim, was rejected with 412 even when current. That
failed alertd's startup probe in production. Tested against Hetzner: an unquoted
current ETag is accepted, an unquoted wrong ETag is still rejected, and
conditional GETs accept either form. AWS S3 documents the unquoted form and the
SeaweedFS compatibility test passes with it, so `update_options` normalizes for
every backend rather than behind a per-provider switch.

**Follow-up (2026-09-26):** the probe now checks every way callers obtain and use
a version, not only the one returned by the write. CAS must reject a stale and
accept a current version taken from a PUT response, a HEAD, and a GET; a
conditional GET must serve the current ETag and answer a stale one with
`Precondition`; and a 16-round update race re-reads the version with HEAD each
round. Race rounds write round-unique bodies: an S3 ETag is the content MD5, so a
winner rewriting identical bytes leaves the ETag unchanged and a genuinely stale
precondition would still match. The probe also requires a never-written key to
read back `NotFound` on HEAD and GET. A 403 there means the credentials lack
`s3:ListBucket`; with it, "absent" and "forbidden" are indistinguishable. The
probe fails closed and names the missing grant, because every control-plane
create-or-read decision depends on that distinction.

## D-073: Error occurrences extend logs v2; control products use `_scry/`

**Date:** 2026-09-07
**Status:** accepted

Error monitoring needs lossless typed OpenTelemetry values, distinct event and
observed timestamps, canonical top-level correlation, and immutable raw input for
reprocessing. The current logs v1 path stringifies values and drops required fields,
but the WAL, immutable block model, schema-versioned compaction, and query adapters
can carry a lossless logs v2 representation. A fifth physical signal would duplicate
all signal machinery and create ambiguous dual-write/ACK/dedup semantics for events
that remain OpenTelemetry logs.

Raw error occurrences therefore remain in the logs signal. Logs v2 stores a bounded,
versioned canonical typed raw record alongside stable flat query columns. The
reader-first wire contract reserves capability bit `0x0000_0008`, payload magic
`0x534c3200` (`SL2\0`), and canonical raw-record version 1. Old logs v1 blocks
remain readable with their missing fidelity represented honestly, and different
block schema versions do not co-compact. Error-specific projection and admission sit
above the shared raw logs path rather than redefining the source signal.

Durable artifacts, issue projections/workflow, alert rules/state, and notification
records live below `_scry/<subsystem>/`. `_catalog/` remains a permanent legacy
sibling. Every telemetry reader must classify `_scry/` as control space before
suffix matching or object GETs. That reader support ships fleet-wide in release N,
with no `_scry/` writers enabled; writers may ship only in N+1 so rolling deployment
and rollback cannot expose new control objects to an old block reconciler.

Object storage remains authoritative for immutable control records. Local SQLite
state is a rebuildable projection, Valkey coordinates single-winner mutable work,
and D-072 conditional create/ETag-CAS semantics guard correctness-bearing commits.
Subsystem-specific retention and access policies must target paths below `_scry/`;
no bucket-wide lifecycle rule may treat the umbrella as one retention class.

## D-074: Error occurrences are producer-identified exception logs with a coordinated foundation slice

**Date:** 2026-09-10
**Status:** accepted

D-073 established lossless logs v2 but left several occurrence-foundation choices
open. Earlier error-design text allowed deprecated exception span events as
occurrence inputs, gateway or synthetic IDs, heuristic cross-signal deduplication,
route-specific scrubbing, and independently rolling producer/extractor versions.
This decision supersedes those parts of the proposal while preserving span events
as ordinary trace telemetry and preserving D-073's logs representation.

Only an eligible exception LogRecord Event with a syntactically valid canonical
`scry.event.id` is an authoritative occurrence. The ID is generated before producer
buffering and preserved end to end. A gateway, extractor, content hash, or physical
locator never supplies a missing ID. Records with absent, malformed, or
non-canonical IDs remain ordinary queryable logs but do not enter the occurrence
projection. Deprecated exception span events never create occurrences, and Scry
performs no heuristic or exact cross-signal occurrence deduplication. Binary
trace/span IDs on the exception log provide best-effort linkage to an ordinary
retained trace when available.

Every logs and traces intake path, including ordinary non-error telemetry, applies
one minimal versioned sensitive-key scrubber before WAL or any other durable write.
Metrics and profiles are excluded. A fixed case-insensitive key set is matched at
supported nested levels and matching values are replaced by the fixed string
`[REDACTED]`. This is bounded key-based damage reduction, not content inspection:
Scry makes no claim that it removes secrets from free-text bodies, messages, stack
traces, URLs, or values under unknown keys. Stronger route/product privacy policy
may be layered on top but cannot bypass the baseline.

A deployment ID lives in a bucket manifest created only when this product slice
needs it. Creation uses conditional create; racing participants read and validate
the winner, and the stable identity is neither inferred nor overwritten.
Application ID is derived deterministically, under a versioned normalization and
encoding contract, from `service.namespace` and required `service.name`; it is not
a separately trusted producer or gateway assignment.

The next complete implementation slice includes these identities and scrubbing,
a dedicated immutable metadata-last occurrence projection, its rebuildable
`errors.sqlite` index, and the thin `scry errors` role. This slice lands before
artifact processing, grouping, issue membership, workflow, or UI. Gateway/native
producers, ingest, manifest consumers, and the occurrence role are deployed as one
coordinated version; stale producers feeding the new occurrence system are not a
supported topology. The earlier D-073 reader-first gate remains historical and
continues to describe rollout of the already-established logs-v2 and `_scry/`
reader contracts, not mixed-version operation of this new slice.

**Implementation note (2026-09-10):** the D-074 foundation is implemented but not
deployed. Producers emit canonical raw-record v1. Ingest validates and uniformly
redacts logs/traces, stamps one trusted `received_time_unix_nano` before WAL, and
writes canonical raw-record v2 in logs Parquet/query schema v3, whose appended
`received_ts_unix_nano` column preserves older column positions. `scry errors`
extracts only logs schema 3 rows carrying raw-record v2. It conditionally creates
or validates the deployment manifest, derives versioned application identity,
publishes deterministic occurrence Parquet and metadata-last commits with
conditional create, folds a deployment-bound rebuildable `errors.sqlite`, and can
run bounded periodic reconciliation under an exclusive local single-writer lock.
At that date clustered Valkey orchestration, browser intake, grouping/issues/UI,
accepted-record low-latency hints, and error projection snapshots/GC remained
unimplemented.

**Implementation note (2026-09-26):** grouping, issues, the basic issue UI,
clustered processing, and snapshots have since landed; this decision's contracts
are unchanged. Occurrences are grouped by fingerprint `fp-v2` through a durable
per-generation `fold_seq` cursor in `errors.sqlite` schema v5, which regroups
previously stored occurrences. `scry ingest --mode full --errors-db` processes
errors only while holding the Valkey lease `lease/errors/project` (or the local
lease under `--allow-unfenced-maintenance`), fences every publication and SQLite
commit, uploads the `errors.sqlite` snapshot only as the holder and only after a
state change, and adopts a more complete bucket snapshot on takeover; queryd
refreshes and hot-swaps its read-only copy. The standalone `scry errors` role keeps
the local single-writer lock. Browser intake, accepted-record hints, issue
workflow, incremental snapshots, and projection GC remain unimplemented. Details
live in [error-issues.md](design/error-issues.md#multi-instance-and-no-valkey-behavior)
and [error-grouping.md](design/error-grouping.md).

## D-075: Query process pressure uses committed cgroup memory and reclaim/reprobe

**Date:** 2026-09-20
**Status:** accepted; implementation in progress

Queryd's original process guard compared raw cgroup `memory.current` with
`memory.max - reserve`. A production exact trace-id lookup was therefore refused
before planning while most of the cgroup charge was clean filesystem cache. The
request was reported as “too large” even though its selectivity had never been
considered.

Query process safety now distinguishes raw charge from committed pressure. Scry
retains its mount-aware cgroup-v1/v2 discovery, namespace-root mapping, ancestor
limits, and `memory.high`; reads a coherent current/stat snapshot from the
effective limiting hierarchy; and discounts only clean ordinary filesystem
cache. Anonymous memory, tmpfs/shmem, dirty/writeback pages, and kernel memory
remain committed. Missing statistics remove the discount, while unavailable
required probes fail closed.

A new data query that would otherwise be refused gets one serialized,
rate-limited reclamation attempt: evict recomputable result and loaded sidecar
caches, clear derived label suggestions, drop idle object buffers, ask jemalloc
to purge unused pages, then trust a fresh cgroup snapshot. Active readers,
loading single-flight slots, checked-out buffers, and DataFusion execution state
remain valid; running work is released only through cancellation/drop. Runtime
planning and streaming checks remain a backstop but do not repeatedly destroy
global caches.

The multicall production binary aligns with Gothab on jemalloc through the
shared `scry-alloc` crate. Queue saturation, shared DataFusion exhaustion,
process pressure, and probe failure remain distinct operator causes under the
existing resource error code. This decision does not invent a fixed per-query
reservation: calibrated weighted admission and query spill remain separate
measured work. The complete contract and qualification matrix live in
`docs/design/query-memory-pressure.md`.

## D-076: First alerting slice is separate, clustered scalar evaluation with browser CRUD and no delivery

**Date:** 2026-09-22
**Status:** accepted; first scalar evaluation/CRUD slice implemented, delivery deferred

The first operator-selected alerting vertical slice runs as the separate thin
`scry alert`/alertd role over the reusable alert engine. It is clustered from its
first implementation, using per-rule Valkey leases and fenced durable commits, and
also supports an explicit local single-writer mode with local process exclusion.
Local mode is never inferred merely because Valkey is unavailable. This preserves
independent alert resource budgets and avoids making errorsd, queryd, or webui the
owner of alert state.

The initial rule language is ungrouped restricted SQL producing exactly one bounded
numeric or boolean scalar. Grouped alert instances and issue-transition monitors
come later. Each rule persists an explicit no-data policy and a separate explicit
execution-error policy. `Recovering` is durable state whose timing survives restart
or takeover. A logical slot is evaluated once after its allowed lateness delay; late
data never revises an already evaluated past slot and can affect only later windows.

The browser v1 surface is revision-safe rule CRUD under the existing all-or-nothing
`shared-admin` session. It reuses the same opaque target IDs as query selection:
webui resolves a target directly to alertd, while alertd resolves that target and
connects directly to queryd. Neither hop hairpins through the other service. Private
service hops use scoped high-entropy bearer credentials supplied through environment
variables. Token files and live token reload are excluded; rotation changes the
environment and restarts affected services. Browser session cookies are Secure by
default, with an explicit insecure-cookie opt-out for plain-HTTP development.

Notification targets, intents, outbox processing, delivery workers, test sends,
and external delivery are not part of this first slice. The scalar evaluation and
browser CRUD scope selected here is implemented; later D-077 and D-078 select the
partially implemented notification-target and delivery contracts. The mechanical
contracts and outstanding work remain in
`docs/design/alert-evaluation.md`, `docs/design/notification-delivery.md`, and
`docs/design/error-monitoring-ui.md`.

**Follow-up (2026-09-26): evaluator and control-plane hardening.** A review of the
first slice found state-machine, scheduling, durability and API defects. The
changes below alter durable formats and semantics.

- **State schema v2: the head carries the state, and transitions record changes
  only.**
  - Before, every evaluated slot wrote a transition object and a head pointing at
    it. That grew the transition namespace by one object per monitor per interval,
    and a "transition" did not mean a status change.
  - The v2 head (`_scry/alerts/v1/state/v2/<id>/head.json`) embeds the complete
    `AlertState` and a `TransitionRef` (sequence, revision, slot, status, SHA-256)
    to the latest transition. Every slot still CASes the head.
  - A transition (`_scry/alerts/v1/transitions/v2/<id>/<seq>-<rev>-<slot>-<status>.json`)
    is created only when the status changes. It records `previous_status` and
    chains to its predecessor. `transition_sequence` now counts status changes.
  - The head remains the visibility authority. Readers verify the referenced
    transition's identity and digest.
  - v1 state objects are not read. Upgrading restarts each monitor's state and
    sequence. No v1 → v2 migration is provided: no transitions have been delivered
    anywhere yet.
- **Staleness is ordered by `(monitor_revision, slot_id)`.** Slot IDs are
  `floor(t/every)`, so they are comparable only within one revision. Comparing slot
  IDs alone let an interval edit strand a monitor, and let an older revision
  overwrite a newer one.
  - The status carries across revisions.
  - Pending and Recovering hold time resets on every revision change. The design's
    narrower rule, resetting only on semantic edits, is still outstanding.
- **Hold semantics.** Recovering plus a breaching value returns to Firing directly.
  A `KeepLast` execution error keeps the prior status as stale and never restarts a
  `for` hold.
- **Lateness allowance.** `scry alert --evaluation-delay` defaults to 90 s. That
  exceeds ingest's 60 s `block_max_age_secs`, so a slot's single evaluation does not
  run before its data can be flushed.
- **Durable re-read before querying.** Under the lease, the evaluator re-reads the
  rule head and state head before it queries:
  - a deleted rule is tombstoned locally;
  - a newer revision is folded, and the stale evaluation is abandoned;
  - an already-covered slot is folded without being queried again.
  The rule head and fence are checked again before the commit.
- **Per-command revision keys.**
  - Rule and target revisions are written to
    `…/revisions/<revision:020>-<sha256(command-id)>.json` rather than
    `…/<revision>.json`. The head's exact key is the only authority.
  - Before, a command that wrote revision `n` and then crashed or lost the head CAS
    left an object that made every later save of revision `n` fail as a collision.
  - Heads written before this change still name their old keys and remain readable.
- **Scheduler.**
  - Evaluations run as spawned tasks under a global limit, behind an in-flight set,
    with round-robin resume.
  - Reconciliation runs in its own 30 s task.
  - SIGINT/SIGTERM drains within a bounded grace and then aborts.
- **Projection (`alerts.sqlite` schema v3).**
  - The v2 → v3 migration drops and rebuilds the projection, keeping only the
    deployment binding. The bucket is authoritative.
  - The transitions table is removed; `current_state` holds the embedded state.
  - Deleted rules and targets stay as tombstone rows until pruned, so neither a
    reconcile racing a delete nor a late evaluation can resurrect them.
  - A reconcile prunes only rows missing from its listing that were folded before
    the pass began.
  - A single unreadable or invalid record is quarantined, and the rest of the load
    continues.
- **Clustered startup does not require Valkey.** The API and projection start
  immediately and Valkey connects in the background. Lease-requiring work
  (evaluation, test-send) fails closed until it connects, and local mode is still
  never inferred. The Valkey `SET NX PX` acquire is bounded by `min(ttl/3, 5 s)`.
- **Secret rotation touches referenced secrets only.** Orphaned secret heads are
  counted, not rotated. An undecryptable referenced secret is reported and makes the
  command fail, and does not abort the pass. Secret GC is outstanding
  (`docs/design/notification-delivery.md`).

## D-077: Notification targets own formatting, encrypted secrets, and firing/resolved delivery

**Date:** 2026-09-22
**Status:** accepted; implemented

The next alerting slice adds **notification targets** as a separate section of the
Alerts UI. “Notification target” is the product/API term; targets are not split into
independently managed notifier, destination, and message-format resources. Each
immutable target revision selects a built-in format or stores one complete bounded
custom placeholder template. This deliberately avoids Grafana-style reusable contact
point/template composition.

Every selected target receives both Firing and Resolved intents. Evaluation commits
one durable intent per target before external I/O; delivery remains bounded,
observable, at-least-once, and independent across targets. Test-send is part of the
initial target API and UI and runs through the real template, secret, TLS, admission,
and response-classification path without creating an alert transition.

Target secrets are encrypted before storage in the deployment's S3-compatible object
store. Every alertd instance receives the shared operator-supplied encryption key;
APIs expose neither plaintext nor ciphertext. The implementation must define a
versioned authenticated-encryption envelope and current/previous-key rotation process
before landing, so key replacement cannot strand existing target revisions.

A dedicated dead-letter management and manual-retry interface is deferred. Delivery
still requires finite attempt/age bounds and a visible terminal failure outcome;
“deferred dead-letter UI” does not permit infinite retries or silent loss. D-078
selects the exact template, key-rotation, retry, terminal-state, HMAC, and endpoint
network-policy contracts.

## D-078: Notification delivery uses JSON templates, explicit key rotation, fixed retries and HMAC, and public-only HTTPS

**Date:** 2026-09-22
**Status:** accepted; implemented

D-077 remains the notification-target ownership decision. This follow-up resolves
its implementation-blocking delivery choices.

Custom templates produce JSON only. A template is a bounded JSON value whose string
leaves may contain bounded placeholders; placeholder substitution is JSON-aware and
cannot inject raw JSON syntax. Validation rejects malformed JSON, unsupported
placeholders, excessive nesting/output, and any non-JSON custom body. Built-in formats
remain target-owned and may implement protocol-specific JSON shapes.

Target secrets use a versioned XChaCha20-Poly1305 envelope. Every alertd process is
configured through environment variables with a required current key and, during
rotation, one optional previous key. Operators first deploy current-plus-previous,
then run an explicit idempotent CLI re-encryption command over every referenced target
secret, verify no envelope still needs the previous key, and only then remove it.
Intents pin non-secret target revisions but refer to a stable logical `latest` secret;
re-encryption replaces that logical secret's ciphertext without changing its identity
or rewriting queued intents.

Retries have an absolute six-hour horizon measured from intent creation. The eight
nominal attempt offsets are 0, 1, 5, 15, 30, 60, 120, and 240 minutes. Jitter and a
bounded `Retry-After` may move an attempt within the horizon but never create a ninth
attempt or extend eligibility beyond six hours. A permanent response, eight exhausted
attempts, or the horizon expiring produces the user-facing terminal state
**Delivery failed**. This is retained delivery history, not a separate dead-letter
queue; dedicated failed-delivery management and manual retry remain deferred.

Every generic webhook signs the exact transmitted body with HMAC-SHA256 using the
target secret and one fixed, versioned signature-header contract. Signing is mandatory,
not a per-target option, and no algorithm negotiation is exposed.

Generic webhooks accept only public WebPKI-valid HTTPS endpoints. They do not support
custom CAs, disabled certificate or hostname verification, redirects, proxy use, or
private, loopback, link-local, multicast, metadata, or otherwise non-public resolved
addresses. Operators cannot add hostname or CIDR exceptions. DNS is resolved and every
A/AAAA result validated before a validated public address is pinned for the connection.

## D-079: An unfittable merge is refused whole, and the refusal is remembered

**Date:** 2026-12-21
**Status:** accepted; implemented in `scry-compact`
(`CompactResources::record_refused_plan`, `skip_recently_refused`).

D-070 makes a merge that cannot be admitted an ordinary deferred resource failure.
The planner proposes the same `fanout` smallest blocks every pass, so a refused
plan is refused again every pass while ingest keeps adding blocks. On gothab
this refused ~99% of metrics merges for over a week. The cause was an estimate
12–62× above the real peak, now fixed (see below), not merges that need much
memory.

A merge stays all-or-nothing over its planned inputs. Shrinking an unfittable
plan to the smallest inputs that fit was implemented and rejected: the output
still lands at `input_level + 1`, so routine partial merges would leave levels
holding blocks merged from as few as two inputs. A partition would reach the
top level as many small blocks, and its block count would barely fall. Merge
memory does not grow with level anyway: the merge streams every input a row
group and page at a time, writes the output a row group at a time, and writes
the footer last. Measured peaks for 8-way metrics merges were 72–83, 85–98 and
128 MiB at L0→L1, L1→L2 and L2→L3 while the output grew from 3 to 215 MiB. A
merge that does not fit therefore means the envelope is undersized for the data
shape, which is an operator decision, not something compaction should quietly
work around.

A plan refused with the permanent `RequestTooLarge` is remembered by its exact
input set for `REFUSED_PLAN_RETRY` (15 minutes, bounded in count). Passes skip
it before reading footers or, in the lease-guarded pass, acquiring the lease and
LISTing the partition, and still count it as a resource failure in the pass
report. The retry window lets an estimate that later shrinks (for example after
a full walk backfills `meta.json` sizes) be costed again without a restart.

The estimate a merge reserves models what the streaming reader holds: each input's
fetched compressed column chunks plus one decoded page per column (block writers
pin the page and mini-batch limits this relies on), not the whole uncompressed row
group. The ignored `crates/compact/tests/merge_memory.rs` harness measures the
estimate against jemalloc's allocation peak.

## D-080: Silences hold notifications at delivery and share one object

**Date:** 2026-12-22
**Status:** accepted; implemented in `scry-alert` (`silence.rs`) and `scry-alertd`
(`silences.rs`, `delivery.rs`). Refines D-077 and D-078.

A silence holds the notifications of all or named monitors for a bounded time. It is
applied when a notification is about to be sent, not when an alert is evaluated.
Suppressing the intent instead would lose the notification of an alert that starts
during a silence and is still firing after it, which is the one an operator most needs.

A held Firing is therefore sent when the silence ends if its alert is still firing, and
otherwise ends as `silenced`. Its six-hour horizon from D-078 starts at the release: a
horizon that ran during the silence would expire most held notifications unsent. The
limit of eight attempts does not restart.

A Resolved is dropped only when its Firing was never attempted. After any attempt, even
a failed one, the receiver may have an open alarm, and D-077 forbids leaving it open.

All open silences live in one CAS-advanced object rather than one object each. Delivery
then needs a single read that is current on every instance, instead of a listing or a
projection that may lag behind an operator's change. The cost is that concurrent edits
of different silences retry against each other, and that the number of silences is
bounded (100 open), which suits something people create by hand.

An unreadable object silences nothing: an unwanted notification is better than a missing
one. Silences have no actor and no label matching, because neither browser identities
nor browser-editable labels exist yet.

## D-081: Queryd caches footers and fetches a row group in one round of requests

**Date:** 2026-12-24
**Status:** accepted; implemented in `scry-query` (`footer_cache.rs`, `scan.rs`).
Implements layers 2 and 3 of D-011.

An object-store request takes 100–180 ms in production, whatever its size, so a scan
takes as long as the number of requests it makes one after another. DataFusion's
Parquet reader made three per block for its footer and page index, on every query,
and then up to four per row group: it reads the columns of each filter before it knows
which other columns to read. It also prunes by at most 20 listed values, and a metric
often has more series than that.

Queries now choose row groups and pages while planning, with cached footers and the
exact set of wanted fingerprints. The scan is told what to read, and reads the columns
of a row group, and of small row groups after it, together. Filters still run in the
reader, so this trades some bytes that a filter would have saved for round trips. The
trade is limited to 4 MiB: of a larger row group, the columns that filters use are
read first, and the others once it is known which of their pages are needed.

The footer cache has a budget of its own (`--footer-cache-bytes`, 64 MiB) and is given
up under memory pressure like the other caches. Read-ahead is reserved from the
query's memory pool, and a scan has at most 16 blocks open at a time.

A block that compaction has removed is now usually noticed while planning, where the
query is planned again unseen. After that a client still gets `ResponseSuperseded`.

## D-082: Object store reads that stall are sent again

**Date:** 2026-12-24
**Status:** accepted; implemented in `scry-objstore` (`hedge.rs`, `store.rs`).

Production's object store sometimes leaves a request without any response for 13 to 30
seconds, while others for the same object take 0.1 to 0.4 s. A query makes hundreds of
reads and waits for all of them, so it often meets one. A shorter request timeout would
also cut off large reads that are merely slow.

A read without an answer after a second, plus half a second per MiB, is sent again, at
most twice, and the first answer wins. "Not found" is an answer too; a failed attempt
waits for the others. Of reads that stream their response only the wait for its start is
covered, which is where production's requests stall.

Repeats must not make an overloaded store worse or cost much memory. They are limited to
a fifth of all reads, with 50 saved up for bursts, and to 16 MiB under way per process.
Larger reads are never repeated. Writes are not repeated either: conditional ones would
race against themselves.

Each repeated read is logged with which attempt answered and how long it took.

## D-083: A scan stops guessing which columns it needs when it guesses wrong

**Date:** 2026-12-24
**Status:** accepted; implemented in `scry-query` (`scan.rs`). Refines D-081.

D-081 reads the columns that filters use together with the others, before knowing
whether any row passes the filters. That is a waste where few row groups have a wanted
row. Statistics cannot tell for a lookup by trace id, as every block covers nearly the
whole range of ids: over seven days it read twice as much as before and took 5 s
instead of 1.5.

A scan now counts how many of the bytes that it guessed were used. Once it is done with
1 MiB of guesses and less than half was, it reads only the columns of the filters first,
also of row groups ahead, and the others when they turn out to be needed. That works for
any filter without having to predict its selectivity. Scans of a few blocks are all under
way before there is anything to learn from, and keep their single round of requests.

## D-084: Threads share one memory arena per usable CPU

**Date:** 2026-12-25
**Status:** accepted; implemented in `scry-alloc` (`share_arenas`) and the `scry` binary.

jemalloc gives each new thread an arena of its own, up to four per CPU of the machine,
whatever the container's CPU limit. An arena returns freed pages only while something
uses it. tokio's blocking pool hands jobs to its idle threads in turn, and a few small
jobs a second keep them all alive. After a burst had grown the pool, each block was thus
encoded on another thread, and left its peak behind in another arena. scry-server went
from 1.1 GiB to its 2 GiB limit within minutes of a traces merge and was killed.

Every runtime thread now picks one of as many arenas as the process has CPUs to use, in
turn. `crates/alloc/examples/thread_growth.rs` reproduces the growth with real blocks:
on 2 CPUs, with 65 threads and under 50 MiB in use, the process held 4.8 GiB and rising
before, and a steady 0.33 GiB after, at the same speed. Encoding 12 blocks at once on 24
CPUs was not measurably slower either.

Considered instead: jemalloc's background threads, which kept three times as much and
do not exist in the static musl builds; a shorter decay time, which changes nothing for
an arena nobody uses; and fewer blocking threads, which would make unrelated file and
database work wait for each other.
