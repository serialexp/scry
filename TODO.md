
## Notification delivery follow-ups

- Make the 10,000 notification-target quota a durable cluster-wide reservation rather
  than a projection-local soft limit; clustered mutation serialization alone cannot
  make a stale local count authoritative.
- Define retained-secret garbage collection from revision/intent dependencies so old
  replacements and deleted targets cannot eventually make key rotation exceed its
  bounded secret-head scan.
- Test that an ambient `HTTPS_PROXY` is ignored, and delivery takeover between two
  alertd processes on a real Valkey (`scripts/smoke-alerts.sh` runs one instance).
- [x] The web UI's top bar is wider than a phone screen, so Fleet, the connection picker
  and Log out are off screen.
- [x] The monitor editor allows intervals of 1-9 s, which the service rejects (minimum 10).

## Error monitoring follow-ups (found 2026-09-26)

- Errors snapshots are whole-file: at one million occurrences `errors.sqlite` is
  ~1.4 GiB, which the lease holder re-uploads (at most every
  `--catalog-snapshot-interval`, only after a change) and every queryd re-downloads.
  Needs a bounded/incremental or generation-aware snapshot design, plus the
  still-open raw-occurrence retention decision (error-issues.md) so the database
  stops growing without bound.
- Grouping at many distinct issues is write-bound on random leaf pages of
  `occurrence_issues_by_issue` (15k-30k rows/s at 10k uniformly hit issues vs
  95k-118k at 50-100, `crates/errors/tests/scale.rs`). Options for a schema v6:
  drop `deployment_id` from keys (one deployment per database), stop duplicating
  `fingerprint_version`/`fingerprint_digest` per membership row, or make
  `occurrence_issues` a rowid table so the issue-ordered index entry shrinks.
  Measure before choosing.
- A projection data object orphaned without its commit marker by an older
  encoder, whose bytes differ from the current encoding, is quarantined every
  cycle (the conditional create conflicts). Needs an explicit orphan-adoption or
  GC path.
- `fingerprint_from_decoded` still allocates the normalized message and the title
  per occurrence; grouping could compute the title only for a page's first
  occurrence of an issue. Measured at ~3% of grouping time, so low priority.

## Compaction memory follow-ups (found 2026-12-23)

- Large metrics merges are slow for their size: in the `merge_memory` harness an
  L1->L2 merge of 9.5 million rows takes about 35 s to write 25 MiB, with or
  without page reads. Profile it before changing anything.
- Decoded batches are now the largest item in a merge estimate: 64 MiB for eight
  inputs, from a flat 4 MiB cap per batch, when real batches are far smaller.
- scry-server is OOM-killed at its 2 GiB limit after it merges traces (found 2026-12-24:
  killed 12:18, 14:48 and 16:12 UTC, on 0.28.0). Each time it had merged 8 traces blocks from
  level 1 to 2 some 8-18 minutes earlier (12:00:12, 14:40:30, 16:00:53). The merge itself took
  seconds, but the working set then rose by some 60 MiB a minute, from ~1.1 GiB to the limit.
  After the one at 08:01, on 0.27.0, it rose to 1.7 GiB and stayed there. Merges by
  scry-compact do not do this to the server, and those of 23 December and 04:02 did little.
  Cause unknown: find out whether it is live memory or pages that jemalloc keeps. The
  server exports neither, so start with allocated/resident gauges, and a local run that
  merges traces while ingesting.
- scry-server still refuses the largest metrics merges on gothab with 0.27.0. The first
  one (L1->L2, 2026-12-24) needed 321 MiB of a 256 MiB budget: input metas 45.8,
  fingerprints 45.8, series types 22.9, runs 47.6, pages 61.8, batches 64.0, fixed
  32.0. Charging real batch sizes (above) may be enough for that one; bigger blocks
  need the series lists (114 MiB here) streamed instead of held for every input.
  The 2 GiB pod limit is deliberate, so do not raise it.

## Logs v2 follow-ups

- Add a typed trace-v2 representation for general observability fidelity. The
  current trace wire stringifies OTLP `AnyValue` attributes; traces remain
  correlation telemetry and are explicitly not an error-occurrence source.
- Teach the gateway's optional native `--listen-wire` receiver to negotiate,
  validate, and relay logs-v2 batches. Phase 0c covers foreign OTLP production;
  native-v1 and Loki-origin logs intentionally remain v1 today.
- Expose correlated native BatchAck acceptance/rejection to the gateway Scry sink.
  D-041 intentionally ACKs inbound requests on bounded enqueue, but current client
  delivery counters mean socket flush rather than downstream WAL acceptance.

## D-070 bounded memory follow-ups (review of ebffc11, blocking release)

### Compaction implementation

Implemented in the post-`ebffc11` hardening pass: main parquet is no longer
charged twice at admission; waiters are cancellation-safe; standalone passes
survive partition failures; the dedicated daemon resolves finite/nested cgroups
and `memory.high`; postings use a sorted k-way stream; sidecar growth is
permit-relative and fails controllably; pre-commit objects have cleanup guards;
DataFusion resource exhaustion is classified; live telemetry is sampled; and
DataFusion/weighted peaks are captured at allocation events. Remaining release
work is tracked below.

- [x] Finish admission policy: charge sidecars and fixed writer state rather
      than compressed main parquet already governed by DataFusion; distinguish
      permanent oversize from queue pressure and cover real default-envelope
      merges plus transient deferral/recovery.
- [x] Make standalone `scry compact --watch` absorb per-partition resource
      failures like the leased path. One rejected partition currently aborts the
      complete pass and exits the daemon instead of leaving inputs live and
      continuing.
- [x] Make weighted-admission waiter accounting cancellation-safe. `admit()`
      increments before awaiting and only decrements on normal completion, so a
      dropped future leaks a waiter and can eventually make every merge report
      `QueueFull`; use an RAII waiter guard and test cancellation.
- [x] Consolidate cgroup detection across compactd, embedded ingest compaction,
      query, and the legacy standalone compact entry point in `scry-resources`.
      Detection maps cgroup namespace mount roots, walks ancestors, handles v1/v2
      and `memory.high`, and supplies the query pressure guard's usage path.
- [x] Never resolve a finite cgroup to an envelope larger than its safe budget.
      Finite small limits and unsafe explicit overrides now fail rather than
      selecting the 512 MiB fallback; embedded maintenance uses the same policy.
- [x] Account sidecar/cardinality peaks within each acquired permit: cap input
      metadata before collection, preflight postings row groups and validate rows
      before cloning, bound bloom finalisation/serialization, and retain the
      existing incremental limits for fingerprints, postings, series types, and
      output metadata. Parquet 58 exposes row-group rather than exact repeated-row
      allocation bounds, so the preflight is deliberately conservative.
- [x] Finish streaming postings output. `encode_postings_to_writer` exists, but
      compaction still materializes the merged postings Arrow arrays and complete
      encoded sidecar in memory. Implement a sorted k-way/external merge with
      bounded batches and spill-backed or multipart output.
- [x] Cover staged cleanup with injected pre-commit upload failure, cancellation
      after completed objects, permit release/recovery, fence abort, and ambiguous
      `meta.json` failure. Bucket guidance requires aborting incomplete multipart
      uploads while avoiding lifecycle expiry of complete block objects.
- [x] Classify DataFusion pool exhaustion and spill-area exhaustion as
      `resource_failed`, not generic `partition_failed`.
- [x] Make resource telemetry live during active passes. It is currently copied
      only immediately before and after awaiting a pass, so reserved/running/spill
      gauges usually appear as zero. Use direct dependency-neutral atomics or a
      periodic sampler, and retain sampled peak counters.
- [x] Expose status/resource telemetry in standalone compact mode. Weighted and
      DataFusion peaks are event-driven; spill peak remains explicitly sampled
      because DataFusion's `DiskManager` has no public lifecycle observer.
- [x] Refuse tmpfs/ramfs spill unless an explicit unsafe override is supplied,
      and reserve a bounded dirty-page/writeback share inside the advertised
      memory envelope.
- [x] Validate that DataFusion + non-DataFusion sub-budgets and writer buffers
      fit the advertised envelope.
- [ ] Complete production resource qualification. Deterministic tests now cover
      metadata/postings/bloom cardinality rejection, admission pressure,
      cancellation, staged cleanup, permit release, and next-pass survival.
      Still run and retain artifacts from concurrent forced sort spill and
      spill-cap exhaustion under a real cgroup using
      `scripts/profile-compact-memory.sh`; unit/E2E fixtures cannot establish RSS.

### Ingest, WAL, and block building
- [x] Rotate/upload block-sized chunks during WAL recovery. Recovery decodes
      each frame transactionally into scratch, uploads synchronously at the
      normal builder thresholds, and releases the old WAL range only after the
      complete backlog succeeds.
- [ ] Add one global ingest memory envelope covering active builders and
      encode/upload tasks. Today 5 signals × 8 shards × 128 MiB targets can retain
      ~5 GiB before encode scratch, while upload concurrency scales with physical
      CPU count rather than available memory.
- [ ] Stop idle connections retaining peak scratch-builder capacity for all
      signals. Shrink/replace oversized scratch after merge or use a bounded
      shared pool; enforce an aggregate connection-scratch budget.
- [x] Reject corrupt/implausible WAL frame lengths before allocation. Append and
      replay share the outer 32 MiB protocol cap; oversized replay data fails
      closed so its source segment is not silently released.
- [ ] Make the live logs watermark a contiguous-durability frontier. Concurrent
      block B can currently upload before an earlier block A (or while A fails)
      and advance `wal_seg_max` past A, temporarily hiding A's live-ring records
      until replay. Track completed ranges and advance only across a durable
      prefix.
- [ ] Revisit the ACK durability boundary. WAL append is buffered and fsyncs on
      rotation, so ACK means process-crash buffering rather than power-loss
      durability. Either implement group commit before ACK or document and
      enforce the intended RPO explicitly.
- [ ] Publish legacy metrics/log tail items only after full decode and WAL commit.
      Their streaming taps can currently emit a valid prefix from a malformed
      batch that is subsequently rejected and never stored.

### Query and queryd
- [x] Size compaction's log body-bloom admission for its in-memory distinct-gram
      builder rather than the compact serialized input blooms. Ordinary 2,400- and
      24,000-row smoke merges now receive permit-relative working memory while
      pathological cardinality still fails as a controlled resource outcome.
- [ ] Budget per-query fingerprint→label materialization outside DataFusion.
      It is limited to matching fingerprints and interned per block; still to
      do: build only when projected, and cap/reserve fingerprints, label pairs,
      candidates, and bytes.
- [ ] Stream queryd metadata pair discovery into bounded sets. Projected postings
      reads currently materialize a complete sidecar before applying the
      1,000/10,000 suggestion limits, multiplied by fill concurrency.
- [ ] Add in-flight byte admission to object-store range reads. The buffer pool
      caps only idle retained buffers; checked-out concurrent Parquet ranges are
      unbounded outside the DataFusion pool.
- [ ] Treat the bloom cache budget as a peak-fill budget as well as a retained
      budget: reserve by stored size before download, as postings fills do
      (`PostingsCacheConfig::max_fill_bytes`), and cap decoded structures of both.
- [x] "Slowest traces" over 6 h or more was refused in production: `TopK`
      charged the whole aggregate output again for every slice of it that it
      kept. Slices are now copied first (`crates/query/src/own_slices.rs`).
- [ ] Read less for one metric. Rows are sorted by fingerprint, a hash, so the
      series of a metric are spread over a block, and pages have 20,000 rows. In
      `scan_latency -- --blocks 100 --series 4000 --points 250`, a chart of 40
      series out of 4000 reads 8.2 MiB of each 9.7 MiB block. Try smaller pages,
      or sorting by metric name first; both only help blocks written afterwards.
- [ ] Keep `PostingsCache` and `BloomCache` in the generic `ByteLru` that the
      footer cache uses, instead of three versions of the same LRU.
- [ ] Count the row groups of blocks that planning leaves out as pruned. They
      are in no plan, so `QueryStats` and `scan_complete` miss them.
- [x] Repeat object store reads that stall (found 2026-12-24, measuring 0.28.0). Hetzner
      sometimes takes 13-30 s for a 200 KB range others get in 0.1-0.4 s; in one 18-block
      chart 4 blocks stalled and made it 53 s. queryd, scry-server and compact all log
      30 s timeouts. A query needs hundreds of reads, so it often meets one. Send a
      second GET when the first has had no answer for far longer than usual, take
      whichever answers first, and bound the extra requests.
- [x] A trace lookup reads every column of row groups that turn out not to hold the
      trace, since D-081 fetches a row group's columns in one round. Over 7 days that
      doubled the bytes (26 -> 53 MB) and took 5 s instead of 1.5. Read the columns of a
      selective filter first where few row groups are expected to match.
- [ ] Shrink decoded postings. A production metrics index takes ~4 MB decoded
      against ~1 MB stored, nearly all of it 8-byte fingerprints repeated once
      per label, so queryd's 128 MiB cache holds ~33 blocks and a 7-day query
      (~100 blocks) never finds its indexes cached. Per-block ordinals into one
      fingerprint list would halve it.
- [ ] Stop writing `all_fingerprints` to `meta.json`: no query reads it any more.
      Check compaction and reconcile first.
- [ ] Do not spawn one rejection task per excess query socket. Reject/drop inline
      under a short timeout or use a separately bounded rejection pool.
- [ ] Tighten live-query memory: enforce a smaller frame bound before allocation,
      reserve before decode/retention, avoid cloning the retained live rows, and
      account capacities/container overhead.
- [ ] Bound Fleet and live-registry discovery by instance count and total bytes;
      avoid Lua/full-response accumulation and parse→reserialize duplication.
- [ ] Put global byte/name/block/TTL limits on the process metadata suggestion
      view, and remove stale UUID single-flight `Weak` entries so long-lived
      queryd memory does not grow monotonically.
- [ ] Reduce query response copies (Arrow payload, framed payload, wire buffer,
      result-cache tee) and budget serialization across active queries.
- [ ] Reconcile queryd's independent DataFusion/cache/live-fetch budgets against
      the cgroup limit at startup, and configure/measure a bounded disk-backed
      query spill area. One-shot/public query helpers must stop constructing
      unbounded default DataFusion runtimes.

### Gateway, replay, and tail
- [x] Represent OTLP Histogram, ExponentialHistogram, and Summary data without
      loss. Ingest protocol and metrics-block schema v2 preserve exact numbers,
      temporality/start time, buckets, quantiles, descriptors, flags, reset hints,
      and exemplars; Prometheus remote-write v1/v2 native histograms map to the
      same canonical representation.
- [ ] Add reset-aware structured metric operators after the raw SQL/UI boundary:
      ordered cumulative-to-delta/rate with predecessor lookback, strict explicit
      histogram merge, exponential scale alignment, histogram quantile/fraction,
      and PromQL range-vector/staleness semantics. Summary quantiles must remain
      non-mergeable and exact-match only.
- [ ] Add the bundled Linux process-sampling backend for `scry agent`: resolve the
      opted-in pod's current container ID to stable cgroup/process handles, ship an
      isolated opt-in `hostPID` deployment overlay with minimal perf/eBPF capabilities,
      generate and symbolize pprof, probe degraded capabilities, and qualify amd64 +
      arm64 across supported kernels. The bounded pod-selected pprof puller is the
      safe first backend; do not silently fall back to privileged sampling.
- [ ] Add alpha OTLP Profiles (`v1development`) only with a complete structured
      OTLP-to-pprof conversion; Pyroscope Push v1 is the stable profile ingress.
- [ ] Add global/per-route concurrency admission to gateway HTTP/gRPC. Request
      bodies and gzip/Snappy expansion now have a 32 MiB ceiling; concurrency
      still needs an aggregate retained-byte/admission budget.
- [ ] Make gateway sink queues byte-weighted, not only item-count bounded, and
      stream/chunk Loki/OpenSearch/native destination encoders instead of building
      complete payloads per slow sink worker.
- [ ] Bound OpenSearch replay by bytes as well as page/record count: cap CLI
      sizing knobs, response/document sizes, and flush mapped batches before the
      negotiated wire ceiling.
- [ ] Add dedicated tail subscriber/endpoint limits and global/per-subscriber
      byte budgets; current bounded record-count queues still multiply retained
      payloads by subscriber count.

## D-056 replay-opensearch (follow-ups, non-blocking)
- [ ] `--follow`: after draining to PIT open-time, re-open the PIT and continue
      past the last-seen timestamp for a live tail (core is drain-once-to-now).
- [ ] PIT `slice` parallelism / multi-connection fan-out — split the corpus into
      N `slice` shards each on its own reader+connection, for when a single
      reader caps below scry's ingest ceiling (would surface `--slices`).
- [ ] Legacy `scroll` API fallback for pre-2.4 OpenSearch/Elasticsearch clusters
      (PIT-only today).
- [ ] Replay metrics/traces/profiles, not just logs (logs-only in v1).
- [ ] Resumable checkpointing of the `search_after` cursor so an interrupted
      multi-TB run can resume instead of restarting from the oldest doc.

## D-039 convergence polling (follow-ups, found 2026-09-26)
- [ ] Prune poll cursors. `poll_cursors` keeps one row per `(signal, writer,
      date)` ever seen and `poll_once` issues one LIST per row every poll
      interval, so poll LIST volume grows with retained history (a 30-day,
      8-writer, 4-signal deployment already lists ~1,000 prefixes every 5 s).
      Candidates: drop cursors for dates older than the look-back plus a margin
      (the full walk re-seeds a prefix that gains a late block), or drop them
      with the partition's last block at retention.
- [ ] `Catalog::reconcile_from_bucket` has no known-UUID filter and fetches
      sidecars sequentially: every standalone `scry compact` / `scry retention` /
      `scry list` / compactd startup reconcile pays one GET per block. Give it
      the D-066 key-parse + `known_block_uuids` filter and bounded concurrency
      the cluster full walk already has (or route those callers through it).

## D-055 catalog snapshot bootstrap (follow-ups, non-blocking)
- [ ] Real `ALTER TABLE`-based catalog migration framework. Today
      `Catalog::init_schema` is `CREATE TABLE IF NOT EXISTS` only and cross-version
      persistence is guarded by `PRAGMA user_version` — a `CATALOG_SCHEMA_VERSION`
      bump forces one cold reconcile (the snapshot is refused) until the next
      snapshot is written at the new version. Additive migrations would let a newer
      binary accept an older snapshot instead of rebuilding.
- [ ] Lease-gate snapshot production so only the maintenance-lease holder uploads
      under multi-instance (today every `--catalog-snapshot-interval` instance
      uploads — correct but redundant bandwidth). Also: snapshot history/GC +
      compression.
- [ ] Fold snapshot restore into `scry get` / one-shot query paths (daemon-only
      today).

## D-054 merged history+live query (follow-ups, non-blocking)
- [ ] Unit test for schema parity between the live `RecordBatch`
      (`build_live_logs_batch`) and the block-backed `LogsTable` schema. Currently
      proven end-to-end (the `UNION ALL` in `smoke-live.sh` fails loudly on a
      mismatch), but a direct `assert_eq!(schema, logs_table_schema())` would catch
      a drift without needing Garage+Valkey. The dedup *selector* is already
      unit-tested (`live_record_is_durable`).
- [ ] Extend the merged view to metrics/traces/profiles (logs-only in v1).
      **Still open after D-065** — that widened the best-effort *tail* to
      metrics, not this exact, watermark-deduplicated `--live` query. The
      metrics chart's live half is a client-side approximation of `date_bin`
      with a strictly-newer-bucket seam; an exact merged metrics query would
      replace it.
- [ ] `scry get` one-shot live-merge (daemon-only today, mirroring D-053's tail
      front-door).

## D-065 metrics live tail (follow-ups, non-blocking)
- [ ] Labels repeat on every `TailSample`, as they do on every `TailRecord`. For
      a wide metrics tail that is real bandwidth; a per-connection series
      dictionary (send labels once per fingerprint, then samples reference it)
      would fix it for both frames. Deferred: the drop-on-full channel already
      bounds the server, and consistency with `TailRecord` won for now.
- [ ] Surface the server-side drop count to the client. A wide-open metrics tail
      with no matchers drops heavily and currently just looks sparse; the count
      exists on the server (logged) but never reaches the CLI or the UI, so
      backpressure reads as data loss.
- [ ] Traces/profiles stay untailable (both the server and the relay refuse
      them). A span stream is plausible; a pprof blob stream is not.

## scry tail: SIGPIPE (pre-existing, found 2026-08-29)
- [ ] `scry tail ... | head -5` panics instead of exiting quietly:
      `failed printing to stdout: Broken pipe (os error 32)`. Rust ignores
      SIGPIPE and `println!` panics once the reader closes, so piping a tail
      into `head`/`grep -m`/`less` and quitting always ends in a panic message.
      Affects the logs tail identically — not introduced by D-065, just noticed
      while exercising it. Fix: treat a `BrokenPipe` write error on stdout as a
      clean exit in the tail print loop (write via `Stdout::write_all` and match
      the error, rather than `println!`).

## Web UI / desktop (mobile)
- [ ] Collapsible sidebar: let the query form collapse entirely (toggle) so the
      results pane can use the full width on mobile. Current `@media (max-width:720px)`
      only stacks form-above-results; a manual collapse would be better.

## Query result cache (pre-existing, found 2026-08-28)
- [x] The D-059 default-query-window clamp defeated the result cache for queries
      without explicit bounds by putting the exact current nanosecond into the
      key. The effective lower bound is now snapped to a 30-second bucket
      (capped by unusually short configured windows) before both candidate
      selection and cache-key construction, so execution and identity remain
      identical while repeated dashboard requests can hit.

## Workspace clippy (pre-existing, found 2026-12-13, clippy 0.1.99)
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` fails on committed code
      the newer toolchain now lints: `double_must_use` from the `#[async_trait]`
      expansion at `crates/status/src/lib.rs:35`, and `manual_range_contains` at
      `crates/query/tests/end_to_end.rs:323`.

- `crates/binschema-runtime/src/expr.rs` (vendored) trips `unnecessary_map_or`, which
  stops `cargo clippy -- -D warnings` at that crate. Fix it in binschema's
  `rust/src/expr.rs`, then regenerate with `scripts/gen-proto-all.sh` from a
  committed binschema tree (found 2026-12-23).
- The binschema runtime vendored in 91d9376 decodes a v1 `MetricsBatch` (gateway
  native-wire path only) ~60% slower than before: 0.22 -> 0.35 ms for 500 series and
  20k samples, same allocations. Metrics/logs streaming decode is within ~6%, encode
  is 1.5-5x faster and `Batch` frame encode ~75x. Cause not established; compare the
  integer readers' error path (`end_of_input()`) in binschema's `rust/src/bitstream.rs`.

## Compaction backlog follow-ups (found 2026-12-12, gothab investigation)

- [x] Compaction admission rejected ~99% of planned merges on gothab (compactd:
      1,003,655 `RequestTooLarge` vs 16,248 merges in 8.6 days); the planner kept
      re-proposing the same `fanout` smallest inputs, so these partitions never
      progressed. The cause was the 12–62× `main_read` overestimate below; a
      merge is still all-or-nothing (D-079 rejects shrinking it, which would
      erode what a level means).
- [x] `main_read` charged every input its largest row group's full *uncompressed*
      size, 12–62× the measured peak. It now charges the compressed chunks plus
      one decoded page per column (page limits pinned in `scry_block`), measured
      3.0–3.5× above peak by the ignored `compact/tests/merge_memory.rs` harness.
- [x] Pre-v0.24 rows never got `meta_json_size_bytes` backfilled; the full walk
      now backfills them from its LIST sizes without GETs.
- [x] `compactd`'s "compaction pass completed" log omitted `resource_failed`.
- [x] `compact_partition`'s immediate zero-grace reap counted into a throwaway
      `CompactReport`, so `reaped` / `blocks.reclaimed` undercounted.
- [x] A resource-rejected plan paid lease acquisition plus a partition LIST
      (`reconcile_partition`) every pass; a permanently refused input set is now
      skipped for `REFUSED_PLAN_RETRY` before the lease (D-079).
- [x] `scry get --remote ... --show` printed no rows; `--show` is now honoured on
      the remote path too.
- [ ] Page-granular merge reads. Each merge input reader fetches one row
      group's whole compressed column chunks; that term (`main_read`) is most
      of a merge's memory and scales with fanout. Fetching a page at a time
      (via the offset index) would cut it to about one page per column per
      input. Weigh the extra range GETs per merge, and rerun
      `compact/tests/merge_memory.rs` (2026-12-21, 8-way metrics: estimate
      242 / 283–299 / 296 MiB, measured 72–83 / 85–98 / 128 MiB for
      L0→L1 / L1→L2 / L2→L3).

## Codebase review follow-ups (found 2026-12-21)

### Critical

- [x] `scry-alloc`: `purge_all_arenas()` reads/writes `arena.4096.{dirty,muzzy}_decay_ms`,
      which passes `4096` straight to `arena_get(&arenas[4096])` past `MALLOCX_ARENA_LIMIT`
      (4095) — C UB and failed multi-arena purge. Switch to `arena.4096.purge`
      (`crates/alloc/src/lib.rs:13-15,87-127`).
- [x] `scry-client` / `scry-agent`: `Client::send_batch` ignores non-accepted `BatchAck`
      statuses (`ACK_THROTTLED` from `gateway --listen-wire`, `ACK_REJECTED` from `ingestd`)
      and returns `Ok(())`, so `scry-agent` clears pending buffers and silently drops 100% of
      batches during upstream outages (`crates/client/src/lib.rs:380-408,436-449`,
      `crates/agent/src/lib.rs:927-936`).
- [x] Untrusted-input panics & OOM amplification:
      - `LogsBlockBuilder::merge` panics (`assert_eq!`) on untrusted v1 fingerprint collisions
        under the pipeline mutex (`crates/block/src/logs.rs:304-315`).
      - `gateway::promwrite::decode_hex` panics on even-length non-ASCII UTF-8 exemplar IDs
        (`crates/gateway/src/promwrite.rs:549-557`).
      - `agent::promparse::parse_label_block` panics on `\X` escapes where `X` is a multi-byte
        UTF-8 lead byte (`crates/agent/src/promparse.rs:287-309`).
      - `BodyBloom::from_bytes` accepts `m_bits == 0` / `ngram == 0` / unbounded `k`, panicking
        in `contains_pattern`/`test_gram` (`crates/block/src/bloom.rs:196-211,244-276`).
      - `errors::occ1::Cursor::value` rewinds `self.pos = end` on `payload_len = 0` (15-byte
        OOM amplification) and has unbounded recursion (`crates/errors/src/occ1.rs:241-303`).

### High — Security, Data Safety & Consistency

- [x] `scry-webui` `alertd` proxy: percent-decoded `Path(path)` only checks `/` segments for
      `".."`, allowing `..%5c` backslash traversal out of `/v1/` with the service bearer token
      and `%3f`/`%23` query/fragment injection (`crates/scry-webui/src/alertd.rs:61-78`).
- [x] `scry-agent` pod discovery: `prometheus.io/port` and `prometheus.io/scheme` annotations
      are interpolated unvalidated into `{scheme}://{pod_ip}:{port}{path}`, enabling SSRF / URL
      authority injection (`crates/agent/src/discovery.rs:178-194,244-254`).
- [x] `scry-alertd` control API: JSON deserialization and template compilation run before
      `authenticate()` and `admit_control()`, bypassing `--max-control-requests` and leaking
      serde schema errors (`crates/scry-alertd/src/lib.rs:573-623`,
      `crates/scry-alertd/src/targets.rs:443-486`).
- [x] `scry-catalog`: out-of-order descendant-before-ancestor `insert_block` marks ancestors
      `superseded = 1` with `superseded_by = NULL`, permanently orphaning them from both
      compaction reaping and retention (`crates/catalog/src/lib.rs:537-559,1110-1139`).
- [x] `scry-compactd`: `full_walk` and pub/sub `apply_event` use `Duration::ZERO` instead of
      `compact_cfg.grace`, immediately reaping blocks out from under in-flight `queryd` scans
      (`crates/scry-compactd/src/lib.rs:453,489,614`).
- [x] `scry-wal`: `Wal::rotate` swaps `self.current` before `old_file.sync_all()` and updating
      `current_seq` (corrupting future rotations on error/cancel); `ReplayIter` silently skips
      truncated/corrupt sealed segments and emits phantom frames on zero-filled tails
      (`crates/wal/src/lib.rs:188-243,405-464`).
- [x] `scry-objstore`: `ensure_deployment_manifest` writes a random UUID manifest to an empty
      bucket before checking `expected_deployment_id` (`crates/objstore/src/manifest.rs:39-61`).
- [x] `scry-server` ingest shutdown: `serve_with_shutdown` flushes shards without stopping or
      draining active connection tasks, allowing concurrent/post-flush WAL appends and ACKs
      (`crates/server/src/server.rs:350-383`).
- [x] `scry-server` ingest ACK classification: WAL/rotate I/O failures return `ACK_REJECTED`
      (`REJECT_BAD_SCHEMA`) instead of retryable throttling, and `spawn_upload` failure rejects
      already-WAL-committed records (`crates/server/src/server.rs:1343-1361`,
      `crates/server/src/pipeline.rs:661-677`).

### High — Compaction, Query, Errors, Alerts & Resources

- [x] `scry-resources`: strict cgroup v2 discovery reads `memory.max`/`memory.high` on every
      hierarchy directory including `/sys/fs/cgroup`, failing with `ENOENT` on standard Linux
      hosts (`crates/resources/src/lib.rs:472-540`).
- [ ] `scry-compact`: minimum valid envelope (`128 MiB`) sets `non_datafusion_memory_bytes` and
      `merge_fixed_bytes()` both to `32 MiB`, so every merge estimates `>= 33 MiB` and is
      permanently refused (`crates/compact/src/resource.rs:72-105`).
- [x] `scry-compact` / `scry-catalog`: `row_to_entry` hardcodes `compacted_from: Vec::new()`,
      making `CompactionPlan::oversized` and `report_stuck_partitions` dead code against SQLite
      (`crates/compact/src/policy.rs:147-178`, `crates/catalog/src/lib.rs:1957`).
- [x] `scry-valkey`: non-lease Valkey commands lack timeouts (`default_command_timeout = 0`),
      stalling bucket convergence (`poll_once` / `full_walk`) during Valkey outages
      (`crates/valkey/src/staged.rs:190-250`, `crates/scry-compactd/src/lib.rs:502,623-628`).
- [x] `scry-server` / `scry-query`: concurrent queries overwrite each other's `EvictOnNotFound`
      in the shared `RuntimeEnv` object-store registry, breaking 404 repair and supersession
      (`crates/server/src/query_service.rs:1259-1260,2296-2297`).
- [x] `scry-query` caches (`PostingsCache` & `BloomCache`): `weight.swap` outside `state.lock()`
      corrupts `bytes_in`; error-path `map.remove` lacks `Arc::ptr_eq`; cancelled fetches leak
      zero-weight slots forever (`crates/query/src/postings_cache.rs:486-538`,
      `crates/query/src/bloom_cache.rs:380-435`).
- [x] `scry-query` `MetricsTable::scan`: passes v2/v3 `WHERE` filters verbatim onto v1/v2
      branches (schema error) and omits Parquet column projection pushdown
      (`crates/query/src/table.rs:289-364`).
- [x] `scry-queryd` `tail_relay`: polls non-cancel-safe `read_frame` inside `tokio::select!`,
      desyncing/killing tail sessions; missing Subscribe/write timeouts and shutdown cleanup
      (`crates/scry-queryd/src/tail_relay.rs:64-91,169,313-348`).
- [x] `scry-server` query control-plane isolation: `LabelValuesRequest` for `Traces` runs a
      full DataFusion scan before D-075 memory admission/cancellation, while real control-plane
      RPCs still queue behind `query_active_permits`; label warmer ignores memory pressure and
      aborts logs warming on a single metrics 404 (`crates/server/src/query_service.rs:613-676,739-758,2080-2123`).
- [x] `scry-errors`: idle cursor wrap-and-crawl resets `RAW_LOGS_CURSOR_PARTITION` to the
      oldest 128 already-covered blocks on every idle pass, blinding reconciliation to new
      blocks until the entire live catalog is crawled (`crates/errors/src/engine.rs:302-370,402-409`).
- [x] `scry-alert`: `Recovering -> NoData/Error -> Firing` drops `resumed = true` (duplicate
      Firing notification), and `Recovering -> NoData/Error -> Inactive` counts outage duration
      as healthy `recover_for_seconds` hold time (`crates/alert/src/state.rs:177-216,289-312`).
- [x] `scry-alertd`: `test_send` returns cached `TestResult` before verifying `TestIntent`,
      allowing cross-target/revision idempotency bypass (`crates/scry-alertd/src/targets.rs:942-967`).
- [x] SQLite operational limits: missing `PRAGMA busy_timeout` on `Catalog` and `ErrorsDb`
      connections (`crates/catalog/src/lib.rs:197-241`, `crates/errors/src/sqlite.rs:291-353`);
      `distinct_label_names`/`distinct_label_values` exceed SQLite's 32,766 variable limit on
      large catalogs (`crates/catalog/src/lib.rs:1363-1405`).
- [x] `scry-retention`: standalone `scry retention --watch` only reconciles from the bucket
      once at startup and exits on any single transient pass error
      (`crates/retention/src/lib.rs:144-190`).
- [x] `scry-agent`: `00c13d9` holds `capacity = 2` channel permits across 10s scrapes and
      10-30s pprof pulls (starving healthy targets), and `status.rs` kept stale
      `LOG_QUEUE_CAPACITY = 8192` vs `256` (`crates/agent/src/discovery.rs:621-627`,
      `crates/agent/src/profile.rs:111-123`, `crates/agent/src/status.rs:5`).
- [x] `scry-gateway`: `otlp_logs::map_logs` skips charging `encoded_work` when record encoding
      fails (`crates/gateway/src/otlp_logs.rs:409-423`).
- [x] `scry-proto` / `scry-agent` / `scry-gateway`: binschema `as u8`/`as u16` length
      truncation silently corrupts batches on >255-byte K8s label keys or >65,535-entry
      resources/scopes, crash-looping `scry-agent` (`crates/proto/src/generated.rs:2357-2369`,
      `crates/agent/src/lib.rs:877-907`). (Checked encoders + UTF-8 label truncation landed in
      `scry-proto`/`scry-agent`/`scry-gateway`; upstream `~/Projects/binschema` codegen itself
      still emits unchecked casts.)
- [x] `scry-ingestd`: `--no-maintenance` silently disables `--errors-db` error processing
      despite `--no-errors` being a separate flag (`crates/scry-ingestd/src/lib.rs:937,1020-1045`).
- [x] `scry-block` hot-loop allocations & O(N*S) scans: `LogsV2Appender::record` linearly scans
      `stream_dict` and allocates resource `String`s per record (`encode()` also retains 9
      v2/v3 vecs); `MetricsV2Appender::point()` re-encodes every point to `Vec<u8>` just for
      `bytes_est` and deep-clones `MetricDescriptorV2` per point (`crates/block/src/logs.rs:535-584,808-814`,
      `crates/block/src/metrics.rs:957-990,1055-1104`).

### High — Web UI & Desktop (SolidJS / Tauri)

- [x] `InspectorRail` never updates when clicking a second log row due to non-keyed `<Show>`
      eagerly unwrapping `sel()` (`desktop/src/components/explore/InspectorRail.tsx:41-58`).
- [x] `VolumePanel` and `MetricsPanel` wrap `<div ref={host} />` inside `<Show>`, detaching
      `ResizeObserver`, leaking uPlot instances, and rendering blank after signal switches
      (`desktop/src/components/VolumePanel.tsx:129-194`,
      `desktop/src/components/explore/MetricsPanel.tsx:292-310`).
- [x] `logout()` and route unmounts leave live `/api/tail` streams and auto-refresh timers
      running (`desktop/src/store.ts:302-308`, `desktop/src/components/explore/QueryBar.tsx:233-246`).
- [x] Missing stale-response generation guards on `runSpec()`, `refreshFleet()`,
      `ensureLabelValueCounts()`, and `refreshLabels()` Profiles reset
      (`desktop/src/store.ts:381-398,479-522,578-637`).
- [x] Tauri/HTTP tail cleanup and IPC bounds: frame/protocol errors leak Tauri tail tasks and
      leave HTTP `reader` uncancelled; `TailRegistry::tasks` spawn-vs-insert race leaks
      `JoinHandle`s; Tauri `run_query` lacks timeout and response size cap
      (`desktop/src/protocol/transport-tauri.ts:48-75`,
      `desktop/src/protocol/transport-http.ts:94-108`,
      `desktop/src-tauri/src/lib.rs:61-150`).

### Build, CI & Release

- [x] `Dockerfile` and `.github/workflows/release.yml` build `scry` without `desktop/dist` or
      `SCRY_EMBED_WEBUI=1`, shipping an empty embedded Web UI (HTTP 500 on `scry web`).
- [x] `.github/workflows/ci.yml` `desktop` job runs `typecheck` and `build` but never runs
      `bun run test` (158 Vitest tests).

### Medium

- [ ] `scry-compact`: `SidecarBudgets::bloom` overcharges metrics merges and permanently stalls
      bloomless log blocks (`crates/compact/src/merge.rs:188-208,864-883`); zero-grace inline
      reap in `compact_partition` is unscoped and races under `parallelism > 1`
      (`crates/compact/src/engine.rs:474-528`).
- [x] `scry-compactd`: leased mode ignores `--no-reconcile`, double-runs `full_walk` on cold
      boot, and skips graceful `SIGTERM`/`SIGINT` shutdown (`crates/scry-compactd/src/lib.rs:486-630`).
- [x] `scry-valkey`: raw URL (with password) logged at `INFO` (`crates/valkey/src/client.rs:45-54`);
      `remote_status.rs` multi-key Lua lacks hash tags (`CROSSSLOT` on Valkey Cluster)
      (`crates/valkey/src/remote_status.rs:13-76`).
- [x] `scry-gateway` / `scry-agent`: `ScrySink` drops its shared upstream TCP connection on any
      single client disconnect/timeout and maps permanent rejections to 503
      (`crates/gateway/src/sink_scry.rs:83-194`); CRI tailer ignores `(dev, ino)` rotation and
      drops UTF-8 chars split across 16 KiB `P`/`F` fragments (`crates/agent/src/cri.rs:230-307`);
      K8s watch relist ignores `Init`/`InitDone` and leaks deleted pods forever
      (`crates/agent/src/discovery.rs:156`).
- [x] `scry-server` / CLI / `scry-webui` / `scry-status`: `WorkerAuthenticator` `+2*skew`
      replay bypass and 16k-entry `HashMap` clone per handshake
      (`crates/server/src/query_worker.rs:291-315`); `scry list --no-reconcile` still requires
      `SCRY_OBJSTORE_*` env vars (`crates/scry-list/src/lib.rs:66`); `scry` tracing writes to
      `stdout` instead of `stderr` (`crates/scry/src/main.rs:80-85`); `scry web` graceful
      shutdown hangs on active `/api/tail` streams (`crates/scry-webui/src/query.rs:222-256`)
      and `/api/logout` lacks CSRF `same_origin` check (`crates/scry-webui/src/auth.rs:76-80`);
      `scry status` server has no timeouts/task cap and spins on `accept()` errors
      (`crates/status/src/lib.rs:94-162`).
- [x] `scry-query` CLI: `scry get --remote` defeats 30s result-cache bucketing and buffers all
      batches under hardcoded 64 MiB/30s limits (`crates/query/src/cli.rs:338-363,645-649`).
- [x] `scry-alertd` / `scry-httpsig`: `SecureWebhookTransport::send` fails on bracketed IPv6
      literals and only pins `addresses[0]` (`crates/scry-alertd/src/targets.rs:1247-1268`);
      `SigV4Signer::sign` silently hashes `&[]` for streaming bodies and does not strip stale
      SigV4 headers on re-sign (`crates/httpsig/src/sigv4.rs:101-133`).
- [x] `scry-alertd` / `scry-errors`: duplicate `test_send` waiters poll S3 every 25ms for up
      to 121s (`crates/scry-alertd/src/targets.rs:968-991`); `save_errors_snapshot` is
      unfenced mid-upload (`crates/errors/src/snapshot.rs:148-170`).
