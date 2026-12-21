
## Notification delivery follow-ups

- Before sustained monitor-linked delivery, replace per-send HTTP client construction
  with bounded reusable policy-pinned pools and cap DNS answer collection.
- Make the 10,000 notification-target quota a durable cluster-wide reservation rather
  than a projection-local soft limit; clustered mutation serialization alone cannot
  make a stale local count authoritative.
- Define retained-secret garbage collection from revision/intent dependencies so old
  replacements and deleted targets cannot eventually make key rotation exceed its
  bounded secret-head scan.
- Add transport-level DNS/TLS/redirect/proxy/rebinding tests and clustered mutation,
  lease-takeover, crash-after-send, secret replacement/clear, deletion replay, and cold
  projection rebuild fault-injection coverage before monitor-linked delivery ships.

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
      Intern while constructing, build only when projected, and cap/reserve
      fingerprints, label pairs, candidates, and bytes.
- [ ] Stream queryd metadata pair discovery into bounded sets. Projected postings
      reads currently materialize a complete sidecar before applying the
      1,000/10,000 suggestion limits, multiplied by fill concurrency.
- [ ] Add in-flight byte admission to object-store range reads. The buffer pool
      caps only idle retained buffers; checked-out concurrent Parquet ranges are
      unbounded outside the DataFusion pool.
- [ ] Treat postings/bloom cache budgets as peak-fill budgets as well as retained
      budgets: HEAD/reserve before download, cap decoded structures, and prevent
      concurrent oversized fills from exceeding the process envelope.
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

## Compaction backlog follow-ups (found 2026-12-12, gothab investigation)

- [x] Compaction admission rejected ~99% of planned merges on gothab (compactd:
      1,003,655 `RequestTooLarge` vs 16,248 merges in 8.6 days); the planner kept
      re-proposing the same `fanout` smallest inputs, so these partitions never
      progressed. A merge now shrinks to the smallest inputs that fit (D-079).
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
