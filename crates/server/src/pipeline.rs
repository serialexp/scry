//! Generic, process-scoped durability pipeline for one signal.
//!
//! Owns the per-writer WAL, the active block builder, the destination
//! object store, and the optional online catalog. Shared across
//! sessions via `Arc<Mutex<_>>`. Per `ARCHITECTURE.md § The WAL` the
//! WAL is per-writer (per-signal) — every connection that lands on
//! this process funnels signal-X ingest through the same pipeline.
//!
//! ## Generic over the block builder
//!
//! The same WAL → builder → upload → catalog machinery applies to every
//! signal that follows the v0.1 shape. The only signal-specific bits
//! are (a) the builder type, (b) the WAL signal subdirectory name, and
//! (c) the wire decoder that turns batch payloads into builder appends.
//! [`Pipeline`] is generic over a [`BlockBuilder`] for (a) and (b), and
//! [`Pipeline::ingest`] takes a decode-function pointer for (c). Each
//! signal gets its own concrete `Pipeline<B>` instance; the rest of the
//! file is signal-agnostic.
//!
//! ## Decode out of lock
//!
//! The CPU-heavy part of ingest is the bit-level binschema decode that
//! turns a batch payload into builder appends. It used to run *inside*
//! `ingest()` under the pipeline mutex, serialising every connection's
//! decode for a signal onto a single core. Now each connection decodes
//! into its own private scratch builder with **no lock held** (see
//! [`Pipeline::new_scratch`] / [`Pipeline::decode_fn`]), so decode scales
//! across connections, and then takes the lock only to
//! [`Pipeline::ingest_decoded`] — a WAL append plus a cheap column merge
//! ([`BlockBuilder::merge`]). The serialized critical section shrinks
//! from a full decode to memcpy-grade work.
//!
//! ## Background upload
//!
//! The slow part of closing a block (parquet encode + S3 PUT) used to
//! run inline inside `ingest()`, pinning the pipeline mutex and blocking
//! every subsequent inbound batch on every connection. That made the
//! server ack-bound on upload latency rather than on its own ingest
//! throughput.
//!
//! Now: when the builder hits `should_close`, `spawn_upload` first
//! acquires a permit from the upload semaphore *while the pipeline mutex
//! is still held by the caller*. Only then is the WAL rotated and the
//! full builder swapped out for a fresh one (both fast — fsync +
//! `mem::replace`) and the encode + PUT spawned as a tokio task that
//! owns the permit. The CPU-heavy encode (sort + Arrow build + zstd)
//! itself runs on the blocking pool inside `BlockBuilder::finish_and_upload`
//! (`tokio::task::spawn_blocking`), so compressing a block doesn't
//! monopolise an async worker that should be servicing ingest decode.
//! When the upload finishes the task releases the now-uploaded WAL
//! segments and inserts the catalog row. The WAL lock is held only to
//! *validate + snapshot* the release (`prepare_release`, microseconds);
//! the actual `unlink`s (`release_segments`) run lock-free, so a block
//! release never stalls the foreground append path — which takes the WAL
//! lock under the pipeline mutex on every batch.
//!
//! The semaphore is normally *shared across all signals* (one pool sized
//! to the host's physical core count — see [`Pipeline::with_upload_sem`]
//! and [`MAX_INFLIGHT_UPLOADS`]), because encode is CPU-bound and CPU is
//! a global resource: a single hot signal should be able to use every
//! core, and the total number of blocks encoding at once must not exceed
//! what the cores can absorb.
//!
//! Acquiring the permit *before* spawning is what bounds memory: if
//! `MAX_INFLIGHT_UPLOADS` uploads are already running, the permit wait
//! happens under the pipeline mutex, so the connection's `ingest()`
//! (and every other connection's ingest for this signal) blocks until a
//! slot frees. A bucket slower than ingest throttles the agents via
//! delayed BatchAcks rather than letting finished builders accumulate
//! unbounded in RAM. The permit is taken before the WAL lock, never
//! while holding it — the in-flight upload that frees a permit needs
//! the WAL lock to `mark_uploaded`, so the reverse order would
//! deadlock.
//!
//! The WAL and catalog therefore live behind `Arc<Mutex<…>>` so the
//! background task can share them with the ingest path. Lock contention
//! is negligible: append/rotate take microseconds, segment release holds
//! the WAL lock only for a validate+snapshot (the `unlink`s run
//! lock-free), and `insert_block` is a single SQLite INSERT.

use anyhow::{Context, Result};
use object_store::ObjectStore;
use scry_block::{BlockBuilder, BlockBuilderConfig, BlockEvent, BlockEventSink};
use scry_catalog::Catalog;
use scry_wal::{SegmentId, Wal, WalConfig};
use std::{
    borrow::Cow,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, Semaphore},
    task::JoinSet,
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::stats::UploadStats;

/// Default number of block encode+upload tasks in flight concurrently,
/// used when no shared semaphore is supplied via
/// [`Pipeline::with_upload_sem`]. Two is a conservative fallback (one
/// block uploading while the next finishes filling).
///
/// In production (scry-ingestd) this default is overridden: all signals
/// share a single semaphore sized to the host's *physical* core count,
/// because the dominant cost of an upload is the parquet encode (sort +
/// Arrow build + zstd), which is CPU-bound and runs on the blocking
/// pool. A shared pool lets one hot signal use every core while still
/// bounding concurrent in-flight blocks (and therefore RAM).
pub const MAX_INFLIGHT_UPLOADS: usize = 2;

/// Number of independent ingest shards per signal. Each connection is
/// pinned to one shard (by session id), so the per-signal ingest mutex
/// is no longer a single global contention point — connections spread
/// across `INGEST_SHARDS` independent `(WAL + builder + mutex)` pipelines.
///
/// Sized at 8 against a 12-physical/24-logical-core host: with the
/// lock-free decode landing ~50–79M rec/s and a single ingest mutex
/// walling at ~8–10M rec/s, ~8× independent shards lifts the ingest
/// ceiling at/above the decode ceiling, so the lock stops being the
/// binding constraint (the parquet encode sort becomes the next lever).
/// The shared upload semaphore still bounds total in-flight encode+PUT
/// across *all* shards and signals, so more shards doesn't mean more
/// concurrent encodes — just finer-grained, less-contended ingest.
pub const INGEST_SHARDS: usize = 8;

/// Decoder function type: takes a (decompressed) batch payload + the
/// active block builder, walks the wire format streaming-style, calls
/// the builder's signal-specific appender for each record, and returns
/// the record count for ack accounting.
///
/// Concrete instances live in `scry_proto::streaming` —
/// `decode_dummy_batch_into` and (after this commit)
/// `decode_metrics_batch_into`. Pulled in as a fn pointer rather than
/// a generic so the pipeline stays decoder-agnostic and binaries can
/// wire up whichever decoder matches their builder.
pub type DecodeFn<B> = fn(&[u8], &mut B) -> anyhow::Result<usize>;

/// Replay-safe redaction for an encoded WAL payload. Logs-v2 is identified by
/// its envelope magic and preserves its raw-record version and server receipt;
/// all other logs frames are v1. Signals without structured redaction are
/// returned borrowed and byte-identical.
fn redact_replayed_payload<'a>(
    signal: &str,
    payload: &'a [u8],
    logs_v2_scratch: &mut scry_proto::LogsV2StampScratch,
) -> Result<Cow<'a, [u8]>> {
    match signal {
        "logs"
            if payload
                .get(..4)
                .and_then(|bytes| bytes.try_into().ok())
                .map(u32::from_be_bytes)
                == Some(scry_proto::constants::LOGS_BATCH_V2_MAGIC) =>
        {
            scry_proto::redact_replayed_logs_v2(
                payload,
                scry_proto::LogsV2DecodeLimits::default(),
                logs_v2_scratch,
            )
            .context("redacting replayed logs-v2 payload")
        }
        "logs" => {
            scry_proto::redaction::redact_logs_v1(payload).context("redacting logs-v1 payload")
        }
        "traces" => {
            scry_proto::redaction::redact_traces_v1(payload).context("redacting traces-v1 payload")
        }
        _ => Ok(Cow::Borrowed(payload)),
    }
}

/// ZSTD level for the "dense" end of the adaptive dial: smallest blocks,
/// slowest encode. Picked when uploads are the bottleneck (spend CPU to
/// shrink bytes the bucket has to swallow) *or* when the box has CPU
/// headroom (we can afford to compress hard). Matches `--compression dense`.
const ADAPTIVE_DENSE_LEVEL: i32 = 3;

/// ZSTD level for the "fast" end: ~1.5× encode throughput for ~+31%
/// bytes. Picked only when uploads have slack *and* the host is CPU-busy
/// — i.e. encode is the active constraint and storage can absorb the
/// larger blocks. Matches `--compression fast`.
const ADAPTIVE_FAST_LEVEL: i32 = 1;

/// 1-minute load average **per physical core** at or above which the host
/// counts as "busy" for the adaptive decision. 0.85 trips us into fast
/// encode a little before full saturation, so we shed encode cost *as* the
/// box fills rather than only once it's pinned.
const ADAPTIVE_LOAD_BUSY_PER_CORE: f64 = 0.85;

/// Host physical core count, detected once. Used to normalise the system
/// load average for the adaptive-compression decision (the upload pool is
/// also sized to physical cores, so a per-physical-core ratio of ~1.0 is
/// "encode pool full").
fn physical_cores() -> usize {
    use std::sync::OnceLock;
    static CORES: OnceLock<usize> = OnceLock::new();
    *CORES.get_or_init(|| num_cpus::get_physical().max(1))
}

/// The pure adaptive-compression policy, factored out of
/// [`Pipeline::adaptive_level`] so it can be unit-tested without a live
/// semaphore or `/proc`.
///
/// * `upload_saturated` — the upload pool is full (no free permits): the
///   bucket is the wall, so compress as hard as possible.
/// * otherwise look at `load_per_core` (1-min load average ÷ physical
///   cores): busy → fast encode (CPU is the wall, save it); comfortable
///   or unknown → dense.
fn decide_adaptive_level(upload_saturated: bool, load_per_core: Option<f64>) -> i32 {
    if upload_saturated {
        return ADAPTIVE_DENSE_LEVEL;
    }
    match load_per_core {
        Some(lpc) if lpc >= ADAPTIVE_LOAD_BUSY_PER_CORE => ADAPTIVE_FAST_LEVEL,
        _ => ADAPTIVE_DENSE_LEVEL,
    }
}

pub struct Pipeline<B: BlockBuilder> {
    /// Shared with the upload task so it can call `mark_uploaded` after
    /// a successful upload without funnelling back through the ingest
    /// path.
    wal: Arc<Mutex<Wal>>,
    builder: B,
    store: Arc<dyn ObjectStore>,
    /// Optional online catalog. Updates here are best-effort: a failed
    /// insert (sqlite locked, disk full, etc.) is logged but does not
    /// fail the ingest path, because the bucket is the source of
    /// truth and a future `scry-list --reconcile` would re-derive the
    /// row anyway.
    catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
    writer_uuid: Uuid,
    cfg: BlockBuilderConfig,
    decode: DecodeFn<B>,
    /// Reusable output/record buffers for direct logs-v2 receipt stamping and
    /// redaction. Other signals never touch this storage.
    logs_v2_stamp_scratch: scry_proto::LogsV2StampScratch,
    /// Pending upload tasks. Each entry is a spawned task that owns the
    /// old builder + a semaphore permit. `flush()` drains this on
    /// shutdown; routine ingest only `try_join_next`s to reap finished
    /// ones so the set doesn't grow unboundedly during a long run.
    in_flight: JoinSet<()>,
    /// Bounds concurrent uploads so a slow bucket can't let blocks pile
    /// up in RAM. `spawn_upload` acquires a permit *before* spawning the
    /// upload task, while the caller holds the pipeline mutex — so when
    /// permits are exhausted the ingest path blocks here and the agents
    /// see backpressure, rather than builders accumulating. See the
    /// module docs and `spawn_upload`.
    upload_sem: Arc<Semaphore>,
    /// Optional live gauges for the stats endpoint. `None` means "not
    /// observed" — every update is a no-op, so tests and the
    /// no-stats-server path pay nothing.
    upload_stats: Option<Arc<UploadStats>>,
    /// When `true`, pick each closing block's ZSTD level from current load
    /// at `spawn_upload` time (see [`Pipeline::adaptive_level`]) instead of
    /// using the static `cfg.compression_level`. Set via
    /// [`Pipeline::with_adaptive_compression`] (`--compression auto`).
    adaptive_compression: bool,
    /// Optional block-lifecycle event sink. When set (multi-instance mode),
    /// every successful block upload emits a [`BlockEvent::Created`] so peers
    /// converge their catalogs via pub/sub. `None` (single-instance / tests)
    /// means uploads emit nothing — convergence isn't needed. Supplied at
    /// open ([`ShardedPipeline::open_with_config`]) rather than attached
    /// afterwards, because WAL recovery uploads blocks *during* open and
    /// they must be announced too.
    event_sink: Option<Arc<dyn BlockEventSink>>,
    /// When the current (open) block first received a record, or `None`
    /// when the builder is empty. Drives the time-based flush
    /// ([`Pipeline::flush_if_aged`]): a low-volume or idle signal would
    /// otherwise never cross the size-based `should_close` threshold, so
    /// its records would sit in RAM (and re-replay from the WAL on every
    /// restart) and never become queryable. Invariant: `Some` iff the
    /// builder is non-empty. Set on the empty→non-empty transition in the
    /// ingest paths (and after WAL replay), cleared in `spawn_upload`.
    block_started_at: Option<Instant>,
    /// This pipeline's ingest shard index (`0..INGEST_SHARDS`), stamped
    /// into every block's `wal_shard` meta at upload so the D-054 dedup can
    /// key its WAL high-water on `(writer_id, signal, shard)`. Set by
    /// [`ShardedPipeline`] from its construction loop; `0` for a standalone
    /// [`Pipeline`] (the sole shard).
    shard_index: u32,
    /// First WAL segment feeding the currently-open block — the **low**
    /// bound of the range that block will release once it uploads.
    ///
    /// A block can span several segments (`append` auto-rotates when one
    /// crosses `max_segment_bytes`), so this cannot be derived from the
    /// sealed segment alone. Uploads run concurrently and fail
    /// independently: releasing a cumulative `≤ sealed` range would let a
    /// later block's success unlink an earlier *failed* block's segments,
    /// destroying acked records that exist nowhere else. Each block
    /// therefore releases exactly `[block_low_seg, sealed]`.
    ///
    /// Starts at the active segment created when the WAL opens; startup replay
    /// uploads and releases all older segments before live ingest begins. It
    /// advances to `sealed + 1` on every `spawn_upload`.
    block_low_seg: u64,
}

impl<B: BlockBuilder> Pipeline<B> {
    /// Open the WAL (signal subdir = `B::SIGNAL`), replay leftover records
    /// transactionally into bounded recovery blocks, upload those blocks, and
    /// return a pipeline ready to ingest. Replayed records are not re-acked to
    /// the agent; acknowledged WAL data is released only after the complete
    /// recovery succeeds.
    pub async fn open(
        wal_dir: PathBuf,
        store: Arc<dyn ObjectStore>,
        catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
        writer_uuid: Uuid,
        decode: DecodeFn<B>,
    ) -> Result<Self> {
        Self::open_with_config(
            wal_dir,
            store,
            catalog,
            writer_uuid,
            decode,
            BlockBuilderConfig::default(),
        )
        .await
    }

    /// Same as [`Pipeline::open`] but with an explicit
    /// [`BlockBuilderConfig`]. `open` delegates here with the default;
    /// tests use this to force small blocks (e.g. `max_rows = 1`) so a
    /// few `ingest` calls exercise the full rotate → upload path.
    pub async fn open_with_config(
        wal_dir: PathBuf,
        store: Arc<dyn ObjectStore>,
        catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
        writer_uuid: Uuid,
        decode: DecodeFn<B>,
        cfg: BlockBuilderConfig,
    ) -> Result<Self> {
        Self::open_with_config_and_shard(wal_dir, store, catalog, writer_uuid, decode, cfg, 0, None)
            .await
    }

    /// `event_sink` receives a [`BlockEvent::Created`] for every block this
    /// pipeline uploads, WAL-recovery blocks included. A recovery block is
    /// named by a content hash, not a UUIDv7, so the incremental poll —
    /// which lists by UUID time — cannot be relied on to find it; without
    /// the event peers would learn of it only at the next full walk.
    #[allow(clippy::too_many_arguments)]
    async fn open_with_config_and_shard(
        wal_dir: PathBuf,
        store: Arc<dyn ObjectStore>,
        catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
        writer_uuid: Uuid,
        decode: DecodeFn<B>,
        cfg: BlockBuilderConfig,
        shard_index: u32,
        event_sink: Option<Arc<dyn BlockEventSink>>,
    ) -> Result<Self> {
        let wal = Wal::open(WalConfig::new(wal_dir, B::SIGNAL))
            .await
            .with_context(|| format!("opening {} WAL", B::SIGNAL))?;
        let replay_high = wal.current_segment().0.checked_sub(1).map(SegmentId);

        let mut builder = B::new(writer_uuid, cfg);
        let mut scratch = B::new(writer_uuid, cfg);
        let mut replayed_records = 0u64;
        use sha2::{Digest, Sha256};
        let mut replayed_frames = 0u64;
        let mut replayed_blocks = 0u64;
        let mut recovery_hash = Sha256::new();
        // Reused across every replayed frame. In particular, logs-v2 replay
        // redaction must not allocate fresh encoder scratch per frame and must
        // preserve the server receipt already committed to the WAL.
        let mut logs_v2_stamp_scratch = scry_proto::LogsV2StampScratch::default();
        for frame in wal.replay().context("scanning WAL for replay")? {
            let wal_payload = frame.context("reading WAL frame")?;
            let payload =
                redact_replayed_payload(B::SIGNAL, &wal_payload, &mut logs_v2_stamp_scratch)
                    .with_context(|| format!("WAL replay: redact {} batch", B::SIGNAL))?;
            // Match live ingest semantics: wire dictionaries and descriptor IDs
            // are batch-local, and a failed decode must not leave a partial
            // prefix in the shared recovery builder.
            let n = match (decode)(&payload, &mut scratch) {
                Ok(n) => n,
                Err(error) => {
                    // Decoders may call begin_batch or append a valid prefix before
                    // rejecting a later record. Never let that partial schema/state
                    // bleed into a following frame if a caller inspects this error.
                    scratch.reset();
                    return Err(error)
                        .with_context(|| format!("WAL replay: decode {} batch", B::SIGNAL));
                }
            };

            // A block may contain only one physical content schema. Flush the
            // preceding schema synchronously before merging this frame. In
            // particular, hash the frame only after this boundary: the
            // deterministic UUID of the preceding recovery block must not
            // depend on the first frame of the next schema.
            if !builder.is_empty()
                && !scratch.is_empty()
                && builder.content_schema_key() != scratch.content_schema_key()
            {
                upload_replay_block(
                    &mut builder,
                    writer_uuid,
                    cfg,
                    store.as_ref(),
                    catalog.as_ref(),
                    event_sink.as_ref(),
                    None,
                    shard_index,
                    recovery_block_uuid(
                        writer_uuid,
                        B::SIGNAL,
                        shard_index,
                        &recovery_hash.clone().finalize(),
                    ),
                )
                .await?;
                replayed_blocks += 1;
            }

            builder.merge(&mut scratch);
            replayed_records += n as u64;
            replayed_frames += 1;
            recovery_hash.update((payload.len() as u64).to_be_bytes());
            recovery_hash.update(&payload);

            // Recovery used to accumulate every surviving WAL frame in one
            // builder, bypassing the normal block thresholds and OOMing before
            // the listener could start. Upload recovery blocks synchronously;
            // old WAL segments are retained until every block succeeds.
            if builder.should_close() {
                upload_replay_block(
                    &mut builder,
                    writer_uuid,
                    cfg,
                    store.as_ref(),
                    catalog.as_ref(),
                    event_sink.as_ref(),
                    None,
                    shard_index,
                    recovery_block_uuid(
                        writer_uuid,
                        B::SIGNAL,
                        shard_index,
                        &recovery_hash.clone().finalize(),
                    ),
                )
                .await?;
                replayed_blocks += 1;
            }
        }
        if !builder.is_empty() {
            upload_replay_block(
                &mut builder,
                writer_uuid,
                cfg,
                store.as_ref(),
                catalog.as_ref(),
                event_sink.as_ref(),
                replay_high,
                shard_index,
                recovery_block_uuid(
                    writer_uuid,
                    B::SIGNAL,
                    shard_index,
                    &recovery_hash.clone().finalize(),
                ),
            )
            .await?;
            replayed_blocks += 1;
        }
        if let Some(high) = replay_high {
            let dir = wal.prepare_release(high)?;
            Wal::release_segments(&dir, SegmentId(0), high)
                .await
                .context("releasing successfully replayed WAL segments")?;
            if let Some(cat) = catalog.as_ref() {
                if let Err(error) = cat
                    .lock()
                    .expect("catalog mutex poisoned")
                    .advance_watermark(writer_uuid, B::SIGNAL, shard_index, high.0)
                {
                    // The durable recovery blocks and their source WAL release
                    // already committed. A rebuildable cache failure here must
                    // not turn into a permanent restart loop.
                    warn!(
                        signal = B::SIGNAL,
                        shard = shard_index,
                        segment = high.0,
                        %error,
                        "failed to cache WAL recovery watermark; later catalog convergence will repair it"
                    );
                }
            }
        }
        if replayed_records > 0 {
            info!(
                signal = B::SIGNAL,
                replayed_records,
                replayed_frames,
                replayed_blocks,
                "WAL replay complete; recovery blocks uploaded"
            );
        }
        let next_live_segment = wal.current_segment().0;

        Ok(Self {
            wal: Arc::new(Mutex::new(wal)),
            builder,
            store,
            catalog,
            writer_uuid,
            cfg,
            decode,
            logs_v2_stamp_scratch: scry_proto::LogsV2StampScratch::default(),
            in_flight: JoinSet::new(),
            upload_sem: Arc::new(Semaphore::new(MAX_INFLIGHT_UPLOADS)),
            upload_stats: None,
            adaptive_compression: false,
            event_sink,
            block_started_at: None,
            shard_index,
            block_low_seg: next_live_segment,
        })
    }

    /// Set this pipeline's ingest shard index, stamped into every block's
    /// `wal_shard` meta (D-054). Builder-style so `open`/`open_with_config`
    /// keep their signatures; [`ShardedPipeline`] calls it per shard, and a
    /// standalone pipeline keeps the `0` default.
    pub fn with_shard_index(mut self, shard: u32) -> Self {
        self.shard_index = shard;
        self
    }

    /// This pipeline's ingest shard index. The logs decode path reads it in
    /// phase 2 to stamp the WAL segment tag's shard onto the live ring
    /// records before pushing them (D-054).
    pub fn shard_index(&self) -> u32 {
        self.shard_index
    }

    /// This pipeline's writer UUID — the WAL-instance discriminator that,
    /// with signal + shard, keys the dedup high-water. Read by the live ring
    /// feed / live-query endpoint.
    pub fn writer_uuid(&self) -> Uuid {
        self.writer_uuid
    }

    /// Attach live upload gauges for the stats endpoint. Builder-style
    /// so `open` keeps its signature and call sites that don't observe
    /// uploads stay unchanged.
    pub fn with_upload_stats(mut self, stats: Arc<UploadStats>) -> Self {
        self.upload_stats = Some(stats);
        self
    }

    /// Replace this pipeline's private upload semaphore with a shared
    /// one. All signals in a process should pass the *same* `Arc`, sized
    /// to the host's physical core count, so the concurrent encode+upload
    /// cap is a single global pool rather than one pool per signal —
    /// encode is CPU-bound, and CPU is a shared resource. Builder-style
    /// so `open` keeps its signature and tests that don't share a pool
    /// stay on the [`MAX_INFLIGHT_UPLOADS`] default.
    pub fn with_upload_sem(mut self, sem: Arc<Semaphore>) -> Self {
        self.upload_sem = sem;
        self
    }

    /// Enable adaptive per-block compression (`--compression auto`).
    /// Builder-style so `open` keeps its signature; off by default, so the
    /// static-level path is byte-for-byte unchanged.
    pub fn with_adaptive_compression(mut self, on: bool) -> Self {
        self.adaptive_compression = on;
        self
    }

    /// Choose the ZSTD level for the block about to be encoded, from the
    /// live load picture. Called from [`Pipeline::spawn_upload`] *after*
    /// the upload permit has been acquired, so `available_permits() == 0`
    /// means this block took the last slot — the upload pool is full and
    /// the bucket is the bottleneck. See [`decide_adaptive_level`].
    fn adaptive_level(&self) -> i32 {
        let upload_saturated = self.upload_sem.available_permits() == 0;
        let load_per_core =
            crate::stats::load_avg_1m().map(|load1| load1 / physical_cores() as f64);
        decide_adaptive_level(upload_saturated, load_per_core)
    }

    /// Append a single batch payload (already zstd-decoded; the
    /// binschema-encoded form is what hits the WAL). On replay we
    /// decode the same bytes back into records, so this is the unit
    /// of crash-recovery atomicity. Auto-spawns a background upload
    /// task if the builder hits its close threshold.
    /// A fresh, empty scratch builder for a connection to decode a batch
    /// into *without holding the pipeline lock*. Same writer + config as
    /// the shared builder. See [`Pipeline::ingest_decoded`] and the
    /// module docs for the decode-out-of-lock ingest path.
    pub fn new_scratch(&self) -> B {
        B::new(self.writer_uuid, self.cfg)
    }

    /// This signal's decode function pointer (`Copy`), so a connection
    /// can decode straight into its scratch builder without re-deriving
    /// the decoder choice. Grab it once per connection alongside
    /// [`Pipeline::new_scratch`].
    pub fn decode_fn(&self) -> DecodeFn<B> {
        self.decode
    }

    /// Commit a batch that the caller already decoded into `scratch`
    /// (lock-free). `payload` **must already be validated and redacted**, and
    /// `scratch` must have been decoded from those exact bytes. This internal
    /// seam intentionally does not redact again because production callers
    /// decode outside the pipeline lock. WAL-first, exactly like
    /// [`Pipeline::ingest`]: append the transformed payload, then merge the
    /// matching scratch builder's columns into the shared builder. Auto-spawns
    /// a background upload if the merge tips the builder past its close
    /// threshold.
    ///
    /// On WAL-append failure we return the error *before* merging, so the
    /// shared builder is untouched and the agent's retry re-decodes the
    /// batch cleanly. The caller is responsible for `reset`-ing `scratch`
    /// on any error so the connection's next batch decodes into a clean
    /// buffer. (A successful merge already leaves `scratch` empty.)
    ///
    /// Returns the [`SegmentId`] the batch's frame was appended to — the
    /// per-shard WAL segment tag the D-054 live path stamps onto the ring
    /// records it collected during decode, so the merged history+live query
    /// can dedup them against the catalog high-water (`kept iff seg > H`).
    /// The record count for the ack comes from the decode the caller already
    /// performed, so this returns the segment rather than a count.
    pub(crate) async fn ingest_decoded(
        &mut self,
        payload: &[u8],
        scratch: &mut B,
    ) -> Result<SegmentId> {
        // Seal the existing block before the new frame enters its WAL range if
        // decode selected a different physical schema. Both builders must be
        // non-empty: fixed-schema builders use the default `None` key and an
        // empty/no-op batch cannot create a boundary.
        if !self.builder.is_empty()
            && !scratch.is_empty()
            && self.builder.content_schema_key() != scratch.content_schema_key()
        {
            self.spawn_upload().await?;
        }

        // Order matters: WAL first, builder second — same invariant as
        // `ingest`. If the WAL append fails we never merge the scratch
        // records into the shared builder; the agent sees the BatchAck
        // failure and retries, and the caller resets the scratch.
        //
        // Capture the segment the frame lands in *before* the append: an
        // append that tips the segment past its cap rotates internally
        // *after* writing the frame, so the frame is in the pre-append
        // current segment, not `current_segment()` afterwards. Same lock
        // acquisition so no other holder can rotate between the two.
        let seg = {
            let mut wal = self.wal.lock().await;
            let seg = wal.current_segment();
            wal.append(payload).await.context("WAL append")?;
            seg
        };

        self.builder.merge(scratch);
        self.mark_block_started();

        if self.builder.should_close() {
            // The batch is already durable in the WAL and merged into the open
            // block; failing the upload/rotate trigger here must not reject an
            // already-committed batch (the next batch, age flusher, or shutdown
            // flush will retry rotation).
            if let Err(e) = self.spawn_upload().await {
                tracing::warn!(
                    signal = B::SIGNAL,
                    error = %e,
                    "post-commit block rotation failed; records remain safe in WAL"
                );
            }
        }
        // Reap any finished upload tasks so the JoinSet doesn't grow
        // unbounded. Non-blocking.
        self.reap_finished();
        Ok(seg)
    }

    pub async fn ingest(&mut self, payload: &[u8]) -> Result<u64> {
        let received_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .context("system clock is before UNIX epoch")?
            .as_nanos()
            .try_into()
            .context("server receipt timestamp exceeds u64")?;
        self.ingest_at(payload, received_ns).await
    }

    /// Direct ingest with an explicit server receipt timestamp. Logs-v2
    /// producer-v1 bytes are stamped and redacted before decode and the exact
    /// transformed bytes are committed to WAL. The timestamp is ignored for
    /// other signals and legacy logs.
    pub async fn ingest_at(&mut self, payload: &[u8], received_ns: u64) -> Result<u64> {
        let is_logs_v2 = B::SIGNAL == "logs"
            && payload
                .get(..4)
                .and_then(|bytes| bytes.try_into().ok())
                .map(u32::from_be_bytes)
                == Some(scry_proto::constants::LOGS_BATCH_V2_MAGIC);
        let transformed = if is_logs_v2 {
            // The stamping API intentionally retains its output in reusable
            // scratch. Direct ingest must own the bytes across async pipeline
            // commits; production's decode-out-of-lock handler borrows the
            // per-connection output without this copy.
            scry_proto::redact_and_stamp_logs_v2(
                payload,
                received_ns,
                scry_proto::LogsV2DecodeLimits::default(),
                &mut self.logs_v2_stamp_scratch,
            )
            .context("stamping logs-v2 payload")?
            .to_vec()
        } else {
            redact_replayed_payload(B::SIGNAL, payload, &mut self.logs_v2_stamp_scratch)?
                .into_owned()
        };
        let mut scratch = B::new(self.writer_uuid, self.cfg);
        let n = (self.decode)(&transformed, &mut scratch)? as u64;

        // Commit only after complete transformation and decode.
        if !self.builder.is_empty()
            && !scratch.is_empty()
            && self.builder.content_schema_key() != scratch.content_schema_key()
        {
            self.spawn_upload().await?;
        }
        {
            let mut wal = self.wal.lock().await;
            wal.append(&transformed).await.context("WAL append")?;
        }
        self.builder.merge(&mut scratch);
        self.mark_block_started();
        if self.builder.should_close() {
            if let Err(e) = self.spawn_upload().await {
                tracing::warn!(
                    signal = B::SIGNAL,
                    error = %e,
                    "post-commit block rotation failed; records remain safe in WAL"
                );
            }
        }
        self.reap_finished();
        Ok(n)
    }

    /// Rotate the WAL, swap in a fresh builder, and hand the full one
    /// to a background task for upload. The synchronous portion (WAL
    /// rotate + builder swap) is fast; the slow parquet encode + S3
    /// PUT runs entirely in the spawned task with the pipeline mutex
    /// released as soon as the caller returns from `ingest`.
    async fn spawn_upload(&mut self) -> Result<()> {
        if self.builder.is_empty() {
            return Ok(());
        }

        // ── Backpressure point ──────────────────────────────────────
        // Acquire an upload permit *before* draining the builder, while
        // our caller still holds the pipeline mutex. If
        // MAX_INFLIGHT_UPLOADS uploads are already running we await
        // right here — and because the caller holds the pipeline mutex
        // across this await, every other connection's `ingest()` for
        // this signal blocks behind it too. A saturated bucket
        // therefore *stalls ingest* (which propagates back to agents as
        // delayed BatchAcks) instead of letting finished builders pile
        // up unbounded in RAM. The owned permit moves into the spawned
        // task and is released when the upload completes, freeing the
        // slot for the next block.
        //
        // We acquire before touching the WAL lock, so a blocked
        // acquisition never holds the WAL lock — the in-flight upload
        // that will free a permit needs that lock for `mark_uploaded`,
        // so holding it here would deadlock.
        let permit = match self.upload_sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                let wait_start = Instant::now();
                if let Some(s) = self.upload_stats.as_ref() {
                    s.begin_wait();
                }
                let p = self
                    .upload_sem
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("upload semaphore is never closed");
                if let Some(s) = self.upload_stats.as_ref() {
                    s.end_wait(wait_start.elapsed().as_nanos() as u64);
                }
                p
            }
        };

        // Rotate the WAL *before* we drain the builder. Everything we
        // are about to upload is contained in (current segment & all
        // earlier sealed-but-not-uploaded segments). After rotation,
        // any subsequent appends go into a fresh segment that does
        // not participate in this block.
        let sealed = self
            .wal
            .lock()
            .await
            .rotate()
            .await
            .context("WAL rotate on spawn_upload")?;

        // The block about to upload owns exactly [block_low_seg, sealed];
        // everything appended from here lands in the fresh segment and
        // belongs to the *next* block. Advancing the low bound now (rather
        // than in the upload task) keeps the ranges of concurrent uploads
        // disjoint, which is what stops a later success from unlinking an
        // earlier failure's segments.
        let low_seg = SegmentId(self.block_low_seg);
        self.block_low_seg = sealed.0 + 1;

        let new_builder = B::new(self.writer_uuid, self.cfg);
        let mut old_builder = std::mem::replace(&mut self.builder, new_builder);
        // The fresh builder is empty: the next record starts a new block.
        self.block_started_at = None;

        // Adaptive compression: decide *this* block's ZSTD level from the
        // current load now that we hold a permit and know the upload pool's
        // occupancy. The encode reads the level lazily, so overriding it
        // here (before the builder moves into the upload task) is what makes
        // the level reflect close-time load rather than open-time config.
        if self.adaptive_compression {
            old_builder.set_compression_level(self.adaptive_level());
        }

        // D-054 dedup watermark: the block we're about to encode durably
        // contains every record up to and including the segment `rotate()`
        // just sealed, for this shard's WAL. Stamp both into the meta so the
        // catalog can advance `H(writer, signal, shard)` on insert — the
        // exact seam the merged history+live query dedups against. Same
        // close-time-override idiom as `set_compression_level`.
        old_builder.set_wal_seg_max(sealed.0);
        old_builder.set_wal_shard(self.shard_index);

        let store = self.store.clone();
        let wal = self.wal.clone();
        let catalog = self.catalog.clone();
        let stats = self.upload_stats.clone();
        let event_sink = self.event_sink.clone();
        if let Some(s) = stats.as_ref() {
            s.start_inflight();
        }
        self.in_flight.spawn(async move {
            // Hold the permit for the upload's lifetime; dropping it
            // when the task ends frees a slot for the next block.
            let _permit = permit;
            run_upload::<B>(
                old_builder,
                low_seg,
                sealed,
                store,
                wal,
                catalog,
                stats.as_ref(),
                event_sink.as_ref(),
            )
            .await;
            if let Some(s) = stats.as_ref() {
                s.finish_inflight();
            }
        });
        Ok(())
    }

    /// Reap completed upload tasks from the JoinSet. Non-blocking;
    /// only drains tasks that have already finished. Errors are logged
    /// (the panic / join error itself; per-upload errors are already
    /// logged inside `run_upload` before the task ends).
    fn reap_finished(&mut self) {
        while let Some(joined) = self.in_flight.try_join_next() {
            if let Err(e) = joined {
                warn!(error = %e, "upload task join error");
            }
        }
    }

    /// Stamp the open block's start time on the empty→non-empty
    /// transition. Idempotent while a block stays open (only the first
    /// record after a fresh builder sets it); cleared by `spawn_upload`.
    fn mark_block_started(&mut self) {
        if self.block_started_at.is_none() && !self.builder.is_empty() {
            self.block_started_at = Some(Instant::now());
        }
    }

    /// Seal + upload the open block if it has been accumulating for at
    /// least `max_age`, regardless of size. This is what makes a
    /// low-volume or idle signal queryable: without it a block only
    /// closes on the size-based `should_close` threshold (1M rows / 128
    /// MiB), so a trickle of data never seals and never lands in the
    /// bucket. Returns `true` if a block was sealed. Empty builders and
    /// not-yet-aged blocks are no-ops. Called on an interval by the
    /// server's per-signal flush ticker while holding the shard lock.
    pub async fn flush_if_aged(&mut self, max_age: Duration) -> Result<bool> {
        if self.builder.is_empty() {
            return Ok(false);
        }
        // `None` while non-empty shouldn't happen (the ingest paths and
        // replay both stamp it), but treat it as "seal now" rather than
        // leaking the block forever.
        let aged = self
            .block_started_at
            .map(|t| t.elapsed() >= max_age)
            .unwrap_or(true);
        if !aged {
            return Ok(false);
        }
        self.spawn_upload().await?;
        self.reap_finished();
        Ok(true)
    }

    /// Drain everything: rotate any remaining records into a final
    /// upload task and await all in-flight tasks. Called on graceful
    /// shutdown so we don't leave records sitting in the active block
    /// — the WAL still has them for replay, but the bucket is the
    /// source of truth so we'd rather close cleanly.
    pub async fn flush(&mut self) -> Result<()> {
        if !self.builder.is_empty() {
            self.spawn_upload().await?;
        }
        let mut errors = 0u64;
        while let Some(joined) = self.in_flight.join_next().await {
            if let Err(e) = joined {
                warn!(error = %e, "upload task join error during flush");
                errors += 1;
            }
        }
        if errors > 0 {
            anyhow::bail!("{errors} upload task(s) failed during flush");
        }
        Ok(())
    }
}

/// `INGEST_SHARDS` independent [`Pipeline`] instances for one signal.
///
/// Each connection is pinned to a single shard (chosen by its session
/// id — see [`ShardedPipeline::shard_for`]), so all of a connection's
/// batches for the signal funnel through one shard's `(WAL + builder +
/// mutex)` — preserving per-connection WAL ordering and replay — while
/// *different* connections land on different shards. That turns the
/// single per-signal ingest mutex (the measured throughput wall) into N
/// independent locks, each seeing only `connections / N`-way contention.
///
/// Shards are fully independent on the durability side: each owns a
/// distinct WAL subtree (`<wal_dir>/shard-NN/<signal>/`) so segment
/// files never collide and replay is per-shard. They *share* the object
/// store, the catalog, the writer identity, and — crucially — the global
/// upload semaphore, so the total number of concurrent encode+PUT tasks
/// across every shard and every signal stays bounded by the host's core
/// count (encode is CPU-bound; CPU is the shared resource).
///
/// Cheap to clone (one `Arc` bump): the accept loop clones it per
/// connection.
pub struct ShardedPipeline<B: BlockBuilder> {
    shards: Arc<Vec<Arc<Mutex<Pipeline<B>>>>>,
}

impl<B: BlockBuilder> Clone for ShardedPipeline<B> {
    fn clone(&self) -> Self {
        Self {
            shards: self.shards.clone(),
        }
    }
}

impl<B: BlockBuilder> ShardedPipeline<B> {
    /// Open `n` independent pipeline shards for one signal with the
    /// default [`BlockBuilderConfig`]. Mirrors [`Pipeline::open`]; see
    /// [`ShardedPipeline::open_with_config`] for the details and to force
    /// a non-default block size (tests).
    #[allow(clippy::too_many_arguments)]
    pub async fn open(
        n: usize,
        wal_dir: PathBuf,
        store: Arc<dyn ObjectStore>,
        catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
        writer_uuid: Uuid,
        decode: DecodeFn<B>,
        upload_sem: Arc<Semaphore>,
        upload_stats: Option<Arc<UploadStats>>,
    ) -> Result<Self> {
        Self::open_with_config(
            n,
            wal_dir,
            store,
            catalog,
            writer_uuid,
            decode,
            BlockBuilderConfig::default(),
            upload_sem,
            upload_stats,
            false,
            None,
        )
        .await
    }

    /// Open `n` independent pipeline shards for one signal. Each shard
    /// `k` opens its WAL under `<wal_dir>/shard-<k>/` (so the usual
    /// `<…>/<signal>/` subdir lands at `<wal_dir>/shard-<k>/<signal>/`
    /// and never collides with a sibling shard), replaying any leftover
    /// records from its own subtree. All shards share `store`, `catalog`,
    /// `writer_uuid`, the global `upload_sem`, and — when observed — the
    /// per-signal `upload_stats` gauge (so the stats endpoint sees the
    /// signal's totals aggregated across shards). `adaptive_compression`
    /// (from `--compression auto`) is applied to every shard so each picks
    /// its closing block's ZSTD level from live load.
    ///
    /// `event_sink` (multi-instance convergence) receives a
    /// [`BlockEvent::Created`] for every block any shard uploads — including
    /// the WAL-recovery blocks uploaded while this call replays, which is
    /// why it is a constructor argument rather than something attached once
    /// the shards are open. `None` for single-instance.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_with_config(
        n: usize,
        wal_dir: PathBuf,
        store: Arc<dyn ObjectStore>,
        catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
        writer_uuid: Uuid,
        decode: DecodeFn<B>,
        cfg: BlockBuilderConfig,
        upload_sem: Arc<Semaphore>,
        upload_stats: Option<Arc<UploadStats>>,
        adaptive_compression: bool,
        event_sink: Option<Arc<dyn BlockEventSink>>,
    ) -> Result<Self> {
        assert!(n >= 1, "ShardedPipeline needs at least one shard");
        let mut shards = Vec::with_capacity(n);
        for k in 0..n {
            let shard_wal = wal_dir.join(format!("shard-{k:02}"));
            let mut pipe = Pipeline::<B>::open_with_config_and_shard(
                shard_wal,
                store.clone(),
                catalog.clone(),
                writer_uuid,
                decode,
                cfg,
                k as u32,
                event_sink.clone(),
            )
            .await
            .with_context(|| format!("opening {} shard {k}", B::SIGNAL))?
            .with_upload_sem(upload_sem.clone())
            .with_adaptive_compression(adaptive_compression);
            if let Some(s) = upload_stats.as_ref() {
                pipe = pipe.with_upload_stats(s.clone());
            }
            shards.push(Arc::new(Mutex::new(pipe)));
        }
        Ok(Self {
            shards: Arc::new(shards),
        })
    }

    /// The shard a connection's batches for this signal go to. Pinned by
    /// session id so a connection always hits the same shard (stable WAL
    /// ordering); modulo `N` spreads connections evenly across shards.
    pub fn shard_for(&self, session_id: u64) -> &Arc<Mutex<Pipeline<B>>> {
        &self.shards[session_id as usize % self.shards.len()]
    }

    /// All shards, for lifecycle operations that must touch every one
    /// (e.g. the final `flush` on shutdown).
    pub fn shards(&self) -> &[Arc<Mutex<Pipeline<B>>>] {
        &self.shards
    }
}

fn recovery_block_uuid(writer: Uuid, signal: &str, shard: u32, prefix_digest: &[u8]) -> Uuid {
    use sha2::{Digest, Sha256};

    // Stable for identical replayed content, but generation-specific even when
    // WAL segment numbering resets after an old active file is removed.
    let mut hash = Sha256::new();
    hash.update(b"scry-wal-recovery-v2\0");
    hash.update(writer.as_bytes());
    hash.update(signal.as_bytes());
    hash.update(shard.to_be_bytes());
    hash.update(prefix_digest);
    let digest = hash.finalize();
    let mut bytes: [u8; 16] = digest[..16].try_into().expect("SHA-256 has 32 bytes");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Persist one bounded block built during startup replay. Old WAL segments are
/// deliberately released only after the complete replay succeeds; a later
/// decode/upload failure therefore leaves the full source backlog available for
/// the next restart. As with a crash between a normal block PUT and WAL release,
/// retrying may create duplicate blocks, preferring at-least-once recovery over
/// acknowledged data loss.
#[allow(clippy::too_many_arguments)]
async fn upload_replay_block<B: BlockBuilder>(
    builder: &mut B,
    writer_uuid: Uuid,
    cfg: BlockBuilderConfig,
    store: &dyn ObjectStore,
    catalog: Option<&Arc<std::sync::Mutex<Catalog>>>,
    event_sink: Option<&Arc<dyn BlockEventSink>>,
    replay_high: Option<SegmentId>,
    shard_index: u32,
    block_uuid: Uuid,
) -> Result<()> {
    let mut recovery = std::mem::replace(builder, B::new(writer_uuid, cfg));
    recovery.set_block_uuid(block_uuid);
    if let Some(high) = replay_high {
        recovery.set_wal_seg_max(high.0);
        recovery.set_wal_shard(shard_index);
    }
    let meta = recovery
        .finish_and_upload(store)
        .await
        .with_context(|| format!("WAL replay: upload {} recovery block", B::SIGNAL))?
        .ok_or_else(|| anyhow::anyhow!("WAL replay: non-empty builder produced no block"))?;
    if let Some(cat) = catalog {
        if let Err(error) = cat
            .lock()
            .expect("catalog mutex poisoned")
            .insert_block(&meta)
        {
            // Match normal uploads: the bucket is authoritative and catalog
            // convergence can recover this row. Keeping the WAL because only
            // this rebuildable cache failed would duplicate the durable block
            // on every restart.
            warn!(
                signal = B::SIGNAL,
                block_uuid = %meta.uuid,
                %error,
                "catalog insert failed for WAL recovery block; bucket has the data"
            );
        }
    }
    // Announce it exactly as a live upload is announced. Peers cannot count on
    // the incremental poll here: the recovery UUID is a content hash, not a
    // UUIDv7, so it sorts at random against the look-back window.
    if let Some(sink) = event_sink {
        sink.emit(BlockEvent::Created { meta });
    }
    Ok(())
}

/// The body of an upload task: encode + PUT, then catch up the WAL and
/// catalog. Per-step errors are logged here; the task itself never
/// returns an error (so a single failed block doesn't poison the
/// JoinSet), but a failed upload leaves the sealed WAL segment in
/// place for the next process start to replay.
#[allow(clippy::too_many_arguments)]
async fn run_upload<B: BlockBuilder>(
    builder: B,
    low_seg: SegmentId,
    sealed: SegmentId,
    store: Arc<dyn ObjectStore>,
    wal: Arc<Mutex<Wal>>,
    catalog: Option<Arc<std::sync::Mutex<Catalog>>>,
    stats: Option<&Arc<UploadStats>>,
    event_sink: Option<&Arc<dyn BlockEventSink>>,
) {
    let upload_start = Instant::now();
    let upload_result = builder.finish_and_upload(store.as_ref()).await;
    let upload_nanos = upload_start.elapsed().as_nanos() as u64;
    match upload_result {
        Ok(Some(meta)) => {
            if let Some(s) = stats {
                s.record_success(meta.byte_size, upload_nanos);
            }
            // WAL release: the segments in [low_seg, sealed] are exactly
            // what this block durably contains, so only they are safe to
            // delete. Concurrently-uploading blocks own disjoint ranges —
            // a cumulative release here would unlink the segments of an
            // earlier block whose upload failed, destroying acked records
            // that exist nowhere else.
            //
            // We hold the WAL lock only to validate + snapshot the signal
            // dir (a comparison + a PathBuf clone, microseconds), then
            // drop it and do the slow part — the directory scan and the
            // unlinks — with *no* lock held. The foreground ingest path
            // takes the WAL lock under the pipeline mutex on every batch,
            // so unlinking under the lock would periodically stall all
            // ingest for this signal.
            let release = wal.lock().await.prepare_release(sealed);
            match release {
                Ok(dir) => {
                    if let Err(e) = Wal::release_segments(&dir, low_seg, sealed).await {
                        warn!(
                            signal = B::SIGNAL,
                            low_seq = low_seg.0,
                            sealed_seq = sealed.0,
                            error = %e,
                            "WAL release_segments after block upload"
                        );
                    }
                }
                Err(e) => warn!(
                    signal = B::SIGNAL,
                    low_seq = low_seg.0,
                    sealed_seq = sealed.0,
                    error = %e,
                    "WAL prepare_release after block upload"
                ),
            }
            // Catalog update is best-effort by design: the bucket is
            // the source of truth, and reconcile_from_bucket can
            // always re-derive a missing row. We don't want a
            // transient sqlite hiccup to fail the ingest path.
            if let Some(cat) = catalog.as_ref() {
                match cat
                    .lock()
                    .expect("catalog mutex poisoned")
                    .insert_block(&meta)
                {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::debug!(block_uuid = %meta.uuid, "catalog row already present");
                    }
                    Err(e) => {
                        warn!(
                            signal = B::SIGNAL,
                            block_uuid = %meta.uuid,
                            error = %e,
                            "catalog insert failed; bucket has the data — recover via scry-list --reconcile"
                        );
                    }
                }
            }
            // Multi-instance convergence: announce the new block so peers
            // insert it into their catalogs without waiting for a poll / full
            // walk. Emitted on every successful upload regardless of the local
            // catalog insert result — the bucket has the data and peers need
            // to know. `emit` is non-blocking and never fails at the call
            // site (drop-on-full); polling backstops a dropped publish. No-op
            // when no sink is attached (single-instance).
            if let Some(sink) = event_sink {
                sink.emit(BlockEvent::Created { meta: meta.clone() });
            }
            info!(
                signal = B::SIGNAL,
                block_uuid = %meta.uuid,
                row_count = meta.row_count,
                byte_size = meta.byte_size,
                "block uploaded; WAL segments [{}, {}] released",
                low_seg.0,
                sealed.0,
            );
        }
        Ok(None) => {
            // Builder was empty — vanishingly unlikely since
            // spawn_upload checks above, but possible if someone
            // called flush() under tight races. Leave this block's WAL
            // range in place; replay will pick it up next time.
            warn!(
                signal = B::SIGNAL,
                low_seq = low_seg.0,
                sealed_seq = sealed.0,
                "upload produced no block; WAL segments retained for replay"
            );
        }
        Err(e) => {
            if let Some(s) = stats {
                s.record_failure();
            }
            // The upload failed even after the object store retries
            // inside `finish_and_upload`. This block's records were
            // already drained out of the live builder, so nothing in
            // this process will re-upload them: recovery is the WAL
            // replay on next start. What makes that sound is that we do
            // *not* release [low_seg, sealed] here, and no other block's
            // release covers that range. We don't propagate the error
            // from the task — failing the task would be invisible
            // because the JoinSet entry just records a returned unit.
            // Logging here is the recovery signal.
            warn!(
                signal = B::SIGNAL,
                low_seq = low_seg.0,
                sealed_seq = sealed.0,
                error = ?e,
                "block upload failed; WAL segments retained for replay on next start"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use futures::{stream::BoxStream, StreamExt};
    use object_store::{
        memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult,
        MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
        PutPayload, PutResult, RenameOptions, Result as OsResult,
    };
    use scry_block::{
        BlockBuilderConfig, BlockMeta, DummyBlockBuilder, LogsBlockBuilder, MetricsBlockBuilder,
    };
    use scry_proto::generated::{
        IntegerValueV2Input, LabelPair, LogEntry, LogStream, LogsBatch, MetricDescriptorV2,
        MetricNumberV2, MetricPointV2, MetricPointV2Value, MetricsBatchV2, ScalarPointV2Input,
    };
    use scry_proto::{
        encode_logs_batch_v2_into, LogRecordInput as LogsV2LogRecordInput, LogsV2AnyValueInput,
        LogsV2KeyValueInput,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    fn logs_v1_batch(secret: &str, safe: &str) -> Vec<u8> {
        LogsBatch {
            streams: vec![LogStream {
                fingerprint: 7,
                labels: vec![LabelPair {
                    key: "service".into(),
                    value: safe.into(),
                }],
                entries: vec![LogEntry {
                    ts_unix_nano: 9,
                    severity: 4,
                    body: "stable body".into(),
                    attributes: vec![
                        LabelPair {
                            key: "authorization".into(),
                            value: secret.into(),
                        },
                        LabelPair {
                            key: "safe".into(),
                            value: safe.into(),
                        },
                    ],
                }],
            }],
        }
        .encode()
        .unwrap()
    }

    fn decode_logs_without_replay_secret(
        payload: &[u8],
        builder: &mut LogsBlockBuilder,
    ) -> anyhow::Result<usize> {
        anyhow::ensure!(
            !payload
                .windows(b"replay-secret".len())
                .any(|bytes| bytes == b"replay-secret"),
            "replay decoder observed sensitive bytes"
        );
        anyhow::ensure!(
            payload
                .windows(b"safe-stability-marker".len())
                .any(|bytes| bytes == b"safe-stability-marker"),
            "replay changed an unaffected value"
        );
        crate::decode::logs(payload, builder)
    }

    fn logs_v2_batch(secret: &str, safe: &str) -> Vec<u8> {
        let attrs = [
            LogsV2KeyValueInput {
                key: "password",
                value: LogsV2AnyValueInput::String(secret),
            },
            LogsV2KeyValueInput {
                key: "safe",
                value: LogsV2AnyValueInput::String(safe),
            },
        ];
        let record = LogsV2LogRecordInput {
            resource_schema_url: "",
            resource_dropped_attributes_count: 0,
            resource_attributes: &[],
            scope: None,
            scope_schema_url: "",
            time_unix_nano: 3,
            observed_time_unix_nano: 4,
            severity: 5,
            severity_text: "info",
            event_name: "event",
            body: LogsV2AnyValueInput::String("stable body"),
            dropped_attributes_count: 0,
            attributes: &attrs,
            trace_flags: 0,
            trace_id: None,
            span_id: None,
        };
        let mut encoded = Vec::new();
        encode_logs_batch_v2_into(
            &[record],
            scry_proto::LogsV2DecodeLimits::default(),
            &mut encoded,
        )
        .unwrap();
        encoded
    }

    fn structured_batch(name: &str, ts: u64) -> Vec<u8> {
        MetricsBatchV2 {
            magic: scry_proto::constants::METRICS_BATCH_V2_MAGIC,
            descriptors: vec![MetricDescriptorV2 {
                id: 1,
                name: name.into(),
                description: String::new(),
                unit: "1".into(),
                metric_kind: 2,
                temporality: 0,
                monotonic: 0,
                resource_attrs: vec![],
                scope_name: String::new(),
                scope_version: String::new(),
                scope_attrs: vec![],
            }],
            points: vec![MetricPointV2 {
                value: MetricPointV2Value::ScalarPointV2(
                    ScalarPointV2Input {
                        descriptor_id: 1,
                        start_unix_nano: 0,
                        ts_unix_nano: ts,
                        flags: 0,
                        attributes: vec![],
                        exemplars: vec![],
                        number: MetricNumberV2 {
                            value: scry_proto::generated::MetricNumberV2Value::IntegerValueV2(
                                IntegerValueV2Input { value: 1 }.into(),
                            ),
                        },
                    }
                    .into(),
                ),
            }],
        }
        .encode()
        .unwrap()
    }

    #[tokio::test]
    async fn direct_ingest_writes_exact_redacted_logs_v1_bytes_to_wal() {
        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut pipeline = Pipeline::<LogsBlockBuilder>::open(
            tmp.path().to_path_buf(),
            store,
            None,
            Uuid::now_v7(),
            crate::decode::logs,
        )
        .await
        .unwrap();
        let input = logs_v1_batch("direct-secret", "unchanged-value");
        let expected = scry_proto::redaction::redact_logs_v1(&input)
            .unwrap()
            .into_owned();

        assert_eq!(pipeline.ingest(&input).await.unwrap(), 1);
        pipeline.wal.lock().await.rotate().await.unwrap();
        let frames = pipeline
            .wal
            .lock()
            .await
            .replay()
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(frames, vec![expected.clone()]);
        assert!(!frames[0]
            .windows(b"direct-secret".len())
            .any(|bytes| bytes == b"direct-secret"));
        let decoded = LogsBatch::decode(&frames[0]).unwrap();
        assert_eq!(
            decoded.streams[0].entries[0].attributes[0].value,
            "[REDACTED]"
        );
        assert_eq!(
            decoded.streams[0].entries[0].attributes[1].value,
            "unchanged-value"
        );
        assert_eq!(decoded.streams[0].entries[0].body, "stable body");
    }

    #[tokio::test]
    async fn direct_ingest_writes_exact_redacted_logs_v2_bytes_to_wal() {
        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut pipeline = Pipeline::<LogsBlockBuilder>::open(
            tmp.path().to_path_buf(),
            store,
            None,
            Uuid::now_v7(),
            crate::decode::logs,
        )
        .await
        .unwrap();
        let input = logs_v2_batch("v2-direct-secret", "v2-unchanged");
        let received_ns = 1_234_567_890;
        let mut stamp_scratch = scry_proto::LogsV2StampScratch::default();
        let expected = scry_proto::redact_and_stamp_logs_v2(
            &input,
            received_ns,
            scry_proto::LogsV2DecodeLimits::default(),
            &mut stamp_scratch,
        )
        .unwrap()
        .to_vec();

        assert_eq!(pipeline.ingest_at(&input, received_ns).await.unwrap(), 1);
        pipeline.wal.lock().await.rotate().await.unwrap();
        let frames = pipeline
            .wal
            .lock()
            .await
            .replay()
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(frames, vec![expected]);
        assert!(!frames[0]
            .windows(b"v2-direct-secret".len())
            .any(|bytes| bytes == b"v2-direct-secret"));
        assert!(frames[0]
            .windows(b"v2-unchanged".len())
            .any(|bytes| bytes == b"v2-unchanged"));
        assert!(frames[0]
            .windows(b"stable body".len())
            .any(|bytes| bytes == b"stable body"));
        struct Receipt(Option<u64>);
        impl scry_proto::LogsV2Appender for Receipt {
            fn record(
                &mut self,
                record: scry_proto::CanonicalLogRecord<'_>,
            ) -> std::result::Result<(), String> {
                self.0 = record.received_time_unix_nano;
                Ok(())
            }
        }
        let mut receipt = Receipt(None);
        scry_proto::decode_logs_batch_v2_into(
            &frames[0],
            scry_proto::LogsV2DecodeLimits::default(),
            &mut receipt,
        )
        .unwrap();
        assert_eq!(receipt.0, Some(received_ns));
    }

    #[tokio::test]
    async fn replay_redacts_logs_before_decode_and_hash_and_preserves_safe_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let sensitive = logs_v1_batch("replay-secret", "safe-stability-marker");
        let already_redacted = scry_proto::redaction::redact_logs_v1(&sensitive)
            .unwrap()
            .into_owned();
        assert!(matches!(
            scry_proto::redaction::redact_logs_v1(&already_redacted).unwrap(),
            Cow::Borrowed(_)
        ));
        let mut wal = Wal::open(WalConfig::new(tmp.path(), "logs")).await.unwrap();
        wal.append(&sensitive).await.unwrap();
        wal.append(&already_redacted).await.unwrap();
        wal.rotate().await.unwrap();
        drop(wal);

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let pipeline = Pipeline::<LogsBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            decode_logs_without_replay_secret,
            BlockBuilderConfig {
                max_rows: 1,
                ..BlockBuilderConfig::default()
            },
        )
        .await
        .unwrap();
        assert!(pipeline.builder.is_empty());
        assert!(store.list(None).count().await >= 2);
        let names = store
            .list(None)
            .filter_map(|entry| async move { entry.ok().map(|meta| meta.location.to_string()) })
            .collect::<Vec<_>>()
            .await;
        assert!(names.iter().all(|name| !name.contains("replay-secret")));
        // Both source frames transform to identical bytes. Hashing transformed
        // bytes therefore produces deterministic equivalent frame prefixes.
        let mut stamp_scratch = scry_proto::LogsV2StampScratch::default();
        let transformed = redact_replayed_payload("logs", &sensitive, &mut stamp_scratch).unwrap();
        assert_eq!(transformed.as_ref(), already_redacted);
        assert!(transformed
            .windows(b"safe-stability-marker".len())
            .any(|bytes| bytes == b"safe-stability-marker"));
    }

    #[test]
    fn recovery_ids_are_retry_stable_and_generation_specific() {
        let writer = Uuid::now_v7();
        let same_a = recovery_block_uuid(writer, "metrics", 2, b"same-prefix");
        let same_b = recovery_block_uuid(writer, "metrics", 2, b"same-prefix");
        assert_eq!(same_a, same_b);
        assert_ne!(
            same_a,
            recovery_block_uuid(writer, "metrics", 2, b"different-generation")
        );
        assert_ne!(
            same_a,
            recovery_block_uuid(writer, "metrics", 3, b"same-prefix")
        );
    }

    #[tokio::test]
    async fn replay_accepts_batch_local_structured_descriptor_ids() {
        let tmp = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(WalConfig::new(tmp.path(), "metrics"))
            .await
            .unwrap();
        wal.append(&structured_batch("requests", 100))
            .await
            .unwrap();
        wal.append(&structured_batch("errors", 200)).await.unwrap();
        wal.rotate().await.unwrap();
        drop(wal);

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let pipeline = Pipeline::<MetricsBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            crate::decode::metrics,
            BlockBuilderConfig {
                max_rows: 1,
                ..BlockBuilderConfig::default()
            },
        )
        .await
        .unwrap();

        assert!(pipeline.builder.is_empty());
        assert_eq!(store.list(None).count().await, 6); // 2 × parquet/postings/meta
        assert_eq!(
            pipeline
                .wal
                .lock()
                .await
                .replay()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .len(),
            0,
            "source WAL is released only after every recovery block uploads"
        );
    }

    /// Captures every emitted event.
    #[derive(Default)]
    struct CapturingSink(std::sync::Mutex<Vec<BlockEvent>>);

    impl BlockEventSink for CapturingSink {
        fn emit(&self, event: BlockEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    #[tokio::test]
    async fn wal_recovery_blocks_are_announced_to_peers() {
        // Recovery blocks are named by a content hash rather than a UUIDv7, so
        // a peer's incremental poll cannot be relied on to find them. Unless
        // the sink sees them, peers learn of them only at the next full walk.
        let tmp = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(WalConfig::new(tmp.path(), "metrics"))
            .await
            .unwrap();
        wal.append(&structured_batch("requests", 100))
            .await
            .unwrap();
        wal.append(&structured_batch("errors", 200)).await.unwrap();
        wal.rotate().await.unwrap();
        drop(wal);

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let sink = Arc::new(CapturingSink::default());
        let pipeline = Pipeline::<MetricsBlockBuilder>::open_with_config_and_shard(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            crate::decode::metrics,
            BlockBuilderConfig {
                max_rows: 1,
                ..BlockBuilderConfig::default()
            },
            0,
            Some(sink.clone()),
        )
        .await
        .unwrap();
        assert!(pipeline.builder.is_empty());

        let mut announced: Vec<Uuid> = sink
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|event| match event {
                BlockEvent::Created { meta } => meta.uuid,
                other => panic!("recovery emits only Created, got {other:?}"),
            })
            .collect();
        announced.sort();
        let mut uploaded: Vec<Uuid> = store
            .list(None)
            .filter_map(|entry| async move {
                let location = entry.ok()?.location;
                let stem = location.as_ref().strip_suffix(".meta.json")?;
                Uuid::parse_str(stem.rsplit_once('/')?.1).ok()
            })
            .collect()
            .await;
        uploaded.sort();
        assert_eq!(uploaded.len(), 2, "two recovery blocks were uploaded");
        assert_eq!(announced, uploaded, "every recovery block is announced");
        assert!(
            announced.iter().all(|uuid| uuid.get_version_num() == 4),
            "recovery blocks carry hash-derived v4-shaped UUIDs"
        );
    }

    /// The adaptive-compression policy, exhaustively. When the upload pool
    /// is full we pick DENSE regardless of CPU (the bucket is the wall).
    /// When the pool has slack the CPU decides: busy → FAST (encode is the
    /// wall, save CPU), comfortable → DENSE (we can afford to compress
    /// hard), and an unreadable load average → DENSE (safe default).
    #[test]
    fn adaptive_level_policy() {
        // Saturated → dense, whatever the load reads (even busy / unknown).
        assert_eq!(decide_adaptive_level(true, None), ADAPTIVE_DENSE_LEVEL);
        assert_eq!(decide_adaptive_level(true, Some(5.0)), ADAPTIVE_DENSE_LEVEL);
        assert_eq!(decide_adaptive_level(true, Some(0.1)), ADAPTIVE_DENSE_LEVEL);

        // Slack + busy CPU → fast. Test right at and above the threshold.
        assert_eq!(
            decide_adaptive_level(false, Some(ADAPTIVE_LOAD_BUSY_PER_CORE)),
            ADAPTIVE_FAST_LEVEL
        );
        assert_eq!(decide_adaptive_level(false, Some(2.0)), ADAPTIVE_FAST_LEVEL);

        // Slack + comfortable CPU → dense.
        assert_eq!(
            decide_adaptive_level(false, Some(ADAPTIVE_LOAD_BUSY_PER_CORE - 0.01)),
            ADAPTIVE_DENSE_LEVEL
        );
        assert_eq!(
            decide_adaptive_level(false, Some(0.0)),
            ADAPTIVE_DENSE_LEVEL
        );

        // Slack + unreadable load → dense (safe default).
        assert_eq!(decide_adaptive_level(false, None), ADAPTIVE_DENSE_LEVEL);
    }

    /// An `ObjectStore` wrapping `InMemory` whose writes block on a
    /// caller-controlled gate. Starting the gate at zero permits makes
    /// every `put` hang until the test calls `add_permits`, which lets
    /// us hold uploads "in flight" indefinitely and observe whether
    /// ingest backpressures. Everything except `put_opts` delegates
    /// straight to `InMemory`.
    struct GateStore {
        inner: InMemory,
        gate: Arc<Semaphore>,
        puts: Arc<AtomicU64>,
    }

    impl GateStore {
        fn new(gate: Arc<Semaphore>) -> Self {
            Self {
                inner: InMemory::new(),
                gate,
                puts: Arc::new(AtomicU64::new(0)),
            }
        }
    }

    impl std::fmt::Display for GateStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GateStore")
        }
    }
    impl std::fmt::Debug for GateStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("GateStore").finish()
        }
    }

    #[async_trait]
    impl ObjectStore for GateStore {
        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> OsResult<PutResult> {
            // Block until the test opens the gate. The permit is
            // released immediately; we only use it as a one-way valve.
            let _g = self.gate.acquire().await.expect("gate semaphore closed");
            self.puts.fetch_add(1, Ordering::Relaxed);
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> OsResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> OsResult<GetResult> {
            self.inner.get_opts(l, o).await
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, OsResult<Path>>,
        ) -> BoxStream<'static, OsResult<Path>> {
            self.inner.delete_stream(l)
        }
        fn list(&self, p: Option<&Path>) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list(p)
        }
        fn list_with_offset(
            &self,
            p: Option<&Path>,
            o: &Path,
        ) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list_with_offset(p, o)
        }
        async fn list_with_delimiter(&self, p: Option<&Path>) -> OsResult<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(&self, f: &Path, t: &Path, o: CopyOptions) -> OsResult<()> {
            self.inner.copy_opts(f, t, o).await
        }
        async fn rename_opts(&self, f: &Path, t: &Path, o: RenameOptions) -> OsResult<()> {
            self.inner.rename_opts(f, t, o).await
        }
    }

    /// Decode stand-in: appends exactly one dummy record per batch so
    /// `max_rows = 1` closes a block on every `ingest`. Ignores the
    /// payload (the WAL stores it; we never replay in this test).
    fn append_one(_payload: &[u8], b: &mut DummyBlockBuilder) -> anyhow::Result<usize> {
        use scry_proto::streaming::DummyAppender;
        b.append_raw(1_000_000_000, b"k", b"v");
        Ok(1)
    }

    /// Test-only schema-switching builder. Production builders remain fixed
    /// schema and inherit `BlockBuilder::content_schema_key() == None`.
    struct SchemaTestBuilder {
        inner: DummyBlockBuilder,
        schema: Option<u64>,
    }

    impl BlockBuilder for SchemaTestBuilder {
        const SIGNAL: &'static str = "schema-test";

        fn new(writer_id: Uuid, cfg: BlockBuilderConfig) -> Self {
            Self {
                inner: DummyBlockBuilder::new(writer_id, cfg),
                schema: None,
            }
        }

        fn is_empty(&self) -> bool {
            self.inner.is_empty()
        }

        fn should_close(&self) -> bool {
            self.inner.should_close()
        }

        fn content_schema_key(&self) -> Option<u64> {
            self.schema
        }

        fn merge(&mut self, other: &mut Self) {
            if self.is_empty() {
                self.schema = other.schema;
            }
            self.inner.merge(&mut other.inner);
            other.schema = None;
        }

        fn reset(&mut self) {
            self.inner.reset();
            self.schema = None;
        }

        fn set_compression_level(&mut self, level: i32) {
            self.inner.set_compression_level(level);
        }

        fn set_wal_seg_max(&mut self, seg: u64) {
            self.inner.set_wal_seg_max(seg);
        }

        fn set_wal_shard(&mut self, shard: u32) {
            self.inner.set_wal_shard(shard);
        }

        fn set_block_uuid(&mut self, uuid: Uuid) {
            self.inner.set_block_uuid(uuid);
        }

        async fn finish_and_upload(
            self,
            store: &dyn ObjectStore,
        ) -> anyhow::Result<Option<BlockMeta>> {
            self.inner.finish_and_upload(store).await
        }
    }

    fn append_schema(payload: &[u8], b: &mut SchemaTestBuilder) -> anyhow::Result<usize> {
        use scry_proto::streaming::DummyAppender;
        let schema = u64::from(*payload.first().context("missing test schema key")?);
        b.schema = Some(schema);
        b.inner.append_raw(schema, b"k", payload);
        Ok(1)
    }

    #[tokio::test]
    async fn ingest_decoded_rotates_on_schema_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut pipeline = Pipeline::<SchemaTestBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            append_schema,
            BlockBuilderConfig {
                max_rows: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut scratch = pipeline.new_scratch();
        append_schema(&[1], &mut scratch).unwrap();
        let first_seg = pipeline.ingest_decoded(&[1], &mut scratch).await.unwrap();
        append_schema(&[2], &mut scratch).unwrap();
        let second_seg = pipeline.ingest_decoded(&[2], &mut scratch).await.unwrap();

        assert_eq!(first_seg, SegmentId(0));
        assert_eq!(second_seg, SegmentId(1), "rotation precedes WAL append");
        assert_eq!(pipeline.builder.content_schema_key(), Some(2));

        pipeline.flush().await.unwrap();
        assert_eq!(store.list(None).count().await, 4); // 2 blocks × parquet/meta
    }

    #[tokio::test]
    async fn replay_schema_boundary_uuid_excludes_next_frame() {
        use sha2::{Digest, Sha256};

        let tmp = tempfile::tempdir().unwrap();
        let writer = Uuid::now_v7();
        let mut wal = Wal::open(WalConfig::new(tmp.path(), SchemaTestBuilder::SIGNAL))
            .await
            .unwrap();
        wal.append(&[1]).await.unwrap();
        wal.append(&[2]).await.unwrap();
        wal.rotate().await.unwrap();
        drop(wal);

        let mut first_prefix = Sha256::new();
        first_prefix.update(1u64.to_be_bytes());
        first_prefix.update([1]);
        let expected_first = recovery_block_uuid(
            writer,
            SchemaTestBuilder::SIGNAL,
            0,
            &first_prefix.finalize(),
        );

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        Pipeline::<SchemaTestBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            writer,
            append_schema,
            BlockBuilderConfig::default(),
        )
        .await
        .unwrap();

        let mut metas = store
            .list(None)
            .filter(|meta| {
                futures::future::ready(
                    meta.as_ref()
                        .is_ok_and(|m| m.location.as_ref().ends_with("meta.json")),
                )
            })
            .collect::<Vec<_>>()
            .await;
        assert_eq!(metas.len(), 2);
        let mut ids = Vec::new();
        for meta in metas.drain(..) {
            let location = meta.unwrap().location;
            let bytes = store.get(&location).await.unwrap().bytes().await.unwrap();
            ids.push(serde_json::from_slice::<BlockMeta>(&bytes).unwrap().uuid);
        }
        assert!(ids.contains(&expected_first));
    }

    /// Regression test for the unbounded-RSS bug: a bucket slower than
    /// ingest must make `ingest` *block* once `CAP` uploads are
    /// outstanding, rather than spawning unbounded upload tasks that
    /// each pin a finished block in memory. Uses an explicit shared
    /// upload semaphore of `CAP` permits via `with_upload_sem`.
    ///
    /// With the gate held shut, the upload tasks never finish, so only
    /// `CAP` permits are ever handed out. The `CAP + 1`-th `ingest` must
    /// therefore stall at the permit acquisition — we assert progress
    /// plateaus at exactly `CAP`. Opening the gate then lets everything
    /// drain and all blocks upload.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ingest_backpressures_when_uploads_stall() {
        // Explicit small shared pool, independent of the production
        // default — the test asserts ingest stalls once `CAP` uploads
        // are outstanding.
        const CAP: usize = 2;
        const N: u64 = 6; // > CAP

        let tmp = tempfile::tempdir().unwrap();
        let gate = Arc::new(Semaphore::new(0)); // shut
        let store = GateStore::new(gate.clone());
        let puts = store.puts.clone();
        let store: Arc<dyn ObjectStore> = Arc::new(store);

        let stats = Arc::new(UploadStats::default());
        let upload_sem = Arc::new(Semaphore::new(CAP));
        // every ingest closes a block
        let cfg = BlockBuilderConfig {
            max_rows: 1,
            ..Default::default()
        };

        let pipeline = Pipeline::<DummyBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store,
            None,
            Uuid::now_v7(),
            append_one,
            cfg,
        )
        .await
        .unwrap()
        .with_upload_stats(stats.clone())
        .with_upload_sem(upload_sem.clone());
        let pipeline = Arc::new(Mutex::new(pipeline));

        // Drive N ingests from a separate task, counting how many
        // actually complete.
        let progress = Arc::new(AtomicU64::new(0));
        let driver = {
            let pipeline = pipeline.clone();
            let progress = progress.clone();
            tokio::spawn(async move {
                for _ in 0..N {
                    pipeline.lock().await.ingest(b"x").await.unwrap();
                    progress.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        // Let it run into the wall. Two separate properties here, and they
        // need separate treatment:
        //
        //   liveness — progress *reaches* CAP. How long that takes is up to
        //   the scheduler, so poll for it. A fixed sleep makes a loaded CI
        //   runner look like a bug: this asserted `== CAP` after 300ms and
        //   failed at 1 of 2 when the driver task simply had not been
        //   scheduled twice yet.
        //
        //   safety — progress then *stops* at CAP. This is the actual
        //   backpressure guarantee, and it needs a real wait, because it is
        //   an assertion about something not happening.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while progress.load(Ordering::Relaxed) < CAP as u64 {
            assert!(
                std::time::Instant::now() < deadline,
                "ingest never reached CAP={CAP}; stuck at {}",
                progress.load(Ordering::Relaxed)
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // With the gate shut no upload completes, so no permit is ever
        // returned and the CAP+1-th ingest must stay blocked.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            progress.load(Ordering::Relaxed),
            CAP as u64,
            "ingest should stall once CAP uploads are outstanding"
        );
        // Nothing has uploaded yet (gate shut), so at most CAP blocks
        // are pinned in memory.
        assert_eq!(puts.load(Ordering::Relaxed), 0);

        // Open the gate; ingest should now run to completion.
        gate.add_permits(10_000);
        tokio::time::timeout(std::time::Duration::from_secs(10), driver)
            .await
            .expect("driver did not finish after gate opened")
            .unwrap();
        assert_eq!(progress.load(Ordering::Relaxed), N);

        // Drain remaining uploads and confirm every block landed
        // (2 puts each: parquet + meta.json).
        pipeline.lock().await.flush().await.unwrap();
        assert_eq!(puts.load(Ordering::Relaxed), N * 2);
    }

    /// The decode-out-of-lock path: a caller decodes a batch into a
    /// private scratch builder (here via the `append_one` stand-in),
    /// then commits it with `ingest_decoded`. The shared builder must
    /// close + upload on the same threshold as `ingest`, and the scratch
    /// must come back empty after each merge so it's reusable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ingest_decoded_merges_and_closes() {
        const N: u64 = 4;

        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // every committed batch closes a block
        let cfg = BlockBuilderConfig {
            max_rows: 1,
            ..Default::default()
        };

        let mut pipeline = Pipeline::<DummyBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            append_one,
            cfg,
        )
        .await
        .unwrap();

        let decode_fn = pipeline.decode_fn();
        let mut scratch = pipeline.new_scratch();

        for _ in 0..N {
            // Phase 1: decode into the private scratch (lock-free in prod).
            let n = decode_fn(b"x", &mut scratch).unwrap();
            assert_eq!(n, 1);
            assert!(!scratch.is_empty(), "scratch holds the decoded record");
            // Phase 2: commit. Merge drains scratch back to empty.
            pipeline.ingest_decoded(b"x", &mut scratch).await.unwrap();
            assert!(scratch.is_empty(), "merge drains scratch for reuse");
        }

        // Flush and confirm every block landed (2 puts each).
        pipeline.flush().await.unwrap();
        use futures::StreamExt;
        let mut listing = store.list(None);
        let mut objs = 0u64;
        while listing.next().await.is_some() {
            objs += 1;
        }
        assert_eq!(objs, N * 2, "each closed block uploads parquet + meta.json");
    }

    /// The time-based flush seals an open block that is below the
    /// size-based `should_close` threshold — the case a low-volume or
    /// idle signal would otherwise never upload. `max_age = 0` makes any
    /// non-empty block immediately "aged".
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flush_if_aged_seals_below_size_threshold() {
        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // A high threshold so size-based sealing never fires in this test.
        let cfg = BlockBuilderConfig {
            max_rows: 1_000_000,
            ..Default::default()
        };

        let mut pipeline = Pipeline::<DummyBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            append_one,
            cfg,
        )
        .await
        .unwrap();

        // An empty builder is a no-op regardless of age.
        assert!(
            !pipeline
                .flush_if_aged(std::time::Duration::ZERO)
                .await
                .unwrap(),
            "empty builder never seals"
        );

        // One record — well under max_rows, so `should_close` stays false.
        pipeline.ingest(b"x").await.unwrap();

        // A large max_age means the block isn't old enough yet.
        assert!(
            !pipeline
                .flush_if_aged(std::time::Duration::from_secs(3600))
                .await
                .unwrap(),
            "a fresh block younger than max_age is not sealed"
        );

        // max_age = 0 ⇒ aged ⇒ seal it even though it's tiny.
        assert!(
            pipeline
                .flush_if_aged(std::time::Duration::ZERO)
                .await
                .unwrap(),
            "an aged non-empty block seals regardless of size"
        );
        pipeline.flush().await.unwrap();

        use futures::StreamExt;
        let mut listing = store.list(None);
        let mut objs = 0u64;
        while listing.next().await.is_some() {
            objs += 1;
        }
        assert_eq!(objs, 2, "the time-based flush uploaded parquet + meta.json");

        // After sealing, the builder is empty again — another aged flush
        // is a no-op (no duplicate block).
        assert!(
            !pipeline
                .flush_if_aged(std::time::Duration::ZERO)
                .await
                .unwrap(),
            "no block to seal after a flush"
        );
    }

    /// An `ObjectStore` whose `put` fails while `failing` is set, then
    /// delegates to `InMemory`. Lets a test make one block's upload fail
    /// and a later block's succeed.
    struct SwitchableStore {
        inner: InMemory,
        failing: Arc<std::sync::atomic::AtomicBool>,
    }

    impl SwitchableStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                failing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }
    }

    impl std::fmt::Display for SwitchableStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SwitchableStore")
        }
    }
    impl std::fmt::Debug for SwitchableStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SwitchableStore").finish()
        }
    }

    #[async_trait]
    impl ObjectStore for SwitchableStore {
        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> OsResult<PutResult> {
            if self.failing.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "SwitchableStore",
                    source: "injected upload failure".into(),
                });
            }
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> OsResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> OsResult<GetResult> {
            self.inner.get_opts(l, o).await
        }
        fn delete_stream(
            &self,
            l: BoxStream<'static, OsResult<Path>>,
        ) -> BoxStream<'static, OsResult<Path>> {
            self.inner.delete_stream(l)
        }
        fn list(&self, p: Option<&Path>) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list(p)
        }
        fn list_with_offset(
            &self,
            p: Option<&Path>,
            o: &Path,
        ) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list_with_offset(p, o)
        }
        async fn list_with_delimiter(&self, p: Option<&Path>) -> OsResult<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(&self, f: &Path, t: &Path, o: CopyOptions) -> OsResult<()> {
            self.inner.copy_opts(f, t, o).await
        }
        async fn rename_opts(&self, f: &Path, t: &Path, o: RenameOptions) -> OsResult<()> {
            self.inner.rename_opts(f, t, o).await
        }
    }

    /// Count the WAL segment files currently on disk for the pipeline's
    /// signal — i.e. what a restart would replay.
    fn wal_segments(wal_dir: &std::path::Path) -> Vec<String> {
        let signal_dir = wal_dir.join(DummyBlockBuilder::SIGNAL);
        let mut names: Vec<String> = std::fs::read_dir(&signal_dir)
            .expect("signal dir")
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("wal-"))
            .collect();
        names.sort();
        names
    }

    /// **Data-loss regression test.**
    ///
    /// Block A's upload fails; block B's then succeeds. B must release
    /// only its own WAL segment. The old cumulative `≤ sealed` release
    /// deleted every segment up to B's, taking A's with it — so A's
    /// already-acked records existed in neither the bucket nor the WAL
    /// and were gone for good.
    ///
    /// Asserts A's segment survives (a restart can still replay it) and
    /// that B's is gone (its records are durable in the bucket).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_upload_keeps_its_wal_segments_when_a_later_block_succeeds() {
        let tmp = tempfile::tempdir().unwrap();
        let store = SwitchableStore::new();
        let failing = store.failing.clone();
        let store: Arc<dyn ObjectStore> = Arc::new(store);

        // Every ingest closes a block.
        let cfg = BlockBuilderConfig {
            max_rows: 1,
            ..Default::default()
        };
        let mut pipeline = Pipeline::<DummyBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store.clone(),
            None,
            Uuid::now_v7(),
            append_one,
            cfg,
        )
        .await
        .unwrap();

        // Block A (WAL segment 0) — upload fails. Drain it before
        // restoring the store, so A exhausts its retry budget and fails
        // for good rather than succeeding on a retry.
        failing.store(true, Ordering::SeqCst);
        pipeline.ingest(b"block-a").await.unwrap();
        pipeline.flush().await.unwrap(); // A's failure is logged, not propagated

        // Block B (WAL segment 1) — upload succeeds.
        failing.store(false, Ordering::SeqCst);
        pipeline.ingest(b"block-b").await.unwrap();
        pipeline.flush().await.unwrap();

        let segments = wal_segments(tmp.path());
        assert!(
            segments.contains(&"wal-00000000000000000000.log".to_string()),
            "the failed block's WAL segment must survive for replay, found: {segments:?}"
        );
        assert!(
            !segments.contains(&"wal-00000000000000000001.log".to_string()),
            "the successful block's segment should have been released, found: {segments:?}"
        );

        // And the surviving segment really does still hold A's records.
        let replayed: Vec<Vec<u8>> = {
            let wal = pipeline.wal.lock().await;
            wal.replay().unwrap().collect::<Result<_, _>>().unwrap()
        };
        assert!(
            replayed.iter().any(|r| r == b"block-a"),
            "the failed block's records must be replayable"
        );
        assert!(
            !replayed.iter().any(|r| r == b"block-b"),
            "the uploaded block's records should not be replayed again"
        );
    }

    /// A block spanning several WAL segments (the segment cap tripped
    /// mid-block) releases the whole range it owns, not just the final
    /// sealed segment — otherwise the earlier segments would leak and be
    /// replayed forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn successful_upload_releases_every_segment_the_block_spans() {
        let tmp = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // Big row cap so the block does NOT close on size — the block
        // stays open across several WAL segments.
        let cfg = BlockBuilderConfig {
            max_rows: 1_000_000,
            ..Default::default()
        };
        let mut pipeline = Pipeline::<DummyBlockBuilder>::open_with_config(
            tmp.path().to_path_buf(),
            store,
            None,
            Uuid::now_v7(),
            append_one,
            cfg,
        )
        .await
        .unwrap();

        // Roll the WAL between appends, exactly as `append`'s size-cap
        // auto-rotation does mid-block. All three records still feed the
        // same open block, so it spans segments 0..2.
        pipeline.ingest(b"record-one").await.unwrap();
        pipeline.wal.lock().await.rotate().await.unwrap();
        pipeline.ingest(b"record-two").await.unwrap();
        pipeline.wal.lock().await.rotate().await.unwrap();
        pipeline.ingest(b"record-three").await.unwrap();
        assert!(
            wal_segments(tmp.path()).len() > 1,
            "test setup: should have rolled multiple segments"
        );

        // Seal + upload the single block spanning all those segments.
        pipeline.flush().await.unwrap();

        let replayed: Vec<Vec<u8>> = {
            let wal = pipeline.wal.lock().await;
            wal.replay().unwrap().collect::<Result<_, _>>().unwrap()
        };
        assert!(
            replayed.is_empty(),
            "every segment the uploaded block spanned should be released, replayable: {replayed:?}"
        );
    }
}
