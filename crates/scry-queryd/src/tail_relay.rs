//! The `scry query` live-tail front-door (D-053).
//!
//! A **transparent relay**: the `scry tail` client connects here and speaks the
//! exact same tail sub-protocol it would to an ingester (Hello → HelloAck →
//! Subscribe → a stream of `TailRecord`s). The relay, in turn, acts as a tail
//! *client* to every ingester it discovers in the Valkey registry
//! ([`scry_valkey::discover_tail_endpoints`]), fanning their live records back
//! down to the one client. The wire frames are reused verbatim — no
//! query-schema involvement.
//!
//! Why a *separate* listener from the query port: queryd's query wire
//! (`QueryFrame`) and this tail sub-protocol (`Frame`) are different binschema
//! unions whose first bytes collide, so they cannot share a socket.
//!
//! **No Valkey ⇒ refuse.** Without a registry there is nothing to discover, so
//! the relay replies `Error(ERR_TAIL_UNAVAILABLE)` and closes rather than
//! silently streaming nothing.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use scry_proto::{
    build,
    constants::{
        Signal, CAP_STRUCTURED_METRICS_TAIL, ERR_BAD_MATCHER, ERR_HELLO_REQUIRED,
        ERR_PROTOCOL_VERSION, ERR_TAIL_UNAVAILABLE, PROTOCOL_VERSION_V0,
    },
    framing::{read_frame, write_frame},
    Frame, FrameMsg,
};
use scry_tail::{dial_subscribe_with_capabilities, TailFrame};
use scry_valkey::{discover_tail_endpoints, ValkeyClient};
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tracing::{debug, info, warn};

/// Bound on records buffered from all upstreams toward one client. Full ⇒ the
/// upstream `dial_subscribe` sender blocks briefly; a slow client can't grow
/// memory unbounded (best-effort — the ingester tap already drops on its side).
const RELAY_CHANNEL_CAP: usize = 8192;
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);
const WRITE_DEADLINE: Duration = Duration::from_secs(15);

/// RAII guard that aborts every tracked upstream task on drop, ensuring
/// cancellation or shutdown never leaks upstream ingester connections.
struct UpstreamsGuard(HashMap<String, tokio::task::JoinHandle<()>>);

impl Drop for UpstreamsGuard {
    fn drop(&mut self) {
        for (_, h) in self.0.drain() {
            h.abort();
        }
    }
}

/// RAII guard that aborts a single spawned helper task on drop.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Accept tail-client connections on `listen` and serve each until it hangs up
/// or `shutdown` fires. `valkey` is cloned per connection for discovery; `None`
/// makes every subscription refuse with `ERR_TAIL_UNAVAILABLE`.
pub async fn serve_tail_relay(
    listen: SocketAddr,
    valkey: Option<ValkeyClient>,
    rediscover: Duration,
    max_connections: usize,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding tail-relay listener on {listen}"))?;
    info!(%listen, max_connections = max_connections.max(1), "live-tail front-door ready");
    let permits = Arc::new(Semaphore::new(max_connections.max(1)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();

    tokio::pin!(shutdown);
    loop {
        while tasks.try_join_next().is_some() {}
        tokio::select! {
            _ = &mut shutdown => {
                info!("tail-relay shutting down");
                let _ = shutdown_tx.send(true);
                tasks.abort_all();
                return Ok(());
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(x) => x,
                    Err(e) => { warn!(error = %e, "tail-relay accept failed"); continue; }
                };
                let permit = match permits.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        tasks.spawn(reject_overloaded_tail(stream));
                        continue;
                    }
                };
                let valkey = valkey.clone();
                let conn_shutdown = shutdown_rx.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    if let Err(e) = serve_conn(stream, peer, valkey, rediscover, conn_shutdown).await {
                        warn!(%peer, error = %format!("{e:#}"), "tail-relay connection ended with error");
                    }
                });
            }
        }
    }
}

async fn reject_overloaded_tail(stream: TcpStream) {
    let (_rd, wr) = stream.into_split();
    let mut wr = BufWriter::new(wr);
    let _ = tokio::time::timeout(HANDSHAKE_DEADLINE, async {
        let _ = write_frame(
            &mut wr,
            &build::error(
                scry_proto::constants::ERR_OVERLOADED,
                "tail relay is saturated; retry",
            ),
        )
        .await;
        let _ = wr.flush().await;
    })
    .await;
}

/// One tail-client connection: handshake, read the `Subscribe`, then either
/// refuse (no Valkey) or fan-in from the discovered ingesters.
async fn serve_conn(
    stream: TcpStream,
    peer: SocketAddr,
    valkey: Option<ValkeyClient>,
    rediscover: Duration,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    stream.set_nodelay(true).ok();
    let (rd, wr) = stream.into_split();
    let mut rd = BufReader::new(rd);
    let mut wr = BufWriter::new(wr);

    // ── Handshake: expect Hello, reply HelloAck (mirrors scry-server). ──
    let first = tokio::time::timeout(HANDSHAKE_DEADLINE, read_frame::<Frame, _>(&mut rd))
        .await
        .context("timed out reading Hello")?
        .context("reading Hello")?;
    let hello = match first.msg {
        FrameMsg::Hello(h) => h,
        _ => {
            let _ = write_frame(
                &mut wr,
                &build::error(ERR_HELLO_REQUIRED, "Hello required first"),
            )
            .await;
            let _ = wr.flush().await;
            return Ok(());
        }
    };
    if hello.protocol_version != PROTOCOL_VERSION_V0 {
        let _ = write_frame(
            &mut wr,
            &build::error(
                ERR_PROTOCOL_VERSION,
                &format!(
                    "server supports v{PROTOCOL_VERSION_V0:#06x}; client asked for v{:#06x}",
                    hello.protocol_version
                ),
            ),
        )
        .await;
        let _ = wr.flush().await;
        return Ok(());
    }
    tokio::time::timeout(HANDSHAKE_DEADLINE, async {
        write_frame(
            &mut wr,
            &build::hello_ack(build::HelloAckArgs {
                protocol_version: PROTOCOL_VERSION_V0,
                writer_id: "scry-queryd-tail",
                session_id: 1,
                capabilities: CAP_STRUCTURED_METRICS_TAIL,
                suggested_batch_bytes: 0,
                max_batch_bytes: 0,
                max_inflight_batches: 0,
            }),
        )
        .await?;
        wr.flush().await?;
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("timed out writing HelloAck")??;

    // ── Expect a Subscribe. ──
    let sub = match tokio::time::timeout(HANDSHAKE_DEADLINE, read_frame::<Frame, _>(&mut rd))
        .await
        .context("timed out reading Subscribe")?
        .context("reading Subscribe")?
        .msg
    {
        FrameMsg::Subscribe(s) => s,
        FrameMsg::Goodbye(_) => return Ok(()),
        other => {
            warn!(%peer, kind = ?std::mem::discriminant(&other), "expected Subscribe on tail relay");
            let _ = write_frame(
                &mut wr,
                &build::error(ERR_BAD_MATCHER, "expected a Subscribe frame"),
            )
            .await;
            let _ = wr.flush().await;
            return Ok(());
        }
    };

    // Only logs and metrics have an ingest tap to relay (D-065). Refusing
    // anything else here matches what the ingesters would say, so the client
    // gets one clear error instead of a connection that streams nothing.
    if sub.signal != Signal::Logs as u8 && sub.signal != Signal::Metrics as u8 {
        let _ = write_frame(
            &mut wr,
            &build::error(
                ERR_BAD_MATCHER,
                "only the logs and metrics signals are tailable",
            ),
        )
        .await;
        let _ = wr.flush().await;
        return Ok(());
    }
    let signal = sub.signal;
    // Only request structured points upstream when the downstream client opted
    // in; legacy clients continue receiving the scalar TailSample projection.
    let upstream_capabilities = hello.capabilities & CAP_STRUCTURED_METRICS_TAIL;

    let specs: Vec<String> = sub.matchers.into_iter().map(|m| m.spec).collect();
    // Validate locally for a clean error (each upstream re-validates too).
    if let Err(e) = scry_match::LabelFilter::parse(&specs) {
        let _ = write_frame(
            &mut wr,
            &build::error(ERR_BAD_MATCHER, &format!("bad matcher: {e}")),
        )
        .await;
        let _ = wr.flush().await;
        return Ok(());
    }

    // ── Refuse without Valkey (no way to discover ingesters). ──
    let valkey = match valkey {
        Some(v) => v,
        None => {
            info!(%peer, "refusing tail: no Valkey configured");
            let _ = write_frame(
                &mut wr,
                &build::error(
                    ERR_TAIL_UNAVAILABLE,
                    "live tail requires Valkey for ingester discovery (or tail an ingester directly with `scry tail --ingest`)",
                ),
            )
            .await;
            let _ = wr.flush().await;
            return Ok(());
        }
    };

    info!(%peer, matchers = specs.len(), "tail relay: fanning in from discovered ingesters");
    relay(
        peer,
        rd,
        &mut wr,
        valkey,
        Arc::new(specs),
        rediscover,
        signal,
        upstream_capabilities,
        shutdown,
    )
    .await
}

/// The fan-in loop: rediscover ingesters on a tick, keep one upstream
/// `dial_subscribe` per live address, and forward every record downstream until
/// the client hangs up.
#[allow(clippy::too_many_arguments)]
async fn relay<R, W>(
    peer: SocketAddr,
    mut rd: R,
    wr: &mut W,
    valkey: ValkeyClient,
    matchers: Arc<Vec<String>>,
    rediscover: Duration,
    // The signal the client subscribed to; every upstream is dialed with it
    // and the reply frame type follows from it.
    signal: u8,
    upstream_capabilities: u32,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
    W: tokio::io::AsyncWrite + Unpin,
{
    let (tx, mut rx) = mpsc::channel::<TailFrame>(RELAY_CHANNEL_CAP);
    // addr → upstream task. Wrapped in UpstreamsGuard so every upstream is
    // aborted even on task cancellation or shutdown.
    let mut upstreams = UpstreamsGuard(HashMap::new());

    // Dedicated client-reader task so `read_frame` is never polled inside
    // `tokio::select!` (where dropping it mid-frame would desync the stream).
    let (closed_tx, mut closed_rx) = tokio::sync::oneshot::channel::<()>();
    let _reader_guard = AbortOnDrop(tokio::spawn(async move {
        loop {
            match read_frame::<Frame, _>(&mut rd).await {
                Ok(f) if matches!(f.msg, FrameMsg::Goodbye(_)) => break,
                Ok(_) => {}      // ignore any other frame on a tail conn
                Err(_) => break, // EOF / framing error → hangup
            }
        }
        let _ = closed_tx.send(());
    }));

    let mut tick = tokio::time::interval(rediscover.max(Duration::from_millis(250)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        tokio::select! {
            _ = shutdown.changed() => {
                return Ok(());
            }
            // Downstream: record → frame → client.
            rec = rx.recv() => {
                match rec {
                    Some(rec) => {
                        // Re-frame verbatim; the relay adds nothing and drops
                        // nothing, it only fans several upstreams into one
                        // socket. Each signal keeps its own frame type.
                        let frame = match rec {
                            TailFrame::Record(r) => build::tail_record(build::TailRecordArgs {
                                signal: r.signal,
                                ts_unix_nano: r.ts_unix_nano,
                                severity: r.severity,
                                labels: r.labels,
                                body: r.body,
                                attributes: r.attributes,
                            }),
                            TailFrame::Sample(s) => build::tail_sample(build::TailSampleArgs {
                                signal: s.signal,
                                ts_unix_nano: s.ts_unix_nano,
                                metric_type: s.metric_type,
                                series_fingerprint: s.series_fingerprint,
                                value: s.value,
                                labels: s.labels,
                            }),
                            TailFrame::StructuredMetric(m) => build::tail_metric_point_v2(
                                m.signal,
                                m.series_fingerprint,
                                m.labels,
                                m.descriptor,
                                m.point,
                            ),
                        };
                        let write_ok = tokio::time::timeout(WRITE_DEADLINE, async {
                            write_frame(wr, &frame).await?;
                            wr.flush().await?;
                            Ok::<(), anyhow::Error>(())
                        })
                        .await;
                        if !matches!(write_ok, Ok(Ok(()))) {
                            return Ok(()); // client gone or stalled
                        }
                    }
                    None => return Ok(()), // unreachable while `tx` held, but safe
                }
            }
            // Periodic rediscovery: reconcile the upstream set.
            _ = tick.tick() => {
                match discover_tail_endpoints(&valkey).await {
                    Ok(addrs) => reconcile(
                        &addrs,
                        &mut upstreams.0,
                        &tx,
                        &matchers,
                        signal,
                        upstream_capabilities,
                    ),
                    Err(e) => warn!(%peer, error = %e, "tail rediscovery failed; keeping current upstreams"),
                }
            }
            // Watch the cancel-safe oneshot from the dedicated client reader task.
            _ = &mut closed_rx => {
                return Ok(());
            }
        }
    }
}

/// Bring the live upstream set in line with the discovered addresses: prune
/// finished tasks (so a restarted ingester is re-dialed), drop tasks whose
/// address vanished, and dial newly-appeared addresses.
fn reconcile(
    addrs: &[String],
    upstreams: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    tx: &mpsc::Sender<TailFrame>,
    matchers: &Arc<Vec<String>>,
    signal: u8,
    capabilities: u32,
) {
    use std::collections::HashSet;
    let desired: HashSet<&str> = addrs.iter().map(String::as_str).collect();

    // Drop upstreams that vanished or whose task already ended.
    upstreams.retain(|addr, handle| {
        if !desired.contains(addr.as_str()) {
            handle.abort();
            return false;
        }
        if handle.is_finished() {
            return false; // re-dialed below if still desired
        }
        true
    });

    // Dial newly-desired (or re-appeared) addresses.
    for addr in addrs {
        if upstreams.contains_key(addr) {
            continue;
        }
        let addr_owned = addr.clone();
        let tx = tx.clone();
        let matchers = matchers.clone();
        debug!(upstream = %addr_owned, "tail relay dialing ingester");
        let handle = tokio::spawn(async move {
            if let Err(e) = dial_subscribe_with_capabilities(
                &addr_owned,
                signal,
                &matchers,
                tx,
                None,
                capabilities,
            )
            .await
            {
                debug!(upstream = %addr_owned, error = %format!("{e:#}"), "tail upstream ended");
            }
        });
        upstreams.insert(addr.clone(), handle);
    }
}
