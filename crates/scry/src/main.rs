//! `scry` — the single-binary entry point for every operator role.
//!
//! scry is an opinionated single-binary replacement for the Grafana
//! observability stack. This binary is the one you deploy; the
//! subcommand selects the role:
//!
//! - `scry ingest` — ingest server daemon (native wire; optional storage + multi-instance).
//! - `scry query` — long-running query daemon (binschema QueryFrame wire over TCP).
//! - `scry get` — one-shot query CLI (locally or against a `scry query` daemon).
//! - `scry list` — catalog inspector / bucket reconciler.
//! - `scry agent` — Kubernetes log-collection + Prometheus-scrape agent.
//! - `scry gateway` — foreign-protocol fan-out hub (OTLP / Loki / Pyroscope / remote-write → sinks).
//! - `scry web` — browser query UI + byte-pipe relay to `scry query`.
//! - `scry compact` — size-tiered block compaction (one-shot / watch).
//! - `scry retention` — per-signal TTL retention (dry-run by default).
//! - `scry tail` — live log tailing (best-effort, straight off the ingest hot path).
//! - `scry replay-opensearch` — replay an OpenSearch corpus into a scry ingest server (throughput bench).
//!
//! Each role's flags and behaviour are identical to what the former
//! per-binary tools exposed; this binary only adds the dispatch layer,
//! a single tracing init, and the single process-global allocator.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

/// Use jemalloc process-wide for every production role.
///
/// A binary may declare exactly one `#[global_allocator]`, so allocator
/// ownership lives here while `scry-alloc` provides the shared allocator type
/// and pressure-purge control used by memory admission.
#[global_allocator]
static GLOBAL: scry_alloc::Jemalloc = scry_alloc::Jemalloc;

#[derive(Parser, Debug)]
#[command(
    name = "scry",
    version,
    about = "single-binary observability — metrics, logs, traces, profiles",
    long_about = None,
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Ingest server daemon (native wire; optional storage + multi-instance).
    Ingest(scry_ingestd::Args),
    /// Query daemon (binschema QueryFrame wire over TCP).
    Query(scry_queryd::Args),
    /// One-shot query CLI (locally or against a `scry query` daemon).
    Get(scry_query::cli::Args),
    /// Catalog inspector / bucket reconciler.
    List(scry_list::Args),
    /// Kubernetes log-collection + Prometheus-scrape agent.
    Agent(scry_agent::Args),
    /// Foreign-protocol fan-out hub (OTLP / Pyroscope / remote-write → sinks).
    Gateway(scry_gateway::cli::Args),
    /// Browser query UI + byte-pipe relay to `scry query`.
    Web(scry_webui::Args),
    /// Size-tiered block compaction (one-shot / watch / leased fleet member).
    Compact(scry_compactd::Args),
    /// Per-signal TTL retention (dry-run by default).
    Retention(scry_retention::Args),
    /// Error occurrence projection and reconciliation.
    Errors(scry_errorsd::Args),
    /// Durable scalar alert evaluation and control API.
    Alert(scry_alertd::Args),
    /// Live log tailing (best-effort, straight off the ingest hot path).
    Tail(scry_tail::Args),
    /// Replay an OpenSearch corpus into a scry ingest server (throughput bench).
    ReplayOpensearch(scry_replay_opensearch::Args),
}

/// Choose the process-wide TLS provider.
///
/// The roles together pull in both rustls providers (`ring` through the
/// Kubernetes client and reqwest, `aws-lc-rs` through the AWS SDK), so rustls
/// cannot pick a default and a client that relies on one panics.
fn install_tls_provider() -> Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("a TLS provider is already installed"))
}

fn main() -> Result<()> {
    // Single tracing init for the whole binary (was duplicated in every
    // per-role main). RUST_LOG selects filters; default INFO.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    install_tls_provider()?;

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(|| {
            if let Err(error) = scry_alloc::share_arenas() {
                tracing::warn!(%error, "thread keeps its own memory arena");
            }
        })
        .build()
        .context("start the async runtime")?
        .block_on(run(Cli::parse().cmd))
}

async fn run(cmd: Cmd) -> Result<()> {
    match cmd {
        Cmd::Ingest(a) => scry_ingestd::run(a).await,
        Cmd::Query(a) => scry_queryd::run(a).await,
        Cmd::Get(a) => scry_query::cli::run(a).await,
        Cmd::List(a) => scry_list::run(a).await,
        Cmd::Agent(a) => scry_agent::run(a).await,
        Cmd::Gateway(a) => scry_gateway::cli::run(a).await,
        Cmd::Web(a) => scry_webui::run(a).await,
        Cmd::Compact(a) => scry_compactd::run(a).await,
        Cmd::Retention(a) => scry_retention::run(a).await,
        Cmd::Errors(a) => scry_errorsd::run(a).await,
        Cmd::Alert(a) => scry_alertd::run(a).await,
        Cmd::Tail(a) => scry_tail::run(a).await,
        Cmd::ReplayOpensearch(a) => scry_replay_opensearch::run(a).await,
    }
}

#[cfg(test)]
mod tests {
    /// The agent's pod watcher builds this client; without a chosen provider
    /// it panics and the agent runs on without pod labels or discovery.
    #[tokio::test]
    async fn kubernetes_client_builds_with_every_role_linked() {
        super::install_tls_provider().unwrap();
        let config = kube::Config::new("https://127.0.0.1:1".parse().unwrap());
        kube::Client::try_from(config).unwrap();
    }
}
