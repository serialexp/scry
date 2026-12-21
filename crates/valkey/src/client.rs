//! The Valkey connection handle + a health watch.
//!
//! [`ValkeyClient`] wraps a `fred` [`Client`] (auto-reconnecting under the
//! hood) and a [`watch`] channel tracking whether the connection is currently
//! healthy. The maintenance/convergence drivers read the watch to pick an
//! adaptive cadence (poll faster while degraded). Construction is fallible and
//! **optional**: [`ValkeyClient::from_env`] returns `Ok(None)` when
//! `SCRY_VALKEY_URL` is unset, so the daemons degrade to a correct
//! single-instance path (no pub/sub, no lease ⇒ maintenance pauses) rather
//! than refusing to start.

use std::time::Duration;

use anyhow::{Context, Result};
use fred::prelude::*;
use tokio::sync::watch;
use uuid::Uuid;

use crate::keyspace::Keyspace;

/// Default upper bound on any single Valkey command so non-lease commands
/// (e.g. staged reap / status updates) fail promptly during a Valkey outage
/// instead of stalling background convergence loops indefinitely.
pub const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);

/// Redact credentials (`user:pass@` or `:pass@`) from a Valkey URL before
/// logging or formatting into error messages.
pub(crate) fn redact_valkey_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return "<redacted-valkey-url>".to_string();
    };
    let rest = &url[scheme_end + 3..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let Some(at_pos) = authority.rfind('@') else {
        return url.to_string();
    };
    let host_and_tail = &rest[at_pos + 1..];
    format!("{}://***@{host_and_tail}", &url[..scheme_end])
}

/// Environment variable naming the Valkey endpoint (e.g.
/// `redis://127.0.0.1:6379`). Unset ⇒ Valkey-less degraded operation.
pub const VALKEY_URL_ENV: &str = "SCRY_VALKEY_URL";

/// A connected Valkey handle shared across the lease provider, the pub/sub
/// sink, and the subscriber. Cheap to clone (the inner `fred::Client` is an
/// `Arc` handle).
#[derive(Clone)]
pub struct ValkeyClient {
    client: Client,
    /// This instance's identity — the lease holder token prefix and the
    /// pub/sub event origin.
    holder: Uuid,
    /// `true` while the connection is healthy. Lags reality by one event but
    /// is only ever used to choose a polling cadence, never for correctness.
    health: watch::Receiver<bool>,
    /// This deployment's key namespace. Every key/channel this crate builds
    /// comes from here, so two scry deployments can share one Valkey.
    keys: Keyspace,
}

impl ValkeyClient {
    /// Connect to `url` and start the health watcher. `holder` is this
    /// instance's stable id (reused across reconnects); `keys` is the
    /// deployment namespace every key is built under.
    pub async fn connect(url: &str, holder: Uuid, keys: Keyspace) -> Result<Self> {
        let redacted = redact_valkey_url(url);
        let config =
            Config::from_url(url).with_context(|| format!("parsing Valkey url {redacted}"))?;
        let client = Builder::from_config(config)
            .with_performance_config(|perf| {
                perf.default_command_timeout = DEFAULT_COMMAND_TIMEOUT;
            })
            .build()
            .context("building Valkey client")?;
        client.init().await.context("connecting to Valkey")?;

        let (tx, rx) = watch::channel(client.is_connected());
        spawn_health_watcher(&client, tx);

        tracing::info!(url = %redacted, %holder, namespace = keys.namespace(), "connected to Valkey");
        Ok(Self {
            client,
            holder,
            health: rx,
            keys,
        })
    }

    /// Connect from `SCRY_VALKEY_URL`, or `Ok(None)` if it is unset. `holder`
    /// is this instance's stable id; `keys` the deployment namespace.
    pub async fn from_env(holder: Uuid, keys: Keyspace) -> Result<Option<Self>> {
        match std::env::var(VALKEY_URL_ENV) {
            Ok(url) if !url.trim().is_empty() => {
                Ok(Some(Self::connect(url.trim(), holder, keys).await?))
            }
            _ => {
                tracing::info!(
                    "{VALKEY_URL_ENV} unset; running without Valkey (single-instance: no pub/sub, maintenance paused)"
                );
                Ok(None)
            }
        }
    }

    /// The underlying `fred` client, for commands / publish.
    pub fn inner(&self) -> &Client {
        &self.client
    }

    /// This instance's id (lease holder, event origin).
    pub fn holder(&self) -> Uuid {
        self.holder
    }

    /// This deployment's key namespace.
    pub fn keys(&self) -> &Keyspace {
        &self.keys
    }

    /// A receiver for the connection-health flag (`true` = healthy).
    pub fn health(&self) -> watch::Receiver<bool> {
        self.health.clone()
    }

    /// Whether the connection is currently up.
    pub fn is_connected(&self) -> bool {
        self.client.is_connected()
    }

    /// Close the connection (best-effort).
    pub async fn quit(&self) {
        let _ = self.client.quit().await;
    }
}

/// Spawn a task that flips `tx` to `false` on errors / unresponsive
/// connections and back to `true` on (re)connect.
fn spawn_health_watcher(client: &Client, tx: watch::Sender<bool>) {
    let mut reconnect = client.reconnect_rx();
    let mut errors = client.error_rx();
    let mut unresponsive = client.unresponsive_rx();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                r = reconnect.recv() => match r {
                    Ok(_) => { let _ = tx.send(true); }
                    Err(_) => break, // sender dropped (client gone)
                },
                e = errors.recv() => match e {
                    Ok(_) => { let _ = tx.send(false); }
                    Err(_) => break,
                },
                u = unresponsive.recv() => match u {
                    Ok(_) => { let _ = tx.send(false); }
                    Err(_) => break,
                },
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::redact_valkey_url;

    #[test]
    fn redacts_password_and_user_from_valkey_urls() {
        assert_eq!(
            redact_valkey_url("redis://default:s3cr3t@valkey.internal:6379/0"),
            "redis://***@valkey.internal:6379/0"
        );
        assert_eq!(
            redact_valkey_url("rediss://:p@ss:word@10.0.0.5:6380?foo=bar"),
            "rediss://***@10.0.0.5:6380?foo=bar"
        );
        assert_eq!(
            redact_valkey_url("redis://127.0.0.1:6379/0"),
            "redis://127.0.0.1:6379/0"
        );
        assert_eq!(
            redact_valkey_url("not-a-url-secret"),
            "<redacted-valkey-url>"
        );
    }
}
