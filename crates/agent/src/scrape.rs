//! Scrape one Prometheus `/metrics` endpoint and turn it into scry wire series.
//!
//! [`scrape_once`] does the impure work (HTTP GET, optional bearer auth, timing).
//! [`ScrapeResult::samples`] then maps the page to wire series one sample at a
//! time, so the page itself is the only full copy of a scrape ever held and
//! [`MAX_SCRAPE_BODY_BYTES`] is the only size limit. Each scrape also synthesizes
//! the standard `up` and `scrape_duration_seconds` gauges, exactly like
//! Prometheus, so a target going down is observable rather than just absent.
//!
//! Label handling mirrors Prometheus: the target's identifying labels
//! (`job`, `instance`, and the k8s `namespace`/`pod`/… set) are authoritative —
//! if a scraped sample carries a label that collides with a target label, the
//! scraped one is renamed `exported_<key>` (the `honor_labels: false` default).
//! Every series carries `__name__=<metric>` as a label, matching the
//! remote-write inbound so query semantics are identical across ingest paths.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use scry_proto::{
    constants::METRIC_TYPE_GAUGE,
    fingerprint::fingerprint,
    generated::{MetricSample, SeriesDictEntry},
    validate::truncate_utf8_bytes,
    LabelPair,
};
use tracing::warn;

use crate::promparse::{Page, ScrapedMetric};

/// Largest metrics page accepted, counted as the text the target serves so that
/// anyone can check a page against it.
pub const MAX_SCRAPE_BODY_BYTES: usize = 8 * 1024 * 1024;

/// A resolved scrape target: where to fetch, the identifying labels every series
/// from it carries, an optional bearer token, the TLS posture, and an optional
/// exposed-label rename map (the metrics `label_map` from the config).
#[derive(Debug, Clone, Default)]
pub struct ScrapeTarget {
    pub url: String,
    pub labels: Vec<LabelPair>,
    /// Bearer credential. A `File` source is re-read per scrape so a rotating
    /// ServiceAccount token (kubelet auth) is always current.
    pub bearer: Option<BearerSource>,
    /// TLS posture used to pick the right client from a [`ClientPool`]. The
    /// `Default` profile verifies certs (plain HTTP targets ignore it).
    pub tls: TlsProfile,
    /// Exposed-label key → renamed key, applied before the `exported_<key>`
    /// collision check in [`Samples`]. Empty ⇒ no relabeling.
    pub label_map: HashMap<String, String>,
}

/// Where a target's bearer token comes from. `File` is re-read on every scrape
/// (cheap; the kubelet SA token rotates ~hourly).
#[derive(Debug, Clone)]
pub enum BearerSource {
    Literal(String),
    File(PathBuf),
}

impl BearerSource {
    /// Resolve to the current token string (reads the file for `File`).
    fn resolve(&self) -> anyhow::Result<String> {
        match self {
            BearerSource::Literal(s) => Ok(s.clone()),
            BearerSource::File(p) => Ok(std::fs::read_to_string(p)
                .with_context(|| format!("reading bearer token {}", p.display()))?
                .trim()
                .to_string()),
        }
    }
}

/// TLS verification posture for an HTTPS scrape. `Eq + Hash` so a [`ClientPool`]
/// can key one reqwest client per distinct profile — the common case (the
/// verify-on default) collapses every plain/standard target onto a single client,
/// with kubelet adding one skip-verify client.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct TlsProfile {
    pub insecure_skip_verify: bool,
    pub ca_file: Option<PathBuf>,
}

/// A lazily-populated cache of reqwest clients keyed by [`TlsProfile`]. Building
/// a client bakes in TLS config, so we can't vary verification per request on a
/// shared client — instead we build (at most) one client per distinct profile.
#[derive(Debug)]
pub struct ClientPool {
    timeout: Duration,
    clients: Mutex<HashMap<TlsProfile, reqwest::Client>>,
}

impl ClientPool {
    pub fn new(timeout: Duration) -> Self {
        ClientPool {
            timeout,
            clients: Mutex::new(HashMap::new()),
        }
    }

    /// Get (or build + cache) the client for `tls`. reqwest clients are cheap to
    /// clone (Arc inside).
    pub fn client_for(&self, tls: &TlsProfile) -> anyhow::Result<reqwest::Client> {
        let mut guard = self.clients.lock().expect("client pool mutex poisoned");
        if let Some(c) = guard.get(tls) {
            return Ok(c.clone());
        }
        let client = build_client(self.timeout, tls)?;
        guard.insert(tls.clone(), client.clone());
        Ok(client)
    }
}

/// Build a reqwest client for one TLS profile (skip-verify and/or a custom CA
/// bundle, mirroring `crates/gateway/src/tls.rs`).
fn build_client(timeout: Duration, tls: &TlsProfile) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if tls.insecure_skip_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    if let Some(ca) = &tls.ca_file {
        let pem = std::fs::read(ca).with_context(|| format!("reading CA file {}", ca.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .with_context(|| format!("parsing CA bundle {}", ca.display()))?;
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder.build().context("building scrape HTTP client")
}

/// Current wall-clock time as unix nanoseconds (the scrape timestamp for samples
/// that carry none of their own).
pub fn now_unix_nano() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Failing targets listed in one status report; the rest are only counted.
const MAX_REPORTED_FAILURES: usize = 20;
/// Longest failure reason kept, in bytes.
const MAX_FAILURE_REASON_BYTES: usize = 300;

/// What became of the scrapes so far, for the agent's status report.
#[derive(Debug, Default)]
pub struct ScrapeStats {
    succeeded: AtomicU64,
    failed: AtomicU64,
    skipped: AtomicU64,
    last_skipped_unix_ms: AtomicU64,
    /// Targets whose latest scrape failed, by URL.
    failing: Mutex<BTreeMap<String, Failing>>,
}

#[derive(Debug)]
struct Failing {
    reason: String,
    since_unix_ms: u64,
    failures: u64,
}

impl ScrapeStats {
    fn succeeded(&self, url: &str) {
        self.succeeded.fetch_add(1, Ordering::Relaxed);
        self.failing().remove(url);
    }

    fn failed(&self, url: &str, reason: &str) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        let reason = truncate_utf8_bytes(reason, MAX_FAILURE_REASON_BYTES).to_owned();
        let mut failing = self.failing();
        match failing.get_mut(url) {
            Some(entry) => {
                entry.reason = reason;
                entry.failures += 1;
            }
            None => {
                failing.insert(
                    url.to_owned(),
                    Failing {
                        reason,
                        since_unix_ms: now_unix_nano() / 1_000_000,
                        failures: 1,
                    },
                );
            }
        }
    }

    /// A scrape was lost because the outbound queue was full.
    pub fn skipped(&self) {
        self.skipped.fetch_add(1, Ordering::Relaxed);
        self.last_skipped_unix_ms
            .store(now_unix_nano() / 1_000_000, Ordering::Relaxed);
    }

    /// Forget failing targets that are no longer scraped.
    pub fn retain_targets(&self, scraped: impl Fn(&str) -> bool) {
        self.failing().retain(|url, _| scraped(url));
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let failing = self.failing();
        let listed: Vec<_> = failing
            .iter()
            .take(MAX_REPORTED_FAILURES)
            .map(|(url, entry)| {
                serde_json::json!({
                    "target": public_url(url),
                    "reason": entry.reason,
                    "since_unix_ms": entry.since_unix_ms,
                    "failures": entry.failures,
                })
            })
            .collect();
        let last_skipped = self.last_skipped_unix_ms.load(Ordering::Relaxed);
        serde_json::json!({
            "succeeded": self.succeeded.load(Ordering::Relaxed),
            "failed": self.failed.load(Ordering::Relaxed),
            "skipped": self.skipped.load(Ordering::Relaxed),
            "last_skipped_unix_ms": (last_skipped > 0).then_some(last_skipped),
            "failing_targets": failing.len(),
            "failing": listed,
        })
    }

    fn failing(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Failing>> {
        self.failing.lock().expect("scrape stats mutex poisoned")
    }
}

/// `url` without the parts that can carry a credential, since a status report
/// reaches everyone who can open the Fleet view.
fn public_url(url: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(url) else {
        return "(invalid URL)".into();
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    truncate_utf8_bytes(url.as_str(), MAX_FAILURE_REASON_BYTES).to_owned()
}

/// One finished scrape: the page as served, not yet parsed.
#[derive(Debug)]
pub struct ScrapeResult {
    pub target: Arc<ScrapeTarget>,
    /// `None` when the target could not be scraped.
    page: Option<Box<str>>,
    scraped_at_ns: u64,
    elapsed_secs: f64,
}

impl ScrapeResult {
    #[cfg(test)]
    pub fn from_page(target: ScrapeTarget, page: Option<&str>, now_ns: u64) -> Self {
        ScrapeResult {
            target: Arc::new(target),
            page: page.map(Into::into),
            scraped_at_ns: now_ns,
            elapsed_secs: 0.01,
        }
    }

    /// Every sample on the page with its series, then the synthesized `up` and
    /// `scrape_duration_seconds`.
    pub fn samples(&self) -> Samples<'_> {
        let up = if self.page.is_some() { 1.0 } else { 0.0 };
        Samples {
            page: Page::new(self.page.as_deref().unwrap_or_default()),
            gauges: [("up", up), ("scrape_duration_seconds", self.elapsed_secs)].into_iter(),
            target: &self.target,
            now_ns: self.scraped_at_ns,
        }
    }
}

/// Fetch one target. Never fails: on any HTTP error the result carries no page
/// and reports `up=0`, so the failure is recorded as data.
pub async fn scrape_once(
    http: &reqwest::Client,
    target: &Arc<ScrapeTarget>,
    now_ns: u64,
    stats: &ScrapeStats,
) -> ScrapeResult {
    let start = Instant::now();
    let response = fetch(http, target).await;
    let elapsed_secs = start.elapsed().as_secs_f64();
    let page = match response {
        Ok(body) => {
            stats.succeeded(&target.url);
            Some(body.into_boxed_str())
        }
        Err(e) => {
            // With the causes: "error sending request" alone says nothing.
            let reason = format!("{e:#}");
            warn!(target = %target.url, error = %reason, "scrape failed");
            stats.failed(&target.url, &reason);
            None
        }
    };
    ScrapeResult {
        target: Arc::clone(target),
        page,
        scraped_at_ns: now_ns,
        elapsed_secs,
    }
}

/// HTTP GET the target body. Errors on a non-2xx status or transport failure.
async fn fetch(http: &reqwest::Client, target: &ScrapeTarget) -> anyhow::Result<String> {
    let mut req = http.get(&target.url);
    if let Some(src) = &target.bearer {
        req = req.bearer_auth(src.resolve()?);
    }
    // Errors leave out the URL, which can carry a credential.
    let mut resp = req.send().await.map_err(reqwest::Error::without_url)?;
    let status = resp.status();
    if !status.is_success() {
        anyhow::bail!("target returned HTTP {status}");
    }
    anyhow::ensure!(
        resp.content_length()
            .is_none_or(|n| n <= MAX_SCRAPE_BODY_BYTES as u64),
        "metrics page is larger than the {} MiB limit",
        MAX_SCRAPE_BODY_BYTES >> 20
    );
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(reqwest::Error::without_url)? {
        anyhow::ensure!(
            body.len() + chunk.len() <= MAX_SCRAPE_BODY_BYTES,
            "metrics page is larger than the {} MiB limit",
            MAX_SCRAPE_BODY_BYTES >> 20
        );
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).context("scrape response is not UTF-8")
}

/// Maps a page's samples to wire series, one at a time.
///
/// A series is repeated for every sample that has it; the batcher deduplicates
/// by fingerprint. A sample with no explicit timestamp uses the scrape time; an
/// explicit exposition timestamp is in milliseconds and converted to ns.
pub struct Samples<'a> {
    page: Page<'a>,
    gauges: std::array::IntoIter<(&'static str, f64), 2>,
    target: &'a ScrapeTarget,
    now_ns: u64,
}

impl Samples<'_> {
    /// Malformed sample lines skipped so far.
    pub fn skipped(&self) -> u64 {
        self.page.skipped()
    }

    /// Labels = target labels (authoritative) + `__name__` + exposed labels.
    ///
    /// Exposed keys are renamed per the metrics `label_map` first (e.g.
    /// `container_name` → `container`), so a renamed key that then collides with
    /// a target label is still demoted to `exported_<renamed>`.
    fn to_wire(&self, metric: ScrapedMetric, metric_type: u8) -> (SeriesDictEntry, MetricSample) {
        let target = self.target;
        let mut labels = Vec::with_capacity(target.labels.len() + metric.labels.len() + 1);
        labels.extend_from_slice(&target.labels);
        labels.push(LabelPair {
            key: "__name__".into(),
            value: metric.name,
        });
        for mut label in metric.labels {
            if let Some(renamed) = target.label_map.get(&label.key) {
                label.key.clone_from(renamed);
            }
            if label.key == "__name__" || target.labels.iter().any(|t| t.key == label.key) {
                label.key.insert_str(0, "exported_");
            }
            labels.push(label);
        }

        let fingerprint = fingerprint(&labels);
        let ts_unix_nano = match metric.timestamp_ms {
            Some(ms) => (ms.max(0) as u64).saturating_mul(1_000_000),
            None => self.now_ns,
        };
        (
            SeriesDictEntry {
                fingerprint,
                metric_type,
                labels,
            },
            MetricSample {
                fingerprint,
                ts_unix_nano,
                value: metric.value,
            },
        )
    }
}

impl Iterator for Samples<'_> {
    type Item = (SeriesDictEntry, MetricSample);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(metric) = self.page.next() {
            let metric_type = self.page.metric_type(&metric.name);
            return Some(self.to_wire(metric, metric_type));
        }
        // Synthesized gauges carry only the target labels (+ __name__), like
        // Prometheus.
        let (name, value) = self.gauges.next()?;
        let gauge = ScrapedMetric {
            name: name.into(),
            labels: Vec::new(),
            value,
            timestamp_ms: None,
        };
        Some(self.to_wire(gauge, METRIC_TYPE_GAUGE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scry_proto::constants::METRIC_TYPE_COUNTER;

    fn tlabels() -> Vec<LabelPair> {
        vec![
            LabelPair {
                key: "job".into(),
                value: "node".into(),
            },
            LabelPair {
                key: "instance".into(),
                value: "10.0.0.1:9100".into(),
            },
        ]
    }

    /// The page's own samples, without the two synthesized gauges.
    fn exposed(
        page: &str,
        labels: Vec<LabelPair>,
        label_map: &[(&str, &str)],
        now_ns: u64,
    ) -> Vec<(SeriesDictEntry, MetricSample)> {
        let target = ScrapeTarget {
            labels,
            label_map: label_map
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..ScrapeTarget::default()
        };
        let mut all: Vec<_> = ScrapeResult::from_page(target, Some(page), now_ns)
            .samples()
            .collect();
        all.truncate(all.len() - 2);
        all
    }

    fn label<'a>(series: &'a SeriesDictEntry, key: &str) -> Option<&'a str> {
        series
            .labels
            .iter()
            .find(|l| l.key == key)
            .map(|l| l.value.as_str())
    }

    #[test]
    fn maps_series_with_target_and_name_labels() {
        let now = 1_700_000_000_000_000_000u64;
        let got = exposed(
            "# TYPE http_requests_total counter\n\
             http_requests_total{method=\"get\"} 5\n\
             http_requests_total{method=\"post\"} 7\n",
            tlabels(),
            &[],
            now,
        );
        assert_eq!(got.len(), 2);

        // Each series carries job, instance, __name__, and its own method label.
        let (series, sample) = &got[0];
        assert_eq!(label(series, "job"), Some("node"));
        assert_eq!(label(series, "instance"), Some("10.0.0.1:9100"));
        assert_eq!(label(series, "__name__"), Some("http_requests_total"));
        assert_eq!(label(series, "method"), Some("get"));
        assert_eq!(series.metric_type, METRIC_TYPE_COUNTER);

        // Fingerprint is over the full label set.
        assert_eq!(series.fingerprint, fingerprint(&series.labels));
        assert_eq!(sample.fingerprint, series.fingerprint);
        // No explicit timestamp → scrape time.
        assert_eq!(sample.ts_unix_nano, now);
    }

    #[test]
    fn a_type_declared_after_its_samples_still_applies() {
        let got = exposed("m 1\n# TYPE m counter\n", vec![], &[], 0);
        assert_eq!(got[0].0.metric_type, METRIC_TYPE_COUNTER);
    }

    #[test]
    fn explicit_timestamp_is_ms_to_ns() {
        let got = exposed("g 2 1500\n", vec![], &[], 999);
        assert_eq!(got[0].1.ts_unix_nano, 1500 * 1_000_000);
    }

    #[test]
    fn colliding_exposed_label_is_renamed_exported() {
        // The exporter exposes its own `job` label; the target's wins, the
        // exposed one becomes exported_job.
        let got = exposed("m{job=\"self\"} 1\n", tlabels(), &[], 0);
        assert_eq!(label(&got[0].0, "job"), Some("node"));
        assert_eq!(label(&got[0].0, "exported_job"), Some("self"));
    }

    #[test]
    fn synthesized_up_and_duration() {
        for (page, up) in [(Some(""), 1.0), (None, 0.0)] {
            let target = ScrapeTarget {
                labels: tlabels(),
                ..ScrapeTarget::default()
            };
            let got: Vec<_> = ScrapeResult::from_page(target, page, 42)
                .samples()
                .collect();
            assert_eq!(got.len(), 2);
            assert_eq!(got[0].0.metric_type, METRIC_TYPE_GAUGE);
            assert_eq!(label(&got[0].0, "__name__"), Some("up"));
            assert_eq!(label(&got[0].0, "job"), Some("node"));
            assert_eq!((got[0].1.value, got[0].1.ts_unix_nano), (up, 42));
            assert_eq!(
                label(&got[1].0, "__name__"),
                Some("scrape_duration_seconds")
            );
            assert_eq!(got[1].1.value, 0.01);
            // up and duration have distinct fingerprints.
            assert_ne!(got[0].0.fingerprint, got[1].0.fingerprint);
        }
    }

    #[test]
    fn relabel_renames_exposed_keys() {
        let got = exposed(
            "m{container_name=\"c1\",method=\"get\"} 1\n",
            vec![],
            &[("container_name", "container")],
            0,
        );
        assert_eq!(label(&got[0].0, "container"), Some("c1"));
        assert_eq!(label(&got[0].0, "container_name"), None);
        // Unmapped labels are untouched.
        assert_eq!(label(&got[0].0, "method"), Some("get"));
    }

    #[test]
    fn relabel_then_collision_is_exported() {
        // Exposed `container_name` is renamed to `container`, which collides with
        // a target `container` label → the renamed one is demoted exported_container.
        let got = exposed(
            "m{container_name=\"exposed\"} 1\n",
            vec![LabelPair {
                key: "container".into(),
                value: "authoritative".into(),
            }],
            &[("container_name", "container")],
            0,
        );
        assert_eq!(label(&got[0].0, "container"), Some("authoritative"));
        assert_eq!(label(&got[0].0, "exported_container"), Some("exposed"));
    }

    /// Serve `page` to one request and scrape it.
    async fn scrape_page(page: String, stats: &ScrapeStats) -> ScrapeResult {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/metrics", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = sock.read(&mut request).await.unwrap();
            // No Content-Length: the limit must hold for the bytes received. The
            // scraper hangs up on a page over the limit, so writes may fail.
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                .await;
            let _ = sock.write_all(page.as_bytes()).await;
        });
        let target = Arc::new(ScrapeTarget {
            url,
            labels: tlabels(),
            ..ScrapeTarget::default()
        });
        let result = scrape_once(&reqwest::Client::new(), &target, 1, stats).await;
        server.await.unwrap();
        result
    }

    /// Only the size of the page as served counts, however many samples it has.
    #[tokio::test]
    async fn the_page_size_is_the_only_limit() {
        let line = "m{a=\"b\"} 1\n";
        let samples = MAX_SCRAPE_BODY_BYTES / line.len();
        let mut page = line.repeat(samples);
        page.push_str(&"\n".repeat(MAX_SCRAPE_BODY_BYTES - page.len()));
        let stats = ScrapeStats::default();
        let result = scrape_page(page.clone(), &stats).await;
        assert_eq!(result.samples().count(), samples + 2);

        page.push('\n');
        let got: Vec<_> = scrape_page(page, &stats).await.samples().collect();
        assert_eq!(got.len(), 2);
        assert_eq!(label(&got[0].0, "__name__"), Some("up"));
        assert_eq!(got[0].1.value, 0.0);

        let report = stats.snapshot();
        assert_eq!(
            (&report["succeeded"], &report["failed"]),
            (&1.into(), &1.into())
        );
        assert_eq!(
            report["failing"][0]["reason"],
            "metrics page is larger than the 8 MiB limit"
        );
    }

    #[test]
    fn a_target_is_reported_failing_until_it_recovers_or_goes_away() {
        let stats = ScrapeStats::default();
        assert_eq!(stats.snapshot()["failing_targets"], 0);
        assert!(stats.snapshot()["last_skipped_unix_ms"].is_null());

        stats.failed("http://a/metrics", "refused");
        stats.failed("http://a/metrics", "timed out");
        stats.failed("http://b/metrics", "refused");
        stats.skipped();
        let report = stats.snapshot();
        assert_eq!(report["failed"], 3);
        assert_eq!(report["skipped"], 1);
        assert!(report["last_skipped_unix_ms"].is_u64());
        assert_eq!(report["failing_targets"], 2);
        assert_eq!(report["failing"][0]["target"], "http://a/metrics");
        assert_eq!(report["failing"][0]["reason"], "timed out");
        assert_eq!(report["failing"][0]["failures"], 2);

        stats.succeeded("http://a/metrics");
        assert_eq!(stats.snapshot()["failing"][0]["target"], "http://b/metrics");
        stats.retain_targets(|url| url != "http://b/metrics");
        assert_eq!(stats.snapshot()["failing_targets"], 0);
    }

    #[test]
    fn a_failure_report_is_bounded_and_carries_no_credentials() {
        let stats = ScrapeStats::default();
        for i in 0..500 {
            let url = format!("http://user:hunter2@host-{i}/metrics?token=hunter2");
            stats.failed(&url, &"é".repeat(5_000));
        }
        let report = stats.snapshot();
        assert_eq!(report["failing_targets"], 500);
        assert_eq!(
            report["failing"].as_array().unwrap().len(),
            MAX_REPORTED_FAILURES
        );
        assert_eq!(report["failing"][0]["target"], "http://host-0/metrics");
        let text = report.to_string();
        assert!(!text.contains("hunter2"));
        // The ingest server ignores a whole status report over 64 KiB.
        assert!(text.len() < 32 * 1024, "{} bytes", text.len());
    }

    #[test]
    fn tls_profile_eq_and_hash_distinguish_skip_verify() {
        use std::collections::HashSet;
        let default = TlsProfile::default();
        let skip = TlsProfile {
            insecure_skip_verify: true,
            ca_file: None,
        };
        assert_ne!(default, skip);
        let set: HashSet<_> = [default.clone(), skip.clone(), default.clone()]
            .into_iter()
            .collect();
        assert_eq!(set.len(), 2); // default + skip, the duplicate default collapses
    }

    #[test]
    fn client_pool_reuses_one_client_per_profile() {
        let pool = ClientPool::new(Duration::from_secs(5));
        let p = TlsProfile {
            insecure_skip_verify: true,
            ca_file: None,
        };
        // Two requests for the same profile cache exactly one client.
        let _ = pool.client_for(&p).unwrap();
        let _ = pool.client_for(&p).unwrap();
        assert_eq!(pool.clients.lock().unwrap().len(), 1);
        // A distinct profile builds (and caches) a second client.
        let _ = pool.client_for(&TlsProfile::default()).unwrap();
        assert_eq!(pool.clients.lock().unwrap().len(), 2);
    }

    #[test]
    fn bearer_source_file_is_reread() {
        use std::io::Write;
        let dir = std::env::temp_dir();
        let path = dir.join(format!("scry-bearer-test-{}", std::process::id()));
        {
            let mut f = std::fs::File::create(&path).unwrap();
            writeln!(f, "  token-v1  ").unwrap(); // surrounding whitespace trimmed
        }
        let src = BearerSource::File(path.clone());
        assert_eq!(src.resolve().unwrap(), "token-v1");
        // Rotate the file; resolve picks up the new value.
        std::fs::write(&path, "token-v2\n").unwrap();
        assert_eq!(src.resolve().unwrap(), "token-v2");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn bearer_source_literal_is_verbatim() {
        assert_eq!(
            BearerSource::Literal("abc".into()).resolve().unwrap(),
            "abc"
        );
    }
}
