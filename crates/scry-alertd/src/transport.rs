//! The only path by which alertd talks to notification receivers.
//!
//! Receivers are operator-supplied URLs called from inside the cluster, so
//! every request is confined to public HTTPS endpoints: names are resolved
//! here, every answer must be a public address, and the connection is pinned to
//! exactly the addresses that were checked. A name that later resolves to a
//! private address (DNS rebinding) is rejected rather than reconnected to.
//! Redirects are not followed and proxy environment variables are ignored,
//! since either would hand the destination to someone else.

use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::http::{header, HeaderMap};
use chrono::{DateTime, Utc};
use scry_alert::{
    NotificationTarget, NotificationTargetKind, SIGNATURE_HEADER, SIGNATURE_TIMESTAMP_HEADER,
};
use url::Url;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// Clients kept for connection reuse, least recently used evicted first.
const MAX_CLIENTS: usize = 64;
/// Addresses a connection may try. Every DNS answer is checked regardless.
const MAX_PINNED_ADDRESSES: usize = 16;
/// A response body carries nothing alertd needs. This much of one is read, for
/// at most this long, only so its connection can be reused.
const MAX_DRAIN_BYTES: usize = 64 * 1024;
const MAX_DRAIN_TIME: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WebhookResponse {
    pub status: u16,
    /// Parsed `Retry-After`, relative to the response.
    pub retry_after: Option<Duration>,
}

/// One signed request to `target`.
#[derive(Clone, Copy)]
pub struct WebhookRequest<'a> {
    pub target: &'a NotificationTarget,
    pub event_id: &'a str,
    pub timestamp: u64,
    pub body: &'a [u8],
    pub signature: &'a str,
}

#[allow(clippy::double_must_use)]
#[async_trait]
pub trait WebhookTransport: Send + Sync {
    /// Send once and report the response status, or a stable error class.
    /// The answer is known within the target's timeout; the call returns at
    /// most a second later.
    async fn send(&self, request: WebhookRequest<'_>) -> Result<WebhookResponse, &'static str>;
}

#[allow(clippy::double_must_use)]
#[async_trait]
trait Resolver: Send + Sync {
    async fn lookup(&self, domain: &str, port: u16) -> std::io::Result<Vec<SocketAddr>>;
}

struct SystemResolver;

#[async_trait]
impl Resolver for SystemResolver {
    async fn lookup(&self, domain: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
        Ok(tokio::net::lookup_host((domain, port)).await?.collect())
    }
}

/// Clients are interchangeable only when they would connect to the same
/// checked addresses under the same name.
#[derive(Clone, Debug, Eq, PartialEq)]
struct ClientKey {
    /// `None` for an address literal.
    domain: Option<String>,
    /// Sorted, so that round-robin DNS does not defeat reuse.
    addresses: Vec<SocketAddr>,
}

pub struct SecureWebhookTransport {
    resolver: Arc<dyn Resolver>,
    is_allowed: fn(IpAddr) -> bool,
    extra_root: Option<reqwest::Certificate>,
    /// Most recently used last.
    clients: Mutex<Vec<(ClientKey, reqwest::Client)>>,
}

impl Default for SecureWebhookTransport {
    fn default() -> Self {
        Self {
            resolver: Arc::new(SystemResolver),
            is_allowed: is_public,
            extra_root: None,
            clients: Mutex::default(),
        }
    }
}

#[async_trait]
impl WebhookTransport for SecureWebhookTransport {
    async fn send(&self, request: WebhookRequest<'_>) -> Result<WebhookResponse, &'static str> {
        let timeout = Duration::from_millis(request.target.timeout_millis.into());
        let response = tokio::time::timeout(timeout, self.exchange(request))
            .await
            .unwrap_or(Err("timeout"))?;
        let result = WebhookResponse {
            status: response.status().as_u16(),
            retry_after: retry_after(response.headers(), Utc::now()),
        };
        // The outcome is already known; a slow or broken body cannot change it.
        let _ = tokio::time::timeout(MAX_DRAIN_TIME, drain(response)).await;
        Ok(result)
    }
}

impl SecureWebhookTransport {
    async fn exchange(
        &self,
        request: WebhookRequest<'_>,
    ) -> Result<reqwest::Response, &'static str> {
        let NotificationTargetKind::GenericWebhook { url, headers } = &request.target.kind else {
            return Err("unsupported_target");
        };
        let url = Url::parse(url).map_err(|_| "invalid_url")?;
        if url.scheme() != "https" {
            return Err("invalid_url");
        }
        let client = self.client(self.resolve(&url).await?)?;
        let mut builder = client
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .header("idempotency-key", request.event_id)
            .header(SIGNATURE_TIMESTAMP_HEADER, request.timestamp)
            .header(SIGNATURE_HEADER, request.signature);
        for item in headers {
            builder = builder.header(&item.name, &item.value);
        }
        builder
            .body(request.body.to_vec())
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    "timeout"
                } else if error.is_connect() {
                    "connect"
                } else {
                    "transport"
                }
            })
    }

    /// The addresses `url` may connect to. One disallowed answer rejects the
    /// name as a whole: a name that is only sometimes public is not trusted.
    async fn resolve(&self, url: &Url) -> Result<ClientKey, &'static str> {
        let port = url.port_or_known_default().ok_or("invalid_url")?;
        let (domain, mut addresses) = match url.host().ok_or("invalid_url")? {
            url::Host::Ipv4(ip) => (None, vec![SocketAddr::new(ip.into(), port)]),
            url::Host::Ipv6(ip) => (None, vec![SocketAddr::new(ip.into(), port)]),
            url::Host::Domain(domain) => {
                let addresses = self
                    .resolver
                    .lookup(domain, port)
                    .await
                    .map_err(|_| "dns")?;
                (Some(domain.to_owned()), addresses)
            }
        };
        if addresses.is_empty() {
            return Err("dns");
        }
        if !addresses
            .iter()
            .all(|address| (self.is_allowed)(address.ip()))
        {
            return Err("network_policy");
        }
        addresses.sort_unstable();
        addresses.dedup();
        addresses.truncate(MAX_PINNED_ADDRESSES);
        Ok(ClientKey { domain, addresses })
    }

    fn client(&self, key: ClientKey) -> Result<reqwest::Client, &'static str> {
        let mut clients = self
            .clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(index) = clients.iter().position(|(cached, _)| *cached == key) {
            let entry = clients.remove(index);
            let client = entry.1.clone();
            clients.push(entry);
            return Ok(client);
        }
        let mut builder = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .user_agent("scry-alertd")
            .connect_timeout(CONNECT_TIMEOUT)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .pool_max_idle_per_host(2);
        if let Some(domain) = &key.domain {
            builder = builder.resolve_to_addrs(domain, &key.addresses);
        }
        if let Some(root) = &self.extra_root {
            builder = builder.add_root_certificate(root.clone());
        }
        let client = builder.build().map_err(|_| "client")?;
        if clients.len() >= MAX_CLIENTS {
            clients.remove(0);
        }
        clients.push((key, client.clone()));
        Ok(client)
    }
}

async fn drain(mut response: reqwest::Response) {
    let mut read = 0;
    while let Ok(Some(chunk)) = response.chunk().await {
        read += chunk.len();
        if read > MAX_DRAIN_BYTES {
            return;
        }
    }
}

/// `Retry-After` as delta seconds or an HTTP date. A date in the past is zero.
fn retry_after(headers: &HeaderMap, now: DateTime<Utc>) -> Option<Duration> {
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let at = DateTime::parse_from_rfc2822(value).ok()?;
    Some(
        (at.with_timezone(&Utc) - now)
            .to_std()
            .unwrap_or(Duration::ZERO),
    )
}

/// Whether `ip` is a globally routable unicast address outside every
/// special-purpose range that could expose local infrastructure.
pub(crate) fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            let o = v.octets();
            !(v.is_private()
                || v.is_loopback()
                || v.is_link_local()
                || v.is_multicast()
                || v.is_broadcast()
                || v.is_documentation()
                || v.is_unspecified()
                || o[0] == 0
                || o[0] >= 224
                || o[0] == 100 && (64..=127).contains(&o[1])
                || o[0] == 192 && o[1] == 0 && o[2] == 0
                || o[0] == 198 && (o[1] == 18 || o[1] == 19))
        }
        IpAddr::V6(v) => {
            let value = u128::from_be_bytes(v.octets());
            let in_prefix = |network: u128, bits: u32| {
                let mask = u128::MAX.checked_shl(128 - bits).unwrap_or(0);
                value & mask == network & mask
            };
            // Use an explicit stable allow/exclude policy rather than the unstable
            // `Ipv6Addr::is_global`. Start with global unicast and reject IANA
            // special-purpose ranges which can otherwise expose local infrastructure.
            in_prefix(0x2000_0000_0000_0000_0000_0000_0000_0000, 3)
                && !in_prefix(0x2001_0000_0000_0000_0000_0000_0000_0000, 23)
                && !in_prefix(0x2001_0db8_0000_0000_0000_0000_0000_0000, 32)
                && !in_prefix(0x2002_0000_0000_0000_0000_0000_0000_0000, 16)
                && !in_prefix(0x3fff_0000_0000_0000_0000_0000_0000_0000, 20)
                && !in_prefix(0x5f00_0000_0000_0000_0000_0000_0000_0000, 16)
                && !in_prefix(0x2620_004f_8000_0000_0000_0000_0000_0000, 48)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::atomic::AtomicUsize, sync::atomic::Ordering};

    use scry_alert::{
        BuiltInTargetFormat, LogicalSecretId, NotificationTargetId, TargetFormat, TargetHeader,
        ALERT_RECORD_SCHEMA_VERSION,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_rustls::{rustls, TlsAcceptor};

    use super::*;

    const DOMAIN: &str = "receiver.test";

    /// Answers lookups from a script, repeating the last answer.
    struct ScriptedResolver(Mutex<VecDeque<Vec<SocketAddr>>>);

    #[async_trait]
    impl Resolver for ScriptedResolver {
        async fn lookup(&self, domain: &str, _: u16) -> std::io::Result<Vec<SocketAddr>> {
            assert_eq!(domain, DOMAIN);
            let mut answers = self.0.lock().unwrap();
            if answers.len() > 1 {
                return Ok(answers.pop_front().unwrap());
            }
            Ok(answers.front().cloned().unwrap_or_default())
        }
    }

    /// A TLS server that answers every request with fixed bytes.
    struct Receiver {
        address: SocketAddr,
        root: reqwest::Certificate,
        connections: Arc<AtomicUsize>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl Receiver {
        async fn start(response: impl Into<String>) -> Self {
            let certified = rcgen::generate_simple_self_signed(vec![DOMAIN.to_owned()]).unwrap();
            let certificate = certified.cert.der().clone();
            let key =
                rustls::pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())
                    .unwrap();
            let config = rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key)
            .unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(config));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let receiver = Self {
                address: listener.local_addr().unwrap(),
                root: reqwest::Certificate::from_der(&certificate).unwrap(),
                connections: Arc::default(),
                requests: Arc::default(),
            };
            let (connections, requests) = (receiver.connections.clone(), receiver.requests.clone());
            let response: Arc<str> = response.into().into();
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    connections.fetch_add(1, Ordering::SeqCst);
                    let (acceptor, requests, response) =
                        (acceptor.clone(), requests.clone(), response.clone());
                    tokio::spawn(async move {
                        let Ok(mut stream) = acceptor.accept(stream).await else {
                            return;
                        };
                        while let Some(request) = read_request(&mut stream).await {
                            requests.lock().unwrap().push(request);
                            if stream.write_all(response.as_bytes()).await.is_err()
                                || stream.flush().await.is_err()
                            {
                                return;
                            }
                        }
                    });
                }
            });
            receiver
        }

        /// A transport that trusts this receiver, may reach loopback, and
        /// resolves the test domain by `answers`.
        fn transport(&self, answers: Vec<Vec<SocketAddr>>) -> SecureWebhookTransport {
            SecureWebhookTransport {
                resolver: Arc::new(ScriptedResolver(Mutex::new(answers.into()))),
                is_allowed: |ip| ip.is_loopback() || is_public(ip),
                extra_root: Some(self.root.clone()),
                clients: Mutex::default(),
            }
        }

        fn url(&self) -> String {
            format!("https://{DOMAIN}:{}/hook", self.address.port())
        }
    }

    /// One HTTP/1.1 request with a `Content-Length: 2` body.
    async fn read_request(stream: &mut (impl AsyncReadExt + Unpin)) -> Option<String> {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n{}") {
            bytes.push(stream.read_u8().await.ok()?);
        }
        Some(String::from_utf8(bytes).unwrap())
    }

    fn target(url: String) -> NotificationTarget {
        NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id: NotificationTargetId::new(),
            revision: 1,
            name: "receiver".into(),
            enabled: true,
            kind: NotificationTargetKind::GenericWebhook {
                url,
                headers: vec![TargetHeader {
                    name: "X-Team".into(),
                    value: "infra".into(),
                }],
            },
            format: TargetFormat::BuiltIn {
                format: BuiltInTargetFormat::GenericJson,
            },
            timeout_millis: 5_000,
            logical_secret_id: LogicalSecretId::new(),
            secret_generation: 1,
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        }
    }

    async fn send(
        transport: &SecureWebhookTransport,
        url: String,
    ) -> Result<WebhookResponse, &'static str> {
        transport
            .send(WebhookRequest {
                target: &target(url),
                event_id: "event-1",
                timestamp: 123,
                body: b"{}",
                signature: "v1=00",
            })
            .await
    }

    const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";

    #[tokio::test]
    async fn sends_the_signed_request_and_reuses_the_connection() {
        let receiver = Receiver::start(OK).await;
        // The answers differ in order only.
        let other = SocketAddr::from(([127, 0, 0, 2], receiver.address.port()));
        let transport = receiver.transport(vec![
            vec![receiver.address, other],
            vec![other, receiver.address],
        ]);
        for _ in 0..2 {
            let response = send(&transport, receiver.url()).await.unwrap();
            assert_eq!((response.status, response.retry_after), (200, None));
        }
        assert_eq!(receiver.connections.load(Ordering::SeqCst), 1);
        let requests = receiver.requests.lock().unwrap();
        let request = requests[0].to_ascii_lowercase();
        assert!(request.starts_with("post /hook http/1.1\r\n"), "{request}");
        for header in [
            "content-type: application/json",
            "idempotency-key: event-1",
            "x-team: infra",
            &format!("{}: 123", SIGNATURE_TIMESTAMP_HEADER.to_ascii_lowercase()),
            &format!("{}: v1=00", SIGNATURE_HEADER.to_ascii_lowercase()),
        ] {
            assert!(request.contains(&format!("\r\n{header}\r\n")), "{header}");
        }
    }

    #[tokio::test]
    async fn redirects_are_reported_and_not_followed() {
        let receiver = Receiver::start(format!(
            "HTTP/1.1 307 Temporary Redirect\r\nlocation: https://{DOMAIN}/elsewhere\r\ncontent-length: 0\r\n\r\n"
        ))
        .await;
        let transport = receiver.transport(vec![vec![receiver.address]]);
        assert_eq!(send(&transport, receiver.url()).await.unwrap().status, 307);
        assert_eq!(receiver.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_untrusted_certificate_is_a_connect_failure() {
        let receiver = Receiver::start(OK).await;
        let mut transport = receiver.transport(vec![vec![receiver.address]]);
        transport.extra_root = None;
        assert_eq!(send(&transport, receiver.url()).await, Err("connect"));
        assert!(receiver.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_name_that_rebinds_to_a_private_address_is_refused() {
        let receiver = Receiver::start(OK).await;
        let private = SocketAddr::from(([10, 0, 0, 1], receiver.address.port()));
        let transport = receiver.transport(vec![
            vec![receiver.address],
            // Even alongside an allowed answer.
            vec![receiver.address, private],
            vec![],
        ]);
        assert!(send(&transport, receiver.url()).await.is_ok());
        assert_eq!(
            send(&transport, receiver.url()).await,
            Err("network_policy")
        );
        assert_eq!(send(&transport, receiver.url()).await, Err("dns"));
        assert_eq!(receiver.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_checked_address_beyond_the_pin_limit_still_counts() {
        let transport = Receiver::start(OK).await.transport(vec![(1..=40)
            .map(|last| SocketAddr::from(([8, 8, 8, last], 443)))
            .chain([SocketAddr::from(([192, 168, 0, 1], 443))])
            .collect()]);
        let url = Url::parse(&format!("https://{DOMAIN}/")).unwrap();
        assert_eq!(transport.resolve(&url).await, Err("network_policy"));
    }

    #[tokio::test]
    async fn literals_are_checked_without_a_lookup() {
        let transport = SecureWebhookTransport::default();
        for (url, expected) in [
            ("https://127.0.0.1/hook", Err("network_policy")),
            ("https://[::1]/hook", Err("network_policy")),
            ("https://[2606:4700:4700::1111]:8443/hook", Ok(())),
        ] {
            let url = Url::parse(url).unwrap();
            assert_eq!(transport.resolve(&url).await.map(drop), expected, "{url}");
        }
        assert_eq!(
            send(&transport, "http://8.8.8.8/hook".into()).await,
            Err("invalid_url")
        );
    }

    /// Headers arrive but the body never completes: the status still counts.
    #[tokio::test]
    async fn an_unfinished_body_does_not_change_the_outcome() {
        let receiver =
            Receiver::start("HTTP/1.1 503 Busy\r\nretry-after: 120\r\ncontent-length: 99\r\n\r\n")
                .await;
        let transport = receiver.transport(vec![vec![receiver.address]]);
        assert_eq!(
            send(&transport, receiver.url()).await.unwrap(),
            WebhookResponse {
                status: 503,
                retry_after: Some(Duration::from_secs(120)),
            }
        );
    }

    #[test]
    fn clients_are_bounded_and_the_least_recently_used_goes_first() {
        let transport = SecureWebhookTransport::default();
        let key = |port| ClientKey {
            domain: Some(DOMAIN.into()),
            addresses: vec![SocketAddr::from(([8, 8, 8, 8], port))],
        };
        for port in 0..MAX_CLIENTS as u16 {
            transport.client(key(port)).unwrap();
        }
        transport.client(key(0)).unwrap();
        transport.client(key(1_000)).unwrap();
        let clients = transport.clients.lock().unwrap();
        let cached = |port| clients.iter().any(|(cached, _)| *cached == key(port));
        assert_eq!(clients.len(), MAX_CLIENTS);
        assert!(cached(0) && cached(1_000) && !cached(1));
    }

    #[test]
    fn retry_after_accepts_seconds_and_dates() {
        let now = DateTime::parse_from_rfc3339("2026-12-22T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::RETRY_AFTER, value.parse().unwrap());
            retry_after(&headers, now)
        };
        assert_eq!(parse("30"), Some(Duration::from_secs(30)));
        assert_eq!(
            parse("Tue, 22 Dec 2026 10:01:00 GMT"),
            Some(Duration::from_secs(60))
        );
        assert_eq!(parse("Tue, 22 Dec 2026 09:00:00 GMT"), Some(Duration::ZERO));
        assert_eq!(parse("soon"), None);
        assert_eq!(parse("-5"), None);
        assert_eq!(retry_after(&HeaderMap::new(), now), None);
    }

    #[test]
    fn only_global_unicast_addresses_are_public() {
        for (ip, expected) in [
            ("127.0.0.1", false),
            ("10.0.0.1", false),
            ("169.254.169.254", false),
            ("100.64.0.1", false),
            ("8.8.8.8", true),
            ("::1", false),
            ("::ffff:10.0.0.1", false),
            ("fc00::1", false),
            ("fe80::1", false),
            ("ff00::1", false),
            ("2001:db8::1", false),
            ("2001::1", false),
            ("2002::1", false),
            ("64:ff9b:1::1", false),
            ("100::1", false),
            ("2001:2::1", false),
            ("2001:10::1", false),
            ("2001:20::1", false),
            ("3fff::1", false),
            ("2606:4700:4700::1111", true),
        ] {
            assert_eq!(is_public(ip.parse().unwrap()), expected, "{ip}");
        }
    }
}
