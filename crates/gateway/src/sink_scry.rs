//! The scry sink: re-encode a fanned-out `*Batch` to the native binschema wire
//! and ship it to an upstream scry ingest server.
//!
//! The worker connects lazily and acknowledges each request after the ingest
//! server accepts its batch. The inbound request receives a retryable failure
//! when the queue is full or upstream delivery fails.

use std::{borrow::Cow, sync::Arc};

use scry_client::Client;
use scry_proto::{
    build,
    constants::{
        Signal, ACK_ACCEPTED, CAP_LOGS_V2, CAP_STRUCTURED_METRICS_V2, COMPRESSION_ZSTD,
        PROTOCOL_VERSION_V2,
    },
    generated::{LogsBatch, MetricsBatch, MetricsBatchV2, ProfilesBatch, TracesBatch},
    LabelPair,
};
use tokio::{sync::mpsc, time::timeout};
use tracing::{info, warn};

use crate::{
    metrics::{GatewayMetrics, SinkKind, SinkReporter},
    sink::{
        spawn_required_sink, DeliveryUnavailable, Fanout, RequiredDelivery, SinkHandle,
        DELIVERY_TIMEOUT,
    },
};

const ZSTD_LEVEL: i32 = 3;

/// The parameters needed to (re)connect to the upstream scry ingest server. The
/// sink holds these so it can connect lazily and reconnect after a drop, rather
/// than requiring a live connection at construction time.
#[derive(Clone)]
pub struct ScryConnect {
    pub addr: String,
    pub agent_id: [u8; 16],
    pub hostname: String,
    pub signals: u8,
    pub resource_attrs: Vec<LabelPair>,
}

/// Worker that forwards fanned-out batches to one upstream scry ingest server.
pub struct ScrySink {
    conn: ScryConnect,
    /// `None` until the first successful connect, and reset to `None` after a
    /// connection is found dead so the next item triggers a fresh connect.
    client: Option<Client>,
    batch_id: u64,
    reporter: crate::metrics::SinkReporter,
}

impl ScrySink {
    pub fn spawn(
        conn: ScryConnect,
        capacity: usize,
        metrics: Option<Arc<GatewayMetrics>>,
    ) -> SinkHandle {
        let reporter = SinkReporter::new(metrics.clone(), SinkKind::Scry);
        spawn_required_sink(capacity, metrics, move |rx| {
            Self::new(conn, reporter).run(rx)
        })
    }

    pub fn new(conn: ScryConnect, reporter: crate::metrics::SinkReporter) -> Self {
        Self {
            conn,
            client: None,
            batch_id: 0,
            reporter,
        }
    }

    /// Drain the queue until it closes, shipping each item upstream.
    async fn run(mut self, mut rx: mpsc::Receiver<RequiredDelivery>) {
        while let Some(RequiredDelivery { item, mut receipt }) = rx.recv().await {
            if receipt.is_closed() {
                continue;
            }
            let gateway_signal = item.signal();
            let result = tokio::select! {
                result = timeout(DELIVERY_TIMEOUT, self.send(&item, gateway_signal)) => {
                    match result {
                        Ok(result) => result,
                        Err(error) => {
                            self.client = None;
                            Err(error.into())
                        }
                    }
                }
                () = receipt.closed() => {
                    // A cancelled send may have written part or all of a frame.
                    self.client = None;
                    Err(anyhow::anyhow!("inbound stopped waiting for delivery"))
                }
            };
            let result = result.map_err(|e| {
                self.reporter.failed(gateway_signal);
                warn!(error = %e, signal = gateway_signal.name(), "scry sink could not confirm delivery");
                DeliveryUnavailable
            });
            if result.is_ok() {
                self.reporter.delivered(gateway_signal);
            }
            let _ = receipt.send(result);
        }
        info!("scry sink worker exiting (queue closed)");
    }

    async fn send(
        &mut self,
        item: &Fanout,
        gateway_signal: crate::metrics::GatewaySignal,
    ) -> anyhow::Result<()> {
        // Lazy connect comes before capability-dependent encoding. HelloAck can
        // change after any reconnect, so retaining the logical fan-out item is
        // what prevents an SL2 payload from being sent to a downgraded peer.
        self.reporter.attempt(gateway_signal);
        if self.client.is_none() {
            self.client = Some(self.connect().await.inspect_err(|_| {
                self.reporter.attempt_failed(gateway_signal);
            })?);
        }

        let batch_id = self.batch_id;
        self.batch_id += 1;
        let client = self.client.as_ref().unwrap();
        let mut frame = encode_item(
            item,
            client.supports_logs_v2(),
            client.supports_structured_metrics(),
            batch_id,
        )?
        .ok_or_else(|| anyhow::anyhow!("empty batch"))?;
        if let Ok(ack) = self
            .client
            .as_mut()
            .unwrap()
            .send_batch_confirmed(&mut frame)
            .await
        {
            return self.check_ack(ack, gateway_signal);
        }

        // Upstream likely restarted. One reconnect + format re-selection so a
        // changed HelloAck cannot make the retry use stale capabilities.
        self.reporter.attempt_failed(gateway_signal);
        self.reporter.retry(gateway_signal);
        self.reporter.attempt(gateway_signal);
        warn!("upstream send failed; reconnecting once");
        if let Err(e) = self.client.as_mut().unwrap().reconnect().await {
            self.reporter.attempt_failed(gateway_signal);
            self.client = None;
            return Err(e);
        }
        info!("reconnected to upstream ingest server");
        let client = self.client.as_ref().unwrap();
        let mut frame = encode_item(
            item,
            client.supports_logs_v2(),
            client.supports_structured_metrics(),
            batch_id,
        )?
        .ok_or_else(|| anyhow::anyhow!("empty batch"))?;
        let resend = self
            .client
            .as_mut()
            .unwrap()
            .send_batch_confirmed(&mut frame)
            .await;
        if resend.is_err() {
            self.reporter.attempt_failed(gateway_signal);
            self.client = None;
        }
        self.check_ack(resend?, gateway_signal)
    }

    fn check_ack(
        &self,
        ack: scry_proto::generated::BatchAck,
        signal: crate::metrics::GatewaySignal,
    ) -> anyhow::Result<()> {
        if ack.status != ACK_ACCEPTED {
            self.reporter.attempt_failed(signal);
            anyhow::bail!(
                "upstream did not accept batch (status {}, reason {})",
                ack.status,
                ack.reason_code
            );
        }
        Ok(())
    }

    /// Open a fresh session to the upstream ingest server.
    async fn connect(&self) -> anyhow::Result<Client> {
        Client::connect_with_protocol(
            &self.conn.addr,
            self.conn.agent_id,
            &self.conn.hostname,
            self.conn.signals,
            self.conn.resource_attrs.clone(),
            PROTOCOL_VERSION_V2,
            CAP_STRUCTURED_METRICS_V2 | CAP_LOGS_V2,
        )
        .await
    }
}

/// A `*Batch` re-encoded to its binschema payload plus the frame stamps derived
/// from its records.
struct EncodedBatch<'a> {
    signal: Signal,
    record_count: u32,
    ts_min: u64,
    ts_max: u64,
    payload: Cow<'a, [u8]>,
    requires_structured_metrics: bool,
}

impl EncodedBatch<'_> {
    fn into_frame(self, batch_id: u64) -> anyhow::Result<scry_proto::Frame> {
        let uncompressed_size = self.payload.len().try_into()?;
        let payload = zstd::encode_all(self.payload.as_ref(), ZSTD_LEVEL)
            .expect("zstd encode_all is infallible on in-memory input");
        Ok(build::batch(build::BatchArgs {
            session_id: 0,
            batch_id,
            signal: self.signal.as_u8(),
            ts_min_unix_nano: self.ts_min,
            ts_max_unix_nano: self.ts_max,
            record_count: self.record_count,
            compression: COMPRESSION_ZSTD,
            uncompressed_size,
            payload,
        }))
    }
}

/// Encode a fanned-out item under the current session's negotiated capabilities.
fn encode_item(
    item: &Fanout,
    supports_logs_v2: bool,
    supports_structured_metrics: bool,
    batch_id: u64,
) -> anyhow::Result<Option<scry_proto::Frame>> {
    let encoded = match item {
        Fanout::Logs(b) => match &b.canonical {
            Some(canonical) => {
                if !supports_logs_v2 {
                    anyhow::bail!("upstream did not negotiate logs v2; refusing lossy downgrade")
                }
                Some(EncodedBatch {
                    signal: Signal::Logs,
                    record_count: canonical.record_count,
                    ts_min: canonical.ts_min,
                    ts_max: canonical.ts_max,
                    payload: Cow::Borrowed(&canonical.payload),
                    requires_structured_metrics: false,
                })
            }
            None => encode_logs(&b.projection),
        },
        Fanout::Metrics(b) => encode_metrics(b),
        Fanout::StructuredMetrics(b) => encode_structured_metrics(b),
        Fanout::Traces(b) => encode_traces(b),
        Fanout::Profiles(b) => encode_profiles(b),
    };
    let Some(encoded) = encoded else {
        return Ok(None);
    };
    if encoded.requires_structured_metrics && !supports_structured_metrics {
        anyhow::bail!("upstream does not negotiate structured metrics v2");
    }
    encoded.into_frame(batch_id).map(Some)
}

fn encode_logs(b: &LogsBatch) -> Option<EncodedBatch<'_>> {
    let mut record_count = 0u32;
    let mut ts_min = u64::MAX;
    let mut ts_max = 0u64;
    for s in &b.streams {
        for e in &s.entries {
            record_count += 1;
            ts_min = ts_min.min(e.ts_unix_nano);
            ts_max = ts_max.max(e.ts_unix_nano);
        }
    }
    if record_count == 0 {
        return None;
    }
    Some(EncodedBatch {
        signal: Signal::Logs,
        record_count,
        ts_min,
        ts_max,
        payload: Cow::Owned(
            b.encode()
                .expect("LogsBatch encode is infallible for well-formed inputs"),
        ),
        requires_structured_metrics: false,
    })
}

fn point_timestamp(point: &scry_proto::generated::MetricPointV2) -> u64 {
    use scry_proto::generated::MetricPointV2Value;
    match &point.value {
        MetricPointV2Value::ScalarPointV2(value) => value.ts_unix_nano,
        MetricPointV2Value::HistogramPointV2(value) => value.ts_unix_nano,
        MetricPointV2Value::ExponentialHistogramPointV2(value) => value.ts_unix_nano,
        MetricPointV2Value::SummaryPointV2(value) => value.ts_unix_nano,
    }
}

fn encode_structured_metrics(b: &MetricsBatchV2) -> Option<EncodedBatch<'_>> {
    if b.points.is_empty() {
        return None;
    }
    if scry_proto::metrics_v2::validate_for_encode(b).is_err() {
        return None;
    }
    let mut ts_min = u64::MAX;
    let mut ts_max = 0;
    for point in &b.points {
        let timestamp = point_timestamp(point);
        ts_min = ts_min.min(timestamp);
        ts_max = ts_max.max(timestamp);
    }
    Some(EncodedBatch {
        signal: Signal::Metrics,
        record_count: b.points.len().try_into().ok()?,
        ts_min,
        ts_max,
        payload: Cow::Owned(b.encode().ok()?),
        requires_structured_metrics: true,
    })
}

fn encode_metrics(b: &MetricsBatch) -> Option<EncodedBatch<'_>> {
    if b.samples.is_empty() {
        return None;
    }
    let mut ts_min = u64::MAX;
    let mut ts_max = 0u64;
    for s in &b.samples {
        ts_min = ts_min.min(s.ts_unix_nano);
        ts_max = ts_max.max(s.ts_unix_nano);
    }
    Some(EncodedBatch {
        signal: Signal::Metrics,
        record_count: b.samples.len() as u32,
        ts_min,
        ts_max,
        payload: Cow::Owned(
            b.encode()
                .expect("MetricsBatch encode is infallible for well-formed inputs"),
        ),
        requires_structured_metrics: false,
    })
}

fn encode_traces(b: &TracesBatch) -> Option<EncodedBatch<'_>> {
    if b.spans.is_empty() {
        return None;
    }
    let mut ts_min = u64::MAX;
    let mut ts_max = 0u64;
    for s in &b.spans {
        ts_min = ts_min.min(s.start_unix_nano);
        ts_max = ts_max.max(s.end_unix_nano);
    }
    Some(EncodedBatch {
        signal: Signal::Traces,
        record_count: b.spans.len() as u32,
        ts_min,
        ts_max,
        payload: Cow::Owned(
            b.encode()
                .expect("TracesBatch encode is infallible for well-formed inputs"),
        ),
        requires_structured_metrics: false,
    })
}

fn encode_profiles(b: &ProfilesBatch) -> Option<EncodedBatch<'_>> {
    if b.samples.is_empty() {
        return None;
    }
    let mut ts_min = u64::MAX;
    let mut ts_max = 0u64;
    for s in &b.samples {
        ts_min = ts_min.min(s.ts_unix_nano);
        ts_max = ts_max.max(s.ts_unix_nano.saturating_add(s.duration_nano));
    }
    Some(EncodedBatch {
        signal: Signal::Profiles,
        record_count: b.samples.len() as u32,
        ts_min,
        ts_max,
        payload: Cow::Owned(
            b.encode()
                .expect("ProfilesBatch encode is infallible for well-formed inputs"),
        ),
        requires_structured_metrics: false,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use scry_proto::{
        framing::{read_frame, write_frame},
        generated::{
            DoubleValueV2Input, Frame, FrameMsg, LogEntry, LogStream, LogsBatchV2Input,
            MetricDescriptorV2, MetricNumberV2, MetricNumberV2Value, MetricPointV2,
            MetricPointV2Value, MetricsBatchV2Input, OpaqueLogRecordV2, ScalarPointV2Input,
        },
        metrics_v2::{MetricKind, Temporality},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
        net::TcpListener,
        sync::oneshot,
        time::{timeout, Duration},
    };

    use super::*;
    use crate::{
        metrics::{GatewaySignal, SinkKind, SinkReporter},
        sink::{CanonicalLogsBatch, LogsFanout},
    };

    fn projected_logs() -> LogsBatch {
        LogsBatch {
            streams: vec![LogStream {
                fingerprint: 17,
                labels: vec![],
                entries: vec![LogEntry {
                    ts_unix_nano: 123,
                    severity: 9,
                    body: "lossy projection".into(),
                    attributes: vec![],
                }],
            }],
        }
    }

    fn batch_payload(frame: scry_proto::Frame) -> (scry_proto::generated::Batch, Vec<u8>) {
        let FrameMsg::Batch(batch) = frame.msg else {
            panic!("expected Batch frame")
        };
        let payload = zstd::decode_all(batch.payload.as_slice()).unwrap();
        (batch, payload)
    }

    #[test]
    fn canonical_logs_use_exact_sl2_bytes_when_negotiated() {
        // Deliberately unlike the v1 projection: selecting/fabricating v1 would
        // make the byte-for-byte assertion fail.
        let canonical = LogsBatchV2Input {
            records: vec![OpaqueLogRecordV2 {
                value: b"opaque canonical record".to_vec(),
            }],
        }
        .encode()
        .unwrap();
        let item = Fanout::Logs(Arc::new(LogsFanout {
            projection: projected_logs(),
            canonical: Some(CanonicalLogsBatch {
                payload: canonical.clone(),
                record_count: 3,
                ts_min: 100,
                ts_max: 900,
            }),
        }));

        let frame = encode_item(&item, true, false, 42).unwrap().unwrap();
        let (batch, payload) = batch_payload(frame);
        assert_eq!(payload, canonical);
        assert_eq!(batch.batch_id, 42);
        assert_eq!(batch.signal, Signal::Logs.as_u8());
        assert_eq!(batch.record_count, 3);
        assert_eq!(batch.ts_min_unix_nano, 100);
        assert_eq!(batch.ts_max_unix_nano, 900);
        assert_eq!(batch.uncompressed_size as usize, payload.len());
    }

    #[test]
    fn mapped_otlp_payload_survives_scry_frame_compression() {
        let mapped = crate::otlp_logs::map_logs(crate::otlp_logs::sample_request(4));
        let item = Fanout::Logs(Arc::new(LogsFanout {
            projection: mapped.batch,
            canonical: Some(mapped.canonical),
        }));
        let frame = encode_item(&item, true, true, 43).unwrap().unwrap();
        let (_, payload) = batch_payload(frame);
        struct Count(u32);
        impl scry_proto::LogsV2Appender for Count {
            fn record(&mut self, _: scry_proto::CanonicalLogRecord<'_>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
        }
        let mut count = Count(0);
        scry_proto::decode_logs_batch_v2_into(
            &payload,
            scry_proto::LogsV2DecodeLimits::default(),
            &mut count,
        )
        .unwrap();
        assert_eq!(count.0, 4);
    }

    #[test]
    fn canonical_logs_without_negotiation_error_instead_of_falling_back_to_v1() {
        let projection = projected_logs();
        let projection_bytes = projection.encode().unwrap();
        let item = Fanout::Logs(Arc::new(LogsFanout {
            projection,
            canonical: Some(CanonicalLogsBatch {
                payload: b"canonical-only".to_vec(),
                record_count: 1,
                ts_min: 1,
                ts_max: 1,
            }),
        }));

        let error = encode_item(&item, false, true, 1).unwrap_err();
        assert!(error.to_string().contains("refusing lossy downgrade"));
        // Keep this explicit so the fixture itself proves that a usable v1
        // projection existed and was nevertheless not selected as a fallback.
        assert_ne!(projection_bytes, b"canonical-only");
    }

    #[test]
    fn v1_origin_logs_still_send_v1_without_logs_v2_capability() {
        let projection = projected_logs();
        let expected = projection.encode().unwrap();
        let item = Fanout::Logs(Arc::new(LogsFanout::v1(projection)));

        let frame = encode_item(&item, false, false, 7).unwrap().unwrap();
        let (batch, payload) = batch_payload(frame);
        assert_eq!(payload, expected);
        assert_eq!(batch.signal, Signal::Logs.as_u8());
        assert_eq!(batch.record_count, 1);
        assert_eq!(batch.ts_min_unix_nano, 123);
        assert_eq!(batch.ts_max_unix_nano, 123);
    }

    fn structured_metrics() -> MetricsBatchV2 {
        MetricsBatchV2Input {
            descriptors: vec![MetricDescriptorV2 {
                id: 5,
                name: "requests".into(),
                description: String::new(),
                unit: "1".into(),
                metric_kind: MetricKind::Gauge as u8,
                temporality: Temporality::Unspecified as u8,
                monotonic: 0,
                resource_attrs: vec![],
                scope_name: String::new(),
                scope_version: String::new(),
                scope_attrs: vec![],
            }],
            points: vec![MetricPointV2 {
                value: MetricPointV2Value::ScalarPointV2(
                    ScalarPointV2Input {
                        descriptor_id: 5,
                        start_unix_nano: 0,
                        ts_unix_nano: 456,
                        flags: 0,
                        attributes: vec![],
                        exemplars: vec![],
                        number: MetricNumberV2 {
                            value: MetricNumberV2Value::DoubleValueV2(
                                DoubleValueV2Input { value: 2.5 }.into(),
                            ),
                        },
                    }
                    .into(),
                ),
            }],
        }
        .into()
    }

    #[test]
    fn structured_metrics_remain_capability_gated() {
        let metrics = structured_metrics();
        let expected = metrics.encode().unwrap();
        let item = Fanout::StructuredMetrics(Arc::new(metrics));

        let error = encode_item(&item, true, false, 8).unwrap_err();
        assert!(error
            .to_string()
            .contains("does not negotiate structured metrics v2"));

        let frame = encode_item(&item, false, true, 8).unwrap().unwrap();
        let (batch, payload) = batch_payload(frame);
        assert_eq!(payload, expected);
        assert_eq!(batch.signal, Signal::Metrics.as_u8());
        assert_eq!(batch.record_count, 1);
        assert_eq!(batch.ts_min_unix_nano, 456);
        assert_eq!(batch.ts_max_unix_nano, 456);
    }

    async fn handshake(
        listener: &TcpListener,
        session_id: u64,
        capabilities: u32,
    ) -> (
        scry_proto::generated::Hello,
        BufReader<tokio::net::tcp::OwnedReadHalf>,
        BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    ) {
        let (stream, _) = listener.accept().await.unwrap();
        let (rd, wr) = stream.into_split();
        let mut rd = BufReader::new(rd);
        let mut wr = BufWriter::new(wr);
        let hello = match read_frame::<Frame, _>(&mut rd).await.unwrap().msg {
            FrameMsg::Hello(hello) => hello,
            other => panic!("expected Hello, got {other:?}"),
        };
        write_frame(
            &mut wr,
            &build::hello_ack(build::HelloAckArgs {
                protocol_version: PROTOCOL_VERSION_V2,
                writer_id: "sink-test",
                session_id,
                capabilities,
                suggested_batch_bytes: 0,
                max_batch_bytes: 0,
                max_inflight_batches: 8,
            }),
        )
        .await
        .unwrap();
        wr.flush().await.unwrap();
        (hello, rd, wr)
    }

    #[tokio::test]
    async fn remote_write_and_otlp_require_upstream_acceptance() {
        use axum::{
            body::Body,
            http::{Request, StatusCode},
        };
        use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceService;
        use prost::Message;
        use tonic::codegen::Service;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sink = ScrySink::spawn(
            ScryConnect {
                addr: listener.local_addr().unwrap().to_string(),
                agent_id: [1; 16],
                hostname: "delivery-test".into(),
                signals: crate::sink::ACCEPT_ALL,
                resource_attrs: vec![],
            },
            2,
            None,
        );
        let state = crate::AppState::new(vec![sink]);
        let mut app = crate::router(state.clone());
        let remote_write = || {
            use crate::promwrite::{Label, Sample, TimeSeries, WriteRequest};
            let payload = WriteRequest {
                timeseries: vec![TimeSeries {
                    labels: vec![Label {
                        name: "__name__".into(),
                        value: "requests_total".into(),
                    }],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 123,
                    }],
                }],
            };
            Request::post("/api/v1/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .header("x-prometheus-remote-write-version", "0.1.0")
                .body(Body::from(
                    snap::raw::Encoder::new()
                        .compress_vec(&payload.encode_to_vec())
                        .unwrap(),
                ))
                .unwrap()
        };
        let traces = || {
            Request::post("/v1/traces")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(crate::otlp::sample_request(1).encode_to_vec()))
                .unwrap()
        };
        let upstream = tokio::spawn(async move {
            let (_, mut rd, mut wr) = handshake(&listener, 11, CAP_STRUCTURED_METRICS_V2).await;
            for status in [ACK_ACCEPTED, scry_proto::constants::ACK_THROTTLED] {
                let frame = read_frame::<Frame, _>(&mut rd).await.unwrap();
                let (batch, _) = batch_payload(frame);
                write_frame(
                    &mut wr,
                    &build::batch_ack(11, batch.batch_id, status, 0, 0, ""),
                )
                .await
                .unwrap();
                wr.flush().await.unwrap();
            }
        });
        assert_eq!(
            app.call(remote_write()).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            app.call(traces()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        upstream.await.unwrap();

        // The same listeners remain available to send a retryable response
        // after the ingest listener has shut down.
        assert_eq!(
            app.call(remote_write()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            app.call(traces()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let grpc = crate::otlp_grpc::OtlpTraceService::new(state);
        assert_eq!(
            grpc.export(tonic::Request::new(crate::otlp::sample_request(1)))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
    }

    #[tokio::test]
    async fn reconnect_downgrade_does_not_write_stale_sl2_and_requests_both_capabilities() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (closed_tx, closed_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (first_hello, first_rd, first_wr) =
                handshake(&listener, 71, CAP_STRUCTURED_METRICS_V2 | CAP_LOGS_V2).await;
            assert_eq!(first_hello.protocol_version, PROTOCOL_VERSION_V2);
            assert_eq!(
                first_hello.capabilities,
                CAP_STRUCTURED_METRICS_V2 | CAP_LOGS_V2
            );
            // Close before any batch so the client's reader reports EOF and
            // the sink takes its reconnect/re-encode path.
            drop(first_rd);
            drop(first_wr);
            closed_tx.send(()).unwrap();

            let (second_hello, mut second_rd, _second_wr) =
                handshake(&listener, 72, CAP_STRUCTURED_METRICS_V2).await;
            assert_eq!(
                second_hello.capabilities,
                CAP_STRUCTURED_METRICS_V2 | CAP_LOGS_V2
            );
            // A stale pre-reconnect SL2 frame would be observable here. The
            // downgraded HelloAck must instead make re-encoding fail locally.
            let mut byte = [0];
            assert_eq!(
                timeout(Duration::from_secs(5), second_rd.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });

        let mut sink = ScrySink::new(
            ScryConnect {
                addr,
                agent_id: [3; 16],
                hostname: "sink-test".into(),
                signals: scry_proto::constants::SIGNAL_BIT_LOGS,
                resource_attrs: vec![],
            },
            SinkReporter::new(None, SinkKind::Scry),
        );
        let item = Fanout::Logs(Arc::new(LogsFanout {
            projection: projected_logs(),
            canonical: Some(CanonicalLogsBatch {
                payload: b"SL2 retry must not leak".to_vec(),
                record_count: 1,
                ts_min: 123,
                ts_max: 123,
            }),
        }));

        // Establish the first negotiated session, then wait until the mock has
        // closed it before asking the sink to write.
        sink.client = Some(sink.connect().await.unwrap());
        closed_rx.await.unwrap();
        let error = sink.send(&item, GatewaySignal::Logs).await.unwrap_err();
        assert!(error.to_string().contains("refusing lossy downgrade"));
        drop(sink);
        server.await.unwrap();
    }
}
