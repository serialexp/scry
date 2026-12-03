//! OTLP/HTTP protobuf trace ingest: `POST /v1/traces`
//! (`Content-Type: application/x-protobuf`).
//!
//! Decodes an `ExportTraceServiceRequest`, maps it to our `TracesBatch`, and
//! forwards it upstream. OTel resource attributes are carried through to
//! `ResourceEntry.labels` **verbatim** (keys preserved) so the traces block's
//! promoted columns (`service.name`, `service.namespace`,
//! `deployment.environment[.name]`) populate from the Map.

use axum::{body::Bytes, extract::State, http::HeaderMap, response::Response};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use scry_proto::generated::{ResourceEntry, ScopeEntry, Span, SpanEvent, SpanLink, TracesBatch};

use crate::{
    otlp_common::{decode_request, encode_response, http_export_error, kv_to_labels},
    sink::{http_delivery_error, AppState},
};

/// Handle one OTLP/HTTP trace export (protobuf or JSON, optionally gzip-compressed).
pub async fn handle(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Response> {
    let (req, encoding) = decode_request::<ExportTraceServiceRequest>(&headers, body)
        .inspect_err(|_| {
            if let Some(metrics) = state.metrics() {
                metrics.inbound_rejected(crate::metrics::Inbound::OtlpHttp);
            }
        })
        .map_err(|(status, message)| http_export_error(status, message))?;
    accept(&state, req).await.map_err(|error| {
        if let Some(metrics) = state.metrics() {
            metrics.inbound_rejected(crate::metrics::Inbound::OtlpHttp);
        }
        let (status, message) = http_delivery_error(error);
        http_export_error(status, message)
    })?;
    if let Some(metrics) = state.metrics() {
        metrics.inbound_accepted(crate::metrics::Inbound::OtlpHttp);
    }
    Ok(encode_response(
        &ExportTraceServiceResponse::default(),
        encoding,
    ))
}

/// Accept one decoded OTLP trace export from either HTTP or gRPC.
///
/// Both transports deliberately converge here so mapping, empty-batch handling,
/// and delivery handling cannot drift.
pub async fn accept(state: &AppState, req: ExportTraceServiceRequest) -> anyhow::Result<()> {
    state.offer_traces(map_traces(req)).await
}

/// Pure mapping: OTLP `ExportTraceServiceRequest` → our `TracesBatch`.
///
/// One `ResourceEntry` per `ResourceSpans` and one `ScopeEntry` per `ScopeSpans`
/// (no dedup in v0 — correctness over dictionary size). Span scalar fields map
/// directly; OTel enum ids (`SpanKind` 0–5, `StatusCode` 0–2) fit our `u8`s;
/// attribute `AnyValue`s are stringified into `LabelPair`s.
pub fn map_traces(req: ExportTraceServiceRequest) -> TracesBatch {
    let mut resources: Vec<ResourceEntry> = Vec::new();
    let mut scopes: Vec<ScopeEntry> = Vec::new();
    let mut spans: Vec<Span> = Vec::new();

    for rs in req.resource_spans {
        let resource_idx = resources.len() as u16;
        let labels = rs
            .resource
            .map(|r| kv_to_labels(&r.attributes))
            .unwrap_or_default();
        resources.push(ResourceEntry { labels });

        for ss in rs.scope_spans {
            let scope_idx = scopes.len() as u16;
            let (name, version) = ss.scope.map(|s| (s.name, s.version)).unwrap_or_default();
            scopes.push(ScopeEntry { name, version });

            for sp in ss.spans {
                let parent_span_id = if sp.parent_span_id.is_empty() {
                    None
                } else {
                    Some(sp.parent_span_id)
                };
                let (status_code, status_message) = match sp.status {
                    Some(s) => (s.code as u8, s.message),
                    None => (0, String::new()),
                };

                spans.push(Span {
                    resource_idx,
                    scope_idx,
                    trace_id: sp.trace_id,
                    span_id: sp.span_id,
                    parent_span_id,
                    name: sp.name,
                    kind: sp.kind as u8,
                    start_unix_nano: sp.start_time_unix_nano,
                    end_unix_nano: sp.end_time_unix_nano,
                    status_code,
                    status_message,
                    attributes: kv_to_labels(&sp.attributes),
                    events: sp
                        .events
                        .into_iter()
                        .map(|e| SpanEvent {
                            ts_unix_nano: e.time_unix_nano,
                            name: e.name,
                            attributes: kv_to_labels(&e.attributes),
                        })
                        .collect(),
                    links: sp
                        .links
                        .into_iter()
                        .map(|l| SpanLink {
                            trace_id: l.trace_id,
                            span_id: l.span_id,
                            attributes: kv_to_labels(&l.attributes),
                        })
                        .collect(),
                });
            }
        }
    }

    TracesBatch {
        resources,
        scopes,
        spans,
    }
}

/// Build a sample OTLP request with `n_spans` spans under one resource + scope.
/// Used by the probe binary and the mapping tests. Resource carries the three
/// OTel discovery attributes so the promoted columns are exercised.
pub fn sample_request(n_spans: usize) -> ExportTraceServiceRequest {
    use opentelemetry_proto::tonic::{
        common::v1::{any_value::Value, AnyValue, InstrumentationScope, KeyValue},
        resource::v1::Resource,
        trace::v1::{
            span::{Event, Link, SpanKind},
            status::StatusCode,
            ResourceSpans, ScopeSpans, Span, Status,
        },
    };

    fn str_attr(key: &str, val: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(Value::StringValue(val.to_string())),
            }),
            ..Default::default()
        }
    }

    let resource = Resource {
        attributes: vec![
            str_attr("service.name", "api"),
            str_attr("service.namespace", "shop"),
            str_attr("deployment.environment", "prod"),
            str_attr("host.name", "host-1"),
        ],
        ..Default::default()
    };

    let scope = InstrumentationScope {
        name: "scry.gateway.probe".to_string(),
        version: "0.1.0".to_string(),
        ..Default::default()
    };

    let trace_id = vec![0x11u8; 16];
    let root_span_id = vec![0x22u8; 8];

    let mut spans = Vec::with_capacity(n_spans);
    for i in 0..n_spans {
        let is_root = i == 0;
        let span_id = if is_root {
            root_span_id.clone()
        } else {
            vec![(0x30 + i) as u8; 8]
        };
        let start = 1_700_000_000_000_000_000u64 + (i as u64) * 1_000_000;
        spans.push(Span {
            trace_id: trace_id.clone(),
            span_id,
            parent_span_id: if is_root {
                vec![]
            } else {
                root_span_id.clone()
            },
            name: format!("op.{i}"),
            kind: SpanKind::Server as i32,
            start_time_unix_nano: start,
            end_time_unix_nano: start + 5_000_000,
            attributes: vec![str_attr("http.method", "GET")],
            events: vec![Event {
                time_unix_nano: start + 1_000_000,
                name: "checkpoint".to_string(),
                attributes: vec![str_attr("phase", "mid")],
                ..Default::default()
            }],
            links: vec![Link {
                trace_id: trace_id.clone(),
                span_id: root_span_id.clone(),
                ..Default::default()
            }],
            status: Some(Status {
                message: String::new(),
                code: StatusCode::Ok as i32,
            }),
            ..Default::default()
        });
    }

    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource),
            scope_spans: vec![ScopeSpans {
                scope: Some(scope),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::{
        common::v1::{any_value::Value, AnyValue, KeyValue},
        trace::v1::Status,
    };

    fn attr(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue {
                value: Some(Value::StringValue(value.into())),
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn fanout_redacts_trace_maps_without_scanning_free_text() {
        let mut request = sample_request(1);
        let resource = request.resource_spans[0].resource.as_mut().unwrap();
        resource
            .attributes
            .push(attr("Authorization", "Bearer secret"));
        resource.attributes.push(attr("region", "ordinary"));
        let span = &mut request.resource_spans[0].scope_spans[0].spans[0];
        span.name = "password remains in span name".into();
        span.attributes.push(attr("password", "secret"));
        span.events[0].name = "cookie remains in event name".into();
        span.events[0].attributes.push(attr("Cookie", "secret"));
        span.links[0].attributes.push(attr("api_key", "secret"));
        span.status = Some(Status {
            message: "token remains in status text".into(),
            code: 2,
        });

        let (tx, rx) = tokio::sync::oneshot::channel();
        let sink = crate::sink::spawn_sink(
            "capture",
            scry_proto::constants::SIGNAL_BIT_TRACES,
            1,
            move |mut input| async move {
                assert!(tx.send(input.recv().await.unwrap()).is_ok());
            },
        );
        let state = AppState::new(vec![sink]);
        accept(&state, request).await.unwrap();
        drop(state);
        let crate::sink::Fanout::Traces(batch) = rx.await.unwrap() else {
            panic!("expected traces fanout");
        };

        let resource = &batch.resources[0];
        assert_eq!(
            resource
                .labels
                .iter()
                .find(|pair| pair.key == "Authorization")
                .unwrap()
                .value,
            scry_proto::redaction::REDACTED
        );
        assert_eq!(
            resource
                .labels
                .iter()
                .find(|pair| pair.key == "region")
                .unwrap()
                .value,
            "ordinary"
        );
        let span = &batch.spans[0];
        assert_eq!(span.name, "password remains in span name");
        assert_eq!(span.status_message, "token remains in status text");
        assert_eq!(
            span.attributes.last().unwrap().value,
            scry_proto::redaction::REDACTED
        );
        assert_eq!(span.events[0].name, "cookie remains in event name");
        assert_eq!(
            span.events[0]
                .attributes
                .iter()
                .find(|pair| pair.key == "Cookie")
                .unwrap()
                .value,
            scry_proto::redaction::REDACTED
        );
        assert_eq!(
            span.links[0]
                .attributes
                .iter()
                .find(|pair| pair.key == "api_key")
                .unwrap()
                .value,
            scry_proto::redaction::REDACTED
        );
    }
}
