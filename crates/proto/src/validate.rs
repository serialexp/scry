//! Checked wire-length validation for binschema-generated v1 batch types.
//!
//! Binschema's generated encoders currently cast `usize` lengths with `as u8`
//! and `as u16`. Any string or vector exceeding its wire prefix width would
//! otherwise silently truncate its length prefix while still writing all bytes,
//! producing a corrupted payload that fails decoding downstream.
//!
//! Callers should sanitize untrusted/external inputs (such as >255-byte
//! Kubernetes label keys) with [`truncate_utf8_bytes`] and encode batches
//! through the `encode_*_checked` helpers here.

use thiserror::Error;

use crate::generated::{LabelPair, LogsBatch, MetricsBatch, ProfilesBatch, TracesBatch};

/// Maximum UTF-8 byte length of a [`LabelPair::key`] (`u8` wire length prefix).
pub const MAX_LABEL_KEY_BYTES: usize = u8::MAX as usize;

/// Maximum UTF-8 byte length of a [`LabelPair::value`] (`u16` wire length prefix).
pub const MAX_LABEL_VALUE_BYTES: usize = u16::MAX as usize;

/// Maximum length for any `u8`-length-prefixed wire field.
pub const MAX_WIRE_U8_LEN: usize = u8::MAX as usize;

/// Maximum length for any `u16`-length-prefixed wire field.
pub const MAX_WIRE_U16_LEN: usize = u16::MAX as usize;

/// Error returned when a batch field exceeds its binschema wire length prefix.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WireEncodeError {
    #[error("{field} length {len} exceeds wire maximum {max}")]
    LengthOverflow {
        field: &'static str,
        len: usize,
        max: usize,
    },
    #[error("binschema encode failed: {0}")]
    Encode(String),
}

/// Truncate `s` to at most `max_bytes` bytes without splitting a UTF-8 codepoint.
pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Sanitize a single [`LabelPair`] in place so its key and value fit the wire
/// `u8` / `u16` length prefixes without splitting UTF-8 characters.
pub fn sanitize_label_pair(pair: &mut LabelPair) {
    if pair.key.len() > MAX_LABEL_KEY_BYTES {
        let end = truncate_utf8_bytes(&pair.key, MAX_LABEL_KEY_BYTES).len();
        pair.key.truncate(end);
    }
    if pair.value.len() > MAX_LABEL_VALUE_BYTES {
        let end = truncate_utf8_bytes(&pair.value, MAX_LABEL_VALUE_BYTES).len();
        pair.value.truncate(end);
    }
}

fn check_len(field: &'static str, len: usize, max: usize) -> Result<(), WireEncodeError> {
    if len > max {
        Err(WireEncodeError::LengthOverflow { field, len, max })
    } else {
        Ok(())
    }
}

pub fn validate_label_pair(pair: &LabelPair) -> Result<(), WireEncodeError> {
    check_len("label.key", pair.key.len(), MAX_LABEL_KEY_BYTES)?;
    check_len("label.value", pair.value.len(), MAX_LABEL_VALUE_BYTES)
}

fn validate_labels(
    field: &'static str,
    labels: &[LabelPair],
    max_items: usize,
) -> Result<(), WireEncodeError> {
    check_len(field, labels.len(), max_items)?;
    for pair in labels {
        validate_label_pair(pair)?;
    }
    Ok(())
}

pub fn validate_logs_batch(batch: &LogsBatch) -> Result<(), WireEncodeError> {
    check_len("logs.streams", batch.streams.len(), u32::MAX as usize)?;
    for stream in &batch.streams {
        validate_labels("log_stream.labels", &stream.labels, MAX_WIRE_U16_LEN)?;
        check_len(
            "log_stream.entries",
            stream.entries.len(),
            u32::MAX as usize,
        )?;
        for entry in &stream.entries {
            check_len("log_entry.body", entry.body.len(), u32::MAX as usize)?;
            validate_labels("log_entry.attributes", &entry.attributes, MAX_WIRE_U16_LEN)?;
        }
    }
    Ok(())
}

pub fn encode_logs_batch_checked(batch: &LogsBatch) -> Result<Vec<u8>, WireEncodeError> {
    validate_logs_batch(batch)?;
    batch
        .encode()
        .map_err(|e| WireEncodeError::Encode(e.to_string()))
}

pub fn validate_metrics_batch(batch: &MetricsBatch) -> Result<(), WireEncodeError> {
    check_len("metrics.series", batch.series.len(), u32::MAX as usize)?;
    check_len("metrics.samples", batch.samples.len(), u32::MAX as usize)?;
    for series in &batch.series {
        validate_labels("series.labels", &series.labels, MAX_WIRE_U16_LEN)?;
    }
    Ok(())
}

pub fn encode_metrics_batch_checked(batch: &MetricsBatch) -> Result<Vec<u8>, WireEncodeError> {
    validate_metrics_batch(batch)?;
    batch
        .encode()
        .map_err(|e| WireEncodeError::Encode(e.to_string()))
}

pub fn validate_traces_batch(batch: &TracesBatch) -> Result<(), WireEncodeError> {
    check_len("traces.resources", batch.resources.len(), MAX_WIRE_U16_LEN)?;
    for resource in &batch.resources {
        validate_labels("resource.labels", &resource.labels, MAX_WIRE_U16_LEN)?;
    }
    check_len("traces.scopes", batch.scopes.len(), MAX_WIRE_U16_LEN)?;
    for scope in &batch.scopes {
        check_len("scope.name", scope.name.len(), MAX_WIRE_U8_LEN)?;
        check_len("scope.version", scope.version.len(), MAX_WIRE_U8_LEN)?;
    }
    check_len("traces.spans", batch.spans.len(), u32::MAX as usize)?;
    for span in &batch.spans {
        check_len("span.name", span.name.len(), MAX_WIRE_U16_LEN)?;
        check_len(
            "span.status_message",
            span.status_message.len(),
            MAX_WIRE_U16_LEN,
        )?;
        validate_labels("span.attributes", &span.attributes, MAX_WIRE_U16_LEN)?;
        check_len("span.events", span.events.len(), MAX_WIRE_U16_LEN)?;
        for event in &span.events {
            check_len("span_event.name", event.name.len(), MAX_WIRE_U16_LEN)?;
            validate_labels("span_event.attributes", &event.attributes, MAX_WIRE_U8_LEN)?;
        }
        check_len("span.links", span.links.len(), MAX_WIRE_U8_LEN)?;
        for link in &span.links {
            validate_labels("span_link.attributes", &link.attributes, MAX_WIRE_U8_LEN)?;
        }
    }
    Ok(())
}

pub fn encode_traces_batch_checked(batch: &TracesBatch) -> Result<Vec<u8>, WireEncodeError> {
    validate_traces_batch(batch)?;
    batch
        .encode()
        .map_err(|e| WireEncodeError::Encode(e.to_string()))
}

pub fn validate_profiles_batch(batch: &ProfilesBatch) -> Result<(), WireEncodeError> {
    check_len("profiles.samples", batch.samples.len(), u32::MAX as usize)?;
    for sample in &batch.samples {
        validate_labels("profile.labels", &sample.labels, MAX_WIRE_U16_LEN)?;
        check_len("profile.data", sample.data.len(), u32::MAX as usize)?;
    }
    Ok(())
}

pub fn encode_profiles_batch_checked(batch: &ProfilesBatch) -> Result<Vec<u8>, WireEncodeError> {
    validate_profiles_batch(batch)?;
    batch
        .encode()
        .map_err(|e| WireEncodeError::Encode(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generated::{LogEntry, LogStream, ResourceEntry, ScopeEntry};

    #[test]
    fn truncate_utf8_bytes_respects_char_boundaries() {
        let s = "a🦀b"; // 1 + 4 + 1 = 6 bytes
        assert_eq!(truncate_utf8_bytes(s, 6), "a🦀b");
        assert_eq!(truncate_utf8_bytes(s, 5), "a🦀");
        assert_eq!(truncate_utf8_bytes(s, 4), "a");
        assert_eq!(truncate_utf8_bytes(s, 1), "a");
        assert_eq!(truncate_utf8_bytes(s, 0), "");
    }

    #[test]
    fn rejects_oversized_label_key_before_u8_truncation() {
        let batch = LogsBatch {
            streams: vec![LogStream {
                fingerprint: 1,
                labels: vec![LabelPair {
                    key: "k".repeat(300),
                    value: "v".into(),
                }],
                entries: vec![LogEntry {
                    ts_unix_nano: 1,
                    severity: 9,
                    body: "hi".into(),
                    attributes: vec![],
                }],
            }],
        };
        assert!(matches!(
            encode_logs_batch_checked(&batch),
            Err(WireEncodeError::LengthOverflow {
                field: "label.key",
                len: 300,
                max: 255,
            })
        ));
    }

    #[test]
    fn rejects_oversized_traces_resources_before_u16_truncation() {
        let batch = TracesBatch {
            resources: vec![ResourceEntry { labels: vec![] }; MAX_WIRE_U16_LEN + 1],
            scopes: vec![ScopeEntry {
                name: "s".into(),
                version: "1".into(),
            }],
            spans: vec![],
        };
        assert!(matches!(
            encode_traces_batch_checked(&batch),
            Err(WireEncodeError::LengthOverflow {
                field: "traces.resources",
                len: 65536,
                max: 65535,
            })
        ));
    }
}
