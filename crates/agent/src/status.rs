use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::json;

#[derive(Debug)]
pub struct AgentRuntimeStats {
    started: Instant,
    pub log_batches: u64,
    pub metric_batches: u64,
    pub profile_batches: u64,
    pub log_records: u64,
    pub metric_samples: u64,
    pub profile_blobs: u64,
    pub log_uncompressed_bytes: u64,
    pub metric_uncompressed_bytes: u64,
    pub profile_uncompressed_bytes: u64,
    pub log_compressed_bytes: u64,
    pub metric_compressed_bytes: u64,
    pub profile_compressed_bytes: u64,
    pub reconnect_attempts: u64,
    pub reconnect_successes: u64,
    pub status_send_failures: u64,
    pub malformed_metric_lines: u64,
    pub last_send_unix_ms: Option<u64>,
}

impl Default for AgentRuntimeStats {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            log_batches: 0,
            metric_batches: 0,
            profile_batches: 0,
            log_records: 0,
            metric_samples: 0,
            profile_blobs: 0,
            log_uncompressed_bytes: 0,
            metric_uncompressed_bytes: 0,
            profile_uncompressed_bytes: 0,
            log_compressed_bytes: 0,
            metric_compressed_bytes: 0,
            profile_compressed_bytes: 0,
            reconnect_attempts: 0,
            reconnect_successes: 0,
            status_send_failures: 0,
            malformed_metric_lines: 0,
            last_send_unix_ms: None,
        }
    }
}

pub struct SnapshotInputs<'a> {
    pub node: &'a str,
    pub server_addr: &'a str,
    pub log_pending_records: u32,
    pub log_pending_bytes: usize,
    pub metric_pending_samples: u32,
    pub metric_pending_bytes: usize,
    pub log_queue_remaining: usize,
    pub metric_queue_remaining: usize,
    pub profile_queue_remaining: usize,
    pub log_dropped: u64,
    pub metric_dropped: u64,
    pub profile_pull_failures: u64,
    pub profile_backpressure_drops: u64,
    pub profile_targets: usize,
    pub scrape: &'a super::scrape::ScrapeStats,
}

impl AgentRuntimeStats {
    pub fn record_log_batch(&mut self, records: u32, uncompressed: u32, compressed: usize) {
        self.log_batches += 1;
        self.log_records += u64::from(records);
        self.log_uncompressed_bytes += u64::from(uncompressed);
        self.log_compressed_bytes += compressed as u64;
        self.last_send_unix_ms = Some(unix_ms());
    }

    pub fn record_metric_batch(&mut self, samples: u32, uncompressed: u32, compressed: usize) {
        self.metric_batches += 1;
        self.metric_samples += u64::from(samples);
        self.metric_uncompressed_bytes += u64::from(uncompressed);
        self.metric_compressed_bytes += compressed as u64;
        self.last_send_unix_ms = Some(unix_ms());
    }

    pub fn record_profile_batch(&mut self, blobs: u32, uncompressed: u32, compressed: usize) {
        self.profile_batches += 1;
        self.profile_blobs += u64::from(blobs);
        self.profile_uncompressed_bytes += u64::from(uncompressed);
        self.profile_compressed_bytes += compressed as u64;
        self.last_send_unix_ms = Some(unix_ms());
    }

    pub fn snapshot(&self, inputs: SnapshotInputs<'_>) -> serde_json::Value {
        let log_depth = super::LOG_QUEUE_CAPACITY.saturating_sub(inputs.log_queue_remaining);
        let metrics_depth =
            super::METRICS_QUEUE_CAPACITY.saturating_sub(inputs.metric_queue_remaining);
        let profile_depth =
            super::PROFILE_QUEUE_CAPACITY.saturating_sub(inputs.profile_queue_remaining);
        json!({
            "role": "agent",
            "instance_id": format!("agent/{}", inputs.node),
            "addr": inputs.node,
            "version": env!("CARGO_PKG_VERSION"),
            "now_unix_ms": unix_ms(),
            "uptime_secs": self.started.elapsed().as_secs_f64(),
            "rss_kib": rss_kib(),
            "data": {
                "server_addr": inputs.server_addr,
                "log_batches": self.log_batches,
                "metric_batches": self.metric_batches,
                "profile_batches": self.profile_batches,
                "log_records": self.log_records,
                "metric_samples": self.metric_samples,
                "profile_blobs": self.profile_blobs,
                "log_uncompressed_bytes": self.log_uncompressed_bytes,
                "metric_uncompressed_bytes": self.metric_uncompressed_bytes,
                "profile_uncompressed_bytes": self.profile_uncompressed_bytes,
                "log_compressed_bytes": self.log_compressed_bytes,
                "metric_compressed_bytes": self.metric_compressed_bytes,
                "profile_compressed_bytes": self.profile_compressed_bytes,
                "log_dropped": inputs.log_dropped,
                "metric_dropped": inputs.metric_dropped,
                "profile_pull_failures": inputs.profile_pull_failures,
                "profile_backpressure_drops": inputs.profile_backpressure_drops,
                "profile_targets": inputs.profile_targets,
                "log_pending_records": inputs.log_pending_records,
                "log_pending_bytes": inputs.log_pending_bytes,
                "metric_pending_samples": inputs.metric_pending_samples,
                "metric_pending_bytes": inputs.metric_pending_bytes,
                "log_queue_depth": log_depth,
                "log_queue_capacity": super::LOG_QUEUE_CAPACITY,
                "metric_queue_depth": metrics_depth,
                "metric_queue_capacity": super::METRICS_QUEUE_CAPACITY,
                "profile_queue_depth": profile_depth,
                "profile_queue_capacity": super::PROFILE_QUEUE_CAPACITY,
                "reconnect_attempts": self.reconnect_attempts,
                "reconnect_successes": self.reconnect_successes,
                "status_send_failures": self.status_send_failures,
                "malformed_metric_lines": self.malformed_metric_lines,
                "scrape": inputs.scrape.snapshot(),
                "last_send_unix_ms": self.last_send_unix_ms,
            }
        })
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_has_stable_host_identity_and_runtime_counts() {
        let mut stats = AgentRuntimeStats::default();
        stats.record_metric_batch(12, 300, 100);
        stats.reconnect_attempts = 2;
        stats.reconnect_successes = 1;
        let snapshot = stats.snapshot(SnapshotInputs {
            node: "worker-1",
            server_addr: "ingest:4000",
            log_pending_records: 3,
            log_pending_bytes: 90,
            metric_pending_samples: 4,
            metric_pending_bytes: 120,
            log_queue_remaining: super::super::LOG_QUEUE_CAPACITY - 2,
            metric_queue_remaining: super::super::METRICS_QUEUE_CAPACITY - 1,
            profile_queue_remaining: super::super::PROFILE_QUEUE_CAPACITY,
            log_dropped: 5,
            metric_dropped: 6,
            profile_pull_failures: 2,
            profile_backpressure_drops: 1,
            profile_targets: 3,
            scrape: &Default::default(),
        });
        assert_eq!(snapshot["instance_id"], "agent/worker-1");
        assert_eq!(snapshot["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(snapshot["data"]["metric_samples"], 12);
        assert_eq!(snapshot["data"]["metric_queue_depth"], 1);
        assert_eq!(snapshot["data"]["reconnect_attempts"], 2);
        assert_eq!(snapshot["data"]["scrape"]["failing_targets"], 0);
    }
}
