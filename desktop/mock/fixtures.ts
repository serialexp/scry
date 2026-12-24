//! Deterministic fixtures and Arrow IPC table builders for the mock Scry API.
//!
//! Used by both `bun run dev:mock` (local UI development without Rust daemons)
//! and the Playwright browser E2E suite.

import {
  Binary,
  Field,
  Map_,
  Struct,
  Table,
  Utf8,
  makeVector,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";

import type { MonitorSummary } from "../src/alertStore";
import type { DashboardDocument } from "../src/dashboards";
import type { Delivery, DeliveryCount, DeliveryDetail } from "../src/deliveryStore";
import type { NotificationTargetView } from "../src/notificationTargetStore";
import type { FleetInstance, Issue, OccurrenceSummary } from "../src/protocol/client";
import type { Silence } from "../src/silenceStore";
import type { TargetInfo } from "../src/store";

export const MOCK_PASSWORD = "scry-test-password";

export const MOCK_TARGETS: TargetInfo[] = [
  {
    id: "home",
    label: "home (mock)",
    live: true,
    alerts: true,
    alert_mutations: true,
  },
  {
    id: "staging",
    label: "staging (read-only alerts)",
    live: false,
    alerts: true,
    alert_mutations: false,
  },
];

export const SEED_TRACE_ID_HEX = "0123456789abcdef0123456789abcdef";
export const SEED_TRACE_ID_2_HEX = "fedcba9876543210fedcba9876543210";

export function hexToBytes(hex: string): Uint8Array {
  const clean = hex.replace(/-/g, "");
  const out = new Uint8Array(clean.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(clean.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

const STRING_MAP_TYPE = new Map_(
  new Field(
    "entries",
    new Struct<{ key: Utf8; value: Utf8 }>([
      new Field("key", new Utf8(), false),
      new Field("value", new Utf8(), true),
    ]),
    false,
  ),
);

function mapColumn(entries: [string, string][][]) {
  return vectorFromArray(
    entries.map((pairs) => new Map(pairs)),
    STRING_MAP_TYPE,
  );
}

export interface FixtureLogRow {
  tsUnixNano: bigint;
  severity: number;
  body: string;
  labels: [string, string][];
  attributes: [string, string][];
}

export function buildSeedLogs(nowMs = Date.now()): FixtureLogRow[] {
  const baseNs = BigInt(nowMs) * 1_000_000n;
  const min = 60_000_000_000n;
  return [
    {
      tsUnixNano: baseNs - 9n * min,
      severity: 9, // INFO
      body: "POST /v1/checkout accepted order_id=ord_98412",
      labels: [["service", "api"], ["env", "prod"], ["host", "app-1"]],
      attributes: [["http.method", "POST"], ["http.status_code", "200"], ["trace_id", SEED_TRACE_ID_HEX]],
    },
    {
      tsUnixNano: baseNs - 7n * min,
      severity: 13, // WARN
      body: "Slow downstream response from inventory service (412ms)",
      labels: [["service", "api"], ["env", "prod"], ["host", "app-1"]],
      attributes: [["http.route", "/v1/checkout"], ["latency_ms", "412"], ["trace_id", SEED_TRACE_ID_HEX]],
    },
    {
      tsUnixNano: baseNs - 5n * min,
      severity: 17, // ERROR
      body: "TypeError: Cannot read properties of undefined (reading 'reservationId')",
      labels: [["service", "api"], ["env", "prod"], ["host", "app-1"]],
      attributes: [["error.type", "TypeError"], ["trace_id", SEED_TRACE_ID_HEX]],
    },
    {
      tsUnixNano: baseNs - 4n * min,
      severity: 9, // INFO
      body: "Batch flush completed: 1420 records written to L0 block",
      labels: [["service", "ingester"], ["env", "prod"], ["host", "app-2"]],
      attributes: [["block_level", "0"], ["records", "1420"]],
    },
    {
      tsUnixNano: baseNs - 3n * min,
      severity: 17, // ERROR
      body: "ConnectionRefusedError: upstream webhook receiver refused connection",
      labels: [["service", "worker"], ["env", "prod"], ["host", "app-2"]],
      attributes: [["target", "ops-webhook"], ["attempt", "2"]],
    },
    {
      tsUnixNano: baseNs - 2n * min,
      severity: 5, // DEBUG
      body: "Query cache hit for bucketed log volume request",
      labels: [["service", "queryd"], ["env", "prod"], ["host", "app-1"]],
      attributes: [["cache", "hit"], ["elapsed_ms", "1.4"]],
    },
    {
      tsUnixNano: baseNs - 1n * min,
      severity: 21, // FATAL
      body: "Panic: index out of bounds in worker shard 3",
      labels: [["service", "worker"], ["env", "prod"], ["host", "app-2"]],
      attributes: [["shard", "3"], ["trace_id", SEED_TRACE_ID_2_HEX]],
    },
    {
      tsUnixNano: baseNs - 15_000_000_000n,
      severity: 9, // INFO
      body: "Health check passed across 4 active backends",
      labels: [["service", "api"], ["env", "prod"], ["host", "app-1"]],
      attributes: [["backends", "4"]],
    },
  ];
}

export function encodeLogsTable(rows: FixtureLogRow[]): Uint8Array {
  const table = new Table({
    ts_unix_nano: makeVector(BigInt64Array.from(rows.map((r) => r.tsUnixNano))),
    severity: makeVector(Uint8Array.from(rows.map((r) => r.severity))),
    body: vectorFromArray(rows.map((r) => r.body), new Utf8()),
    labels: mapColumn(rows.map((r) => r.labels)),
    attributes: mapColumn(rows.map((r) => r.attributes)),
  });
  return tableToIPC(table, "stream");
}

export function encodeLogVolumeTable(
  tsMinNs: bigint,
  tsMaxNs: bigint,
  bucketsCount = 12,
): Uint8Array {
  const span = tsMaxNs > tsMinNs ? tsMaxNs - tsMinNs : 600_000_000_000n;
  const step = span / BigInt(Math.max(1, bucketsCount));
  const bucketNs: bigint[] = [];
  const severities: number[] = [];
  const counts: bigint[] = [];

  for (let i = 0; i < bucketsCount; i++) {
    const b = tsMinNs + step * BigInt(i);
    bucketNs.push(b, b, b);
    severities.push(9, 13, 17);
    counts.push(
      BigInt(18 + ((i * 7) % 15)),
      BigInt(3 + (i % 5)),
      BigInt(i % 4 === 0 ? 4 : 1),
    );
  }

  const table = new Table({
    bucket_ns: makeVector(BigInt64Array.from(bucketNs)),
    severity: makeVector(Uint8Array.from(severities)),
    n: makeVector(BigInt64Array.from(counts)),
  });
  return tableToIPC(table, "stream");
}

export const METRIC_SERIES: { fp: bigint; labels: [string, string][]; base: number; amp: number }[] = [
  {
    fp: 0x10000001n,
    labels: [["__name__", "http_requests_total"], ["service", "api"], ["env", "prod"]],
    base: 140,
    amp: 35,
  },
  {
    fp: 0x10000002n,
    labels: [["__name__", "http_requests_total"], ["service", "worker"], ["env", "prod"]],
    base: 85,
    amp: 20,
  },
  {
    fp: 0x10000003n,
    labels: [["__name__", "http_requests_total"], ["service", "ingester"], ["env", "prod"]],
    base: 52,
    amp: 12,
  },
];

export function encodeMetricSeriesNamesTable(): Uint8Array {
  const table = new Table({
    fp: makeVector(BigUint64Array.from(METRIC_SERIES.map((s) => s.fp))),
    labels: mapColumn(METRIC_SERIES.map((s) => s.labels)),
  });
  return tableToIPC(table, "stream");
}

export function encodeMetricsChartTable(
  tsMinNs: bigint,
  tsMaxNs: bigint,
  grouped: boolean,
  matchers: { name: string; value: string }[],
  points = 16,
): Uint8Array {
  const span = tsMaxNs > tsMinNs ? tsMaxNs - tsMinNs : 900_000_000_000n;
  const step = span / BigInt(Math.max(1, points - 1));
  const activeSeries = METRIC_SERIES.filter((s) =>
    matchers.every((m) => {
      if (m.name === "__name__") return true;
      return s.labels.some(([k, v]) => k === m.name && v === m.value);
    }),
  );
  const seriesList = activeSeries.length > 0 ? activeSeries : [METRIC_SERIES[0]!];

  const bucketNs: bigint[] = [];
  const fps: bigint[] = [];
  const values: number[] = [];

  if (grouped) {
    for (let i = 0; i < points; i++) {
      const b = tsMinNs + step * BigInt(i);
      for (const s of seriesList) {
        bucketNs.push(b);
        fps.push(s.fp);
        values.push(Number((s.base + Math.sin(i * 0.65) * s.amp).toFixed(2)));
      }
    }
    const table = new Table({
      bucket_ns: makeVector(BigInt64Array.from(bucketNs)),
      fp: makeVector(BigUint64Array.from(fps)),
      v: makeVector(Float64Array.from(values)),
    });
    return tableToIPC(table, "stream");
  }

  for (let i = 0; i < points; i++) {
    const b = tsMinNs + step * BigInt(i);
    bucketNs.push(b);
    const total = seriesList.reduce(
      (sum, s) => sum + s.base + Math.sin(i * 0.65) * s.amp,
      0,
    );
    values.push(Number(total.toFixed(2)));
  }
  const table = new Table({
    bucket_ns: makeVector(BigInt64Array.from(bucketNs)),
    v: makeVector(Float64Array.from(values)),
  });
  return tableToIPC(table, "stream");
}

export function encodeScalarStatTable(value: number): Uint8Array {
  const table = new Table({
    value: makeVector(Float64Array.from([value])),
  });
  return tableToIPC(table, "stream");
}

export function encodeSingleTraceTable(traceIdHex = SEED_TRACE_ID_HEX, nowMs = Date.now()): Uint8Array {
  const traceBytes = hexToBytes(traceIdHex);
  const t0 = BigInt(nowMs - 120_000) * 1_000_000n;
  const ms = 1_000_000n;
  const spans = [
    {
      spanId: "1000000000000001",
      parent: "",
      name: "POST /v1/checkout",
      kind: 2,
      service: "api",
      start: t0,
      end: t0 + 185n * ms,
      statusCode: 2,
      statusMessage: "inventory reservation failed",
      attrs: [["http.method", "POST"], ["http.route", "/v1/checkout"], ["http.status_code", "500"]] as [string, string][],
      res: [["service", "api"], ["env", "prod"]] as [string, string][],
    },
    {
      spanId: "1000000000000002",
      parent: "1000000000000001",
      name: "auth.verify_token",
      kind: 3,
      service: "auth",
      start: t0 + 5n * ms,
      end: t0 + 28n * ms,
      statusCode: 1,
      statusMessage: "",
      attrs: [["auth.scheme", "bearer"]] as [string, string][],
      res: [["service", "auth"], ["env", "prod"]] as [string, string][],
    },
    {
      spanId: "1000000000000003",
      parent: "1000000000000001",
      name: "db.select_cart",
      kind: 3,
      service: "api",
      start: t0 + 32n * ms,
      end: t0 + 74n * ms,
      statusCode: 1,
      statusMessage: "",
      attrs: [["db.system", "postgresql"], ["db.statement", "SELECT * FROM carts WHERE id = $1"]] as [string, string][],
      res: [["service", "api"], ["env", "prod"]] as [string, string][],
    },
    {
      spanId: "1000000000000004",
      parent: "1000000000000001",
      name: "inventory.reserve",
      kind: 3,
      service: "inventory",
      start: t0 + 78n * ms,
      end: t0 + 178n * ms,
      statusCode: 2,
      statusMessage: "TypeError: reservationId missing",
      attrs: [["rpc.method", "ReserveStock"], ["sku", "sku_404"]] as [string, string][],
      res: [["service", "inventory"], ["env", "prod"]] as [string, string][],
    },
  ];

  const table = new Table({
    trace_id: vectorFromArray(spans.map(() => traceBytes), new Binary()),
    span_id: vectorFromArray(spans.map((s) => hexToBytes(s.spanId)), new Binary()),
    parent_span_id: vectorFromArray(
      spans.map((s) => (s.parent ? hexToBytes(s.parent) : new Uint8Array(0))),
      new Binary(),
    ),
    name: vectorFromArray(spans.map((s) => s.name), new Utf8()),
    kind: makeVector(Uint8Array.from(spans.map((s) => s.kind))),
    service_name: vectorFromArray(spans.map((s) => s.service), new Utf8()),
    start_unix_nano: makeVector(BigInt64Array.from(spans.map((s) => s.start))),
    end_unix_nano: makeVector(BigInt64Array.from(spans.map((s) => s.end))),
    status_code: makeVector(Uint8Array.from(spans.map((s) => s.statusCode))),
    status_message: vectorFromArray(spans.map((s) => s.statusMessage), new Utf8()),
    attributes: mapColumn(spans.map((s) => s.attrs)),
    resource_labels: mapColumn(spans.map((s) => s.res)),
  });
  return tableToIPC(table, "stream");
}

export function encodeFramesOverviewTable(nowMs = Date.now()): Uint8Array {
  const t0 = BigInt(nowMs - 120_000) * 1_000_000n;
  const ms = 1_000_000n;
  const rows = [
    { id: SEED_TRACE_ID_HEX, t0, dur: 185n * ms, spans: 4n },
    { id: SEED_TRACE_ID_2_HEX, t0: t0 + 500n * ms, dur: 94n * ms, spans: 3n },
  ];
  const table = new Table({
    trace_id: vectorFromArray(rows.map((r) => hexToBytes(r.id)), new Binary()),
    t0: makeVector(BigInt64Array.from(rows.map((r) => r.t0))),
    t1: makeVector(BigInt64Array.from(rows.map((r) => r.t0 + r.dur))),
    dur_ns: makeVector(BigInt64Array.from(rows.map((r) => r.dur))),
    spans: makeVector(BigInt64Array.from(rows.map((r) => r.spans))),
  });
  return tableToIPC(table, "stream");
}

export function encodeProfilesTable(nowMs = Date.now()): Uint8Array {
  const baseNs = BigInt(nowMs) * 1_000_000n;
  const table = new Table({
    ts_unix_nano: makeVector(
      BigInt64Array.from([baseNs - 60_000_000_000n, baseNs - 30_000_000_000n]),
    ),
    service: vectorFromArray(["api", "worker"], new Utf8()),
    profile_type: vectorFromArray(["cpu", "alloc_space"], new Utf8()),
    samples: makeVector(BigInt64Array.from([1284n, 642n])),
  });
  return tableToIPC(table, "stream");
}

export function encodeLabelCountsTable(labelName: string): Uint8Array {
  const values = LABEL_VALUES[labelName] ?? ["default"];
  const table = new Table({
    v: vectorFromArray(values, new Utf8()),
    c: makeVector(
      BigInt64Array.from(values.map((_, idx) => BigInt((values.length - idx) * 42))),
    ),
  });
  return tableToIPC(table, "stream");
}

export const LABEL_NAMES: Record<number, string[]> = {
  0: ["service", "env", "host"], // Logs
  1: ["__name__", "service", "env", "host"], // Metrics
  2: ["service", "env"], // Traces
  3: ["service", "env"], // Profiles
};

export const LABEL_VALUES: Record<string, string[]> = {
  service: ["api", "worker", "ingester", "queryd"],
  env: ["prod", "staging"],
  host: ["app-1", "app-2"],
  __name__: ["http_requests_total", "http_request_duration_ms", "process_resident_memory_bytes"],
};

export function buildSeedFleet(nowMs = Date.now()): FleetInstance[] {
  return [
    {
      role: "ingest",
      instance_id: "ingest-app-1",
      addr: "10.0.0.11:9100",
      version: "0.25.0",
      now_unix_ms: nowMs - 1_500,
      uptime_secs: 86_400 * 3 + 4200,
      rss_kib: 412_672,
      data: {
        active_connections: 6,
        blocks_written: 1_248,
        wal_bytes: 18_874_368,
        compaction: {
          enabled: true,
          grace_secs: 600,
          passes: 42,
          merges: 18,
          blocks_in: 144,
          bytes_out: 64_000_000,
          reaped: 120,
          reap_failed: 0,
          pass_failed: 0,
          partition_failed: 0,
        },
      },
    },
    {
      role: "query",
      instance_id: "query-app-1",
      addr: "10.0.0.12:9200",
      version: "0.25.0",
      now_unix_ms: nowMs - 2_000,
      uptime_secs: 86_400 * 2 + 1200,
      rss_kib: 288_120,
      data: {
        queries_total: 4_820,
        active_queries: 1,
        catalog: {
          blocks: 312,
          bytes: 540_000_000,
          by_level: [
            { level: 0, blocks: 12, bytes: 18_000_000 },
            { level: 1, blocks: 300, bytes: 522_000_000 },
          ],
        },
      },
    },
    {
      role: "gateway",
      instance_id: "gateway-edge-1",
      addr: "10.0.0.13:4318",
      version: "0.25.0",
      now_unix_ms: nowMs - 1_000,
      uptime_secs: 86_400 * 5,
      rss_kib: 142_300,
      data: {
        inbound_requests: 91_204,
        queue_dropped: 0,
      },
    },
    {
      role: "agent",
      instance_id: "agent-node-1",
      addr: "10.0.0.21:0",
      version: "0.25.0",
      now_unix_ms: nowMs - 2_500,
      uptime_secs: 86_400 * 7,
      rss_kib: 64_512,
      data: {
        metric_samples: 9_412_006,
        log_records: 812_440,
        metric_queue_depth: 0,
        metric_queue_capacity: 2,
        reconnect_attempts: 1,
        reconnect_successes: 1,
        scrape: {
          succeeded: 8_412,
          failed: 40,
          skipped: 0,
          last_skipped_unix_ms: null,
          failing_targets: 1,
          failing: [
            {
              target: "https://10.0.0.21:10250/metrics",
              reason: "metrics page is larger than the 8 MiB limit",
              since_unix_ms: nowMs - 602_500,
              failures: 40,
            },
          ],
        },
      },
    },
  ];
}

export const SEED_ISSUE_1_ID = "11111111-1111-7111-8111-111111111111";
export const SEED_ISSUE_2_ID = "22222222-2222-7222-8222-222222222222";
export const SEED_ISSUE_3_ID = "33333333-3333-7333-8333-333333333333";

export function buildSeedIssues(nowMs = Date.now()): {
  issues: Issue[];
  occurrences: Record<string, OccurrenceSummary[]>;
} {
  const nowNs = nowMs * 1_000_000;
  const hourNs = 3_600_000 * 1_000_000;
  const issues: Issue[] = [
    {
      issue_id: SEED_ISSUE_1_ID,
      app_id: "api",
      title: "TypeError: Cannot read properties of undefined (reading 'reservationId')",
      grouping_quality: 0,
      first_seen_unix_nano: nowNs - 6 * hourNs,
      last_seen_unix_nano: nowNs - 120_000 * 1_000_000,
      occurrence_count: 47,
      max_severity: 17,
      fingerprint_version: 2,
    },
    {
      issue_id: SEED_ISSUE_2_ID,
      app_id: "worker",
      title: "ConnectionRefusedError: upstream webhook receiver refused connection",
      grouping_quality: 0,
      first_seen_unix_nano: nowNs - 12 * hourNs,
      last_seen_unix_nano: nowNs - 300_000 * 1_000_000,
      occurrence_count: 19,
      max_severity: 17,
      fingerprint_version: 2,
    },
    {
      issue_id: SEED_ISSUE_3_ID,
      app_id: "worker",
      title: "Panic: index out of bounds in worker shard 3",
      grouping_quality: 1,
      first_seen_unix_nano: nowNs - 2 * hourNs,
      last_seen_unix_nano: nowNs - 60_000 * 1_000_000,
      occurrence_count: 3,
      max_severity: 21,
      fingerprint_version: 2,
    },
  ];
  const occurrences: Record<string, OccurrenceSummary[]> = {
    [SEED_ISSUE_1_ID]: [
      {
        event_id: "evt-1001",
        occurred_at_unix_nano: nowNs - 120_000 * 1_000_000,
        trace_id: SEED_TRACE_ID_HEX,
        span_id: "1000000000000004",
      },
      {
        event_id: "evt-1002",
        occurred_at_unix_nano: nowNs - 420_000 * 1_000_000,
        trace_id: SEED_TRACE_ID_HEX,
        span_id: "1000000000000004",
      },
      {
        event_id: "evt-1003",
        occurred_at_unix_nano: nowNs - 900_000 * 1_000_000,
        trace_id: null,
        span_id: null,
      },
    ],
    [SEED_ISSUE_2_ID]: [
      {
        event_id: "evt-2001",
        occurred_at_unix_nano: nowNs - 300_000 * 1_000_000,
        trace_id: null,
        span_id: null,
      },
    ],
    [SEED_ISSUE_3_ID]: [
      {
        event_id: "evt-3001",
        occurred_at_unix_nano: nowNs - 60_000 * 1_000_000,
        trace_id: SEED_TRACE_ID_2_HEX,
        span_id: "2000000000000001",
      },
    ],
  };
  return { issues, occurrences };
}

export function buildSeedDashboards(nowMs = Date.now()): { doc: DashboardDocument; etag: string }[] {
  return [
    {
      etag: "etag-svc-red-1",
      doc: {
        version: 1,
        id: "svc-red",
        name: "Service Health",
        folder: "Platform",
        description: "Core request rate, error volume, and recent error logs.",
        time_range: "1h",
        refresh_secs: 0,
        updated_at_ms: nowMs - 60_000,
        panels: [
          {
            id: "p-req-rate",
            title: "HTTP Request Rate",
            kind: "metrics",
            signal: "Metrics",
            col_span: 8,
            metric: "http_requests_total",
            agg: "avg",
            grouped: true,
            matchers: [{ name: "env", value: "prod" }],
          },
          {
            id: "p-err-stat",
            title: "Error Rate %",
            kind: "stat",
            signal: "Metrics",
            col_span: 4,
            matchers: [],
            sql: "SELECT 1.42 AS value",
            unit: "%",
            warn_above: 1,
            crit_above: 5,
          },
          {
            id: "p-log-vol",
            title: "Log Volume by Severity",
            kind: "volume",
            signal: "Logs",
            col_span: 6,
            matchers: [{ name: "service", value: "api" }],
          },
          {
            id: "p-recent-logs",
            title: "Recent API Logs",
            kind: "table",
            signal: "Logs",
            col_span: 6,
            matchers: [{ name: "service", value: "api" }],
            limit: 25,
          },
        ],
      },
    },
    {
      etag: "etag-ingest-1",
      doc: {
        version: 1,
        id: "ingest-overview",
        name: "Ingest Overview",
        folder: "Ops",
        description: "Ingester throughput and recent flush activity.",
        time_range: "15m",
        refresh_secs: 0,
        updated_at_ms: nowMs - 120_000,
        panels: [
          {
            id: "p-ingest-rate",
            title: "Ingest Traffic",
            kind: "metrics",
            signal: "Metrics",
            col_span: 12,
            metric: "http_requests_total",
            agg: "sum",
            grouped: false,
            matchers: [{ name: "service", value: "ingester" }],
          },
        ],
      },
    },
  ];
}

export function buildSeedNotificationTargets(nowMs = Date.now()): NotificationTargetView[] {
  const ts = `${nowMs - 3_600_000}000000`;
  return [
    {
      schema_version: 1,
      id: "nt-ops-webhook",
      revision: "1",
      name: "Ops Webhook",
      enabled: true,
      kind: { type: "webhook", url: "https://hooks.example.com/scry-ops" },
      timeout_ms: 10_000,
      headers: [{ name: "X-Channel", value: "ops" }],
      format: { type: "builtin", format_id: "generic_json" },
      secret_configured: true,
      created_at_unix_nano: ts,
      updated_at_unix_nano: ts,
    },
    {
      schema_version: 1,
      id: "nt-pager-backup",
      revision: "1",
      name: "Pager Backup",
      enabled: false,
      kind: { type: "webhook", url: "https://hooks.example.com/pager" },
      timeout_ms: 5_000,
      headers: [],
      format: { type: "builtin", format_id: "slack_compatible" },
      secret_configured: false,
      created_at_unix_nano: ts,
      updated_at_unix_nano: ts,
    },
  ];
}

export function buildSeedMonitors(nowMs = Date.now()): MonitorSummary[] {
  const created = `${nowMs - 7_200_000}000000`;
  const lastEval = `${nowMs - 30_000}000000`;
  const since = `${nowMs - 600_000}000000`;
  return [
    {
      monitor: {
        schema_version: 1,
        id: "mon-high-errors",
        revision: "3",
        name: "API 5xx Rate High",
        enabled: true,
        query: {
          target_id: "home",
          signal: "logs",
          matchers: [{ name: "service", value: "api" }],
          lookback_seconds: 300,
          sql: "SELECT count(*) FROM logs WHERE severity >= 17",
        },
        condition: { comparator: "gt", threshold: 5 },
        every_seconds: 60,
        jitter_seconds: 5,
        for_seconds: 120,
        recover_for_seconds: 60,
        no_data: "no_data",
        execution_error: "keep_last",
        labels: [["severity", "page"]],
        annotations: [["summary", "API errors exceeded 5 in 5m"]],
        notification_target_ids: ["nt-ops-webhook"],
        created_at_unix_nano: created,
        updated_at_unix_nano: created,
      },
      state: {
        monitor_revision: 3,
        status: "firing",
        since_unix_nano: since,
        last_evaluated_at_unix_nano: lastEval,
        last_slot_id: "slot-91",
        last_value: 14,
        last_error_class: null,
        transition_sequence: "12",
        stale: false,
      },
    },
    {
      monitor: {
        schema_version: 1,
        id: "mon-ingest-lag",
        revision: "1",
        name: "Ingest Latency Budget",
        enabled: true,
        query: {
          target_id: "home",
          signal: "metrics",
          matchers: [{ name: "service", value: "ingester" }],
          lookback_seconds: 300,
          sql: "SELECT avg(value) FROM metrics",
        },
        condition: { comparator: "gt", threshold: 250 },
        every_seconds: 60,
        jitter_seconds: 0,
        for_seconds: 0,
        recover_for_seconds: 0,
        no_data: "no_data",
        execution_error: "keep_last",
        labels: [],
        annotations: [],
        notification_target_ids: ["nt-ops-webhook"],
        created_at_unix_nano: created,
        updated_at_unix_nano: created,
      },
      state: {
        monitor_revision: 1,
        status: "inactive",
        since_unix_nano: created,
        last_evaluated_at_unix_nano: lastEval,
        last_slot_id: "slot-91",
        last_value: 48.2,
        last_error_class: null,
        transition_sequence: "2",
        stale: false,
      },
    },
  ];
}

export function buildSeedSilences(nowMs = Date.now()): Silence[] {
  const hour = 3_600_000;
  return [
    {
      id: "sil-maint-1",
      revision: "1",
      scope: { kind: "monitors", ids: ["mon-high-errors"] },
      reason: "Planned deployment rollout window",
      starts_at_unix_nano: `${nowMs - 600_000}000000`,
      ends_at_unix_nano: `${nowMs + 2 * hour}000000`,
      created_at_unix_nano: `${nowMs - 600_000}000000`,
      updated_at_unix_nano: `${nowMs - 600_000}000000`,
      status: "active",
    },
  ];
}

export function buildSeedDeliveries(nowMs = Date.now()): {
  deliveries: Delivery[];
  counts: DeliveryCount[];
  details: Record<string, DeliveryDetail>;
} {
  const created1 = `${nowMs - 180_000}000000`;
  const created2 = `${nowMs - 60_000}000000`;
  const deliveries: Delivery[] = [
    {
      event_id: "deliv-101",
      monitor_id: "mon-high-errors",
      monitor_name: "API 5xx Rate High",
      target_id: "nt-ops-webhook",
      target_name: "Ops Webhook",
      transition: "firing",
      transition_sequence: "12",
      status: "succeeded",
      paused: false,
      blocked: false,
      held: false,
      attempt_count: 1,
      created_at_unix_nano: created1,
      expires_at_unix_nano: `${nowMs + 3_600_000}000000`,
      next_attempt_at_unix_nano: null,
      last_result_at_unix_nano: `${nowMs - 178_000}000000`,
      last_http_status: 200,
      last_error_class: null,
    },
    {
      event_id: "deliv-102",
      monitor_id: "mon-high-errors",
      monitor_name: "API 5xx Rate High",
      target_id: "nt-ops-webhook",
      target_name: "Ops Webhook",
      transition: "firing",
      transition_sequence: "13",
      status: "retrying",
      paused: false,
      blocked: false,
      held: false,
      attempt_count: 2,
      created_at_unix_nano: created2,
      expires_at_unix_nano: `${nowMs + 3_600_000}000000`,
      next_attempt_at_unix_nano: `${nowMs + 30_000}000000`,
      last_result_at_unix_nano: `${nowMs - 20_000}000000`,
      last_http_status: 503,
      last_error_class: "http_5xx",
    },
  ];
  const counts: DeliveryCount[] = [
    { status: "succeeded", count: 1, oldest_created_at_unix_nano: created1 },
    { status: "retrying", count: 1, oldest_created_at_unix_nano: created2 },
  ];
  const details: Record<string, DeliveryDetail> = {
    "deliv-101": {
      delivery: deliveries[0]!,
      results: [
        {
          attempt_id: "att-101-1",
          outcome: "accepted",
          http_status: 200,
          error_class: null,
          started_at_unix_nano: created1,
          finished_at_unix_nano: `${nowMs - 178_000}000000`,
        },
      ],
    },
    "deliv-102": {
      delivery: deliveries[1]!,
      results: [
        {
          attempt_id: "att-102-1",
          outcome: "retryable_failure",
          http_status: 503,
          error_class: "http_5xx",
          started_at_unix_nano: created2,
          finished_at_unix_nano: `${nowMs - 55_000}000000`,
        },
        {
          attempt_id: "att-102-2",
          outcome: "retryable_failure",
          http_status: 503,
          error_class: "http_5xx",
          started_at_unix_nano: `${nowMs - 22_000}000000`,
          finished_at_unix_nano: `${nowMs - 20_000}000000`,
        },
      ],
    },
  };
  return { deliveries, counts, details };
}
