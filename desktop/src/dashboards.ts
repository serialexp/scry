//! Pure dashboard document schema, validation, folder grouping, query builders,
//! and Arrow result decoders.
//!
//! Dashboards persist as canonical v1 JSON under `_scry/dashboards/v1/<id>.json`
//! in object storage and execute every panel over the existing `QueryRequest`
//! wire protocol (no server-side query engine changes).

import type { Table } from "apache-arrow";
import { Signal, SIGNAL_NAMES, type SignalName } from "./protocol/constants";
import type { DashboardSummary, QuerySpec } from "./protocol/client";
import {
  AGG_FNS,
  buildMetricsChartSql,
  buildMetricsStatSql,
  chooseMetricsStepMs,
  type AggFn,
} from "./metricsChart";
import { chooseStepMs, stepIntervalSql, type VolumeData, type VolumeSeries } from "./volume";
import { severity } from "./severity";
import { fmtCell } from "./format";

export const DASHBOARD_SCHEMA_VERSION = 1;
export const MAX_DASHBOARD_ID_LEN = 128;
export const MAX_DASHBOARD_PANELS = 64;

export type DashboardPanelKind = "metrics" | "stat" | "volume" | "table";

export const PANEL_KINDS: { kind: DashboardPanelKind; label: string; hint: string }[] = [
  { kind: "metrics", label: "Time series", hint: "Metrics line chart (uPlot)" },
  { kind: "stat", label: "Stat", hint: "Single KPI / scalar value with thresholds" },
  { kind: "volume", label: "Log volume", hint: "Stacked severity histogram over time" },
  { kind: "table", label: "Table", hint: "Tabular log, metric, trace, or profile rows" },
];

export const COL_SPAN_OPTIONS = [
  { value: 4, label: "1/3 (4 cols)" },
  { value: 6, label: "1/2 (6 cols)" },
  { value: 8, label: "2/3 (8 cols)" },
  { value: 12, label: "Full (12 cols)" },
] as const;

export const DASHBOARD_REFRESH_OPTIONS = [
  { label: "Off", secs: 0 },
  { label: "10s", secs: 10 },
  { label: "30s", secs: 30 },
  { label: "1m", secs: 60 },
  { label: "5m", secs: 300 },
] as const;

export const DASHBOARD_TIME_RANGES: { label: string; ms: number }[] = [
  { label: "5m", ms: 5 * 60_000 },
  { label: "15m", ms: 15 * 60_000 },
  { label: "1h", ms: 60 * 60_000 },
  { label: "6h", ms: 6 * 60 * 60_000 },
  { label: "24h", ms: 24 * 60 * 60_000 },
  { label: "7d", ms: 7 * 24 * 60 * 60_000 },
];

export interface DashboardMatcher {
  name: string;
  value: string;
}

export interface DashboardPanel {
  id: string;
  title: string;
  description?: string;
  kind: DashboardPanelKind;
  signal: SignalName;
  /** Grid width in columns out of 12 (default 6). */
  col_span: number;
  matchers: DashboardMatcher[];
  /** Target `__name__` metric (for `metrics` or `stat` panels on Metrics). */
  metric?: string;
  /** Reducer for `metrics` / `stat` panels on Metrics. */
  agg?: AggFn;
  /** Compute per-series counter rate (`/s`) with reset handling before aggregating. */
  rate?: boolean;
  /** Split metrics line chart into one series per label set. */
  grouped?: boolean;
  /** Optional custom SQL override. Required for custom stat queries on non-Metrics signals. */
  sql?: string;
  /** Substring filter for Logs panels. */
  body_contains?: string;
  /** Row limit for `table` panels (default 50). */
  limit?: number;
  /** Optional display unit suffix (e.g. "ms", "%", "req/s", "bytes"). */
  unit?: string;
  /** Optional warning threshold for numeric `stat` panels. */
  warn_above?: number;
  /** Optional critical threshold for numeric `stat` panels. */
  crit_above?: number;
}

export interface DashboardDocument {
  version: number;
  id: string;
  name: string;
  folder: string;
  description: string;
  updated_at_ms: number;
  time_range: string;
  refresh_secs: number;
  panels: DashboardPanel[];
}

export interface StatResult {
  numeric: number | null;
  display: string;
  columnName: string | null;
  severity: "normal" | "warn" | "crit";
}

export interface TablePreview {
  columns: string[];
  rows: string[][];
  totalRows: number;
}

export interface FolderGroup {
  folder: string;
  items: DashboardSummary[];
}

export interface ExplorePanelInput {
  signal: SignalName;
  matchers: DashboardMatcher[];
  sql?: string;
  limit?: number;
  metric?: string;
  agg?: AggFn;
  rate?: boolean;
  grouped?: boolean;
  title?: string;
  kind?: DashboardPanelKind;
}

const VALID_KINDS = new Set<string>(["metrics", "stat", "volume", "table"]);
const VALID_SIGNALS = new Set<string>(SIGNAL_NAMES);
const VALID_AGGS = new Set<string>(AGG_FNS);
const ID_RE = /^[a-z0-9][a-z0-9_-]*$/;

/** Validate a dashboard ID against the server's strict key grammar.
 *  Returns null when valid, else a human-readable error message. */
export function validateDashboardId(id: string): string | null {
  if (id.length === 0 || id.length > MAX_DASHBOARD_ID_LEN) {
    return `ID must be 1–${MAX_DASHBOARD_ID_LEN} characters.`;
  }
  if (!ID_RE.test(id)) {
    return "ID must start with a lowercase letter or digit and use only a-z, 0-9, '-' or '_'.";
  }
  return null;
}

/** Turn a human dashboard title into a valid lowercase slug ID. */
export function slugifyDashboardId(name: string): string {
  const base = name
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9_-]+/g, "-")
    .replace(/^[^a-z0-9]+/, "")
    .replace(/[-_]+$/, "")
    .slice(0, MAX_DASHBOARD_ID_LEN);
  return base || `dashboard-${Date.now().toString(36)}`;
}

/** Generate a short stable panel ID unique within `existing`. */
export function nextPanelId(existing: DashboardPanel[]): string {
  const used = new Set(existing.map((p) => p.id));
  for (let i = 1; i <= 10_000; i++) {
    const candidate = `panel-${i}`;
    if (!used.has(candidate)) return candidate;
  }
  return `panel-${Date.now().toString(36)}`;
}

/** Create a starter dashboard document with one sensible default panel. */
export function createEmptyDashboard(name = "New Dashboard", folder = ""): DashboardDocument {
  return {
    version: DASHBOARD_SCHEMA_VERSION,
    id: slugifyDashboardId(name),
    name,
    folder,
    description: "",
    updated_at_ms: 0,
    time_range: "1h",
    refresh_secs: 0,
    panels: [createDefaultPanel("metrics", [])],
  };
}

/** Create a clean default panel of the requested kind. */
export function createDefaultPanel(
  kind: DashboardPanelKind,
  existing: DashboardPanel[] = [],
): DashboardPanel {
  const id = nextPanelId(existing);
  switch (kind) {
    case "metrics":
      return {
        id,
        title: "Metric Time Series",
        kind: "metrics",
        signal: "Metrics",
        col_span: 6,
        matchers: [],
        metric: "",
        agg: "avg",
        grouped: false,
      };
    case "stat":
      return {
        id,
        title: "Total Count",
        kind: "stat",
        signal: "Logs",
        col_span: 4,
        matchers: [],
        sql: "SELECT count(*) AS total FROM logs",
      };
    case "volume":
      return {
        id,
        title: "Log Volume",
        kind: "volume",
        signal: "Logs",
        col_span: 6,
        matchers: [],
      };
    case "table":
      return {
        id,
        title: "Recent Logs",
        kind: "table",
        signal: "Logs",
        col_span: 12,
        matchers: [],
        limit: 50,
      };
  }
}

/** Panel visualizations compatible with a given Explore signal. */
export function allowedPanelKindsForSignal(signal: SignalName): DashboardPanelKind[] {
  switch (signal) {
    case "Metrics":
      return ["metrics", "stat", "table"];
    case "Logs":
      return ["volume", "table", "stat"];
    case "Traces":
    case "Profiles":
      return ["table", "stat"];
  }
}

/** Pick a sensible default dashboard panel kind for the active Explore query. */
export function defaultExplorePanelKind(input: ExplorePanelInput): DashboardPanelKind {
  if (input.sql && input.sql.trim() !== "") return "table";
  if (input.signal === "Metrics") return "metrics";
  if (input.signal === "Logs") return "volume";
  return "table";
}

function extractExploreMetric(input: ExplorePanelInput): string {
  const explicit = input.metric?.trim();
  if (explicit) return explicit;
  const matcher = input.matchers.find((m) => m.name.trim() === "__name__" && m.value.trim() !== "");
  return matcher ? matcher.value.trim() : "";
}

/** Build a clean default title when pinning an Explore view into a dashboard. */
export function defaultExplorePanelTitle(
  input: ExplorePanelInput,
  kind: DashboardPanelKind = defaultExplorePanelKind(input),
): string {
  const explicit = input.title?.trim();
  if (explicit) return explicit;

  const metric = input.signal === "Metrics" ? extractExploreMetric(input) : "";
  if (metric) {
    return kind === "stat" && input.rate ? `${metric} (rate/s)` : metric;
  }

  const firstMatcher = input.matchers.find(
    (m) => m.name.trim() !== "" && m.name.trim() !== "__name__",
  );
  const suffix = firstMatcher ? ` — ${firstMatcher.name.trim()}=${firstMatcher.value}` : "";
  if (input.sql && input.sql.trim() !== "") return `${input.signal} Query${suffix}`;
  if (kind === "volume") return `Log Volume${suffix}`;
  if (kind === "stat") return `${input.signal} Count${suffix}`;
  return `${input.signal}${suffix}`;
}

/** Convert an Explore query snapshot into a canonical `DashboardPanel`. */
export function panelFromExplore(
  input: ExplorePanelInput,
  existing: DashboardPanel[] = [],
): DashboardPanel {
  const allowed = allowedPanelKindsForSignal(input.signal);
  const fallback = defaultExplorePanelKind(input);
  const kind: DashboardPanelKind =
    input.kind && allowed.includes(input.kind) ? input.kind : fallback;

  const cleanMatchers: DashboardMatcher[] = input.matchers
    .map((m) => ({ name: m.name.trim(), value: m.value }))
    .filter((m) => m.name !== "");

  const metric = input.signal === "Metrics" ? extractExploreMetric(input) : "";
  const matchers =
    input.signal === "Metrics" && (kind === "metrics" || kind === "stat") && metric !== ""
      ? cleanMatchers.filter((m) => m.name !== "__name__")
      : cleanMatchers;

  const col_span = kind === "stat" ? 4 : kind === "table" ? 12 : 6;
  const panel: DashboardPanel = {
    id: nextPanelId(existing),
    title: defaultExplorePanelTitle(input, kind),
    kind,
    signal: input.signal,
    col_span,
    matchers,
  };

  const trimmedSql = input.sql?.trim();
  if (trimmedSql) {
    panel.sql = trimmedSql;
  } else if (kind === "stat" && input.signal !== "Metrics") {
    panel.sql = `SELECT count(*) AS total FROM ${input.signal.toLowerCase()}`;
  }

  if (input.signal === "Metrics" && (kind === "metrics" || kind === "stat")) {
    panel.metric = metric;
    panel.agg = input.agg ?? "avg";
    if (input.rate !== undefined) panel.rate = input.rate;
    if (kind === "metrics") {
      panel.grouped = input.grouped === true;
    } else if (input.rate) {
      panel.unit = "/s";
    }
  }

  if (kind === "table") {
    const rawLimit = input.limit;
    panel.limit =
      rawLimit !== undefined && Number.isFinite(rawLimit) && rawLimit > 0
        ? Math.min(1000, Math.floor(rawLimit))
        : 50;
  }

  return panel;
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** Parse and normalize a v1 dashboard JSON string. Throws on invalid shape. */
export function parseDashboardDocument(raw: string): DashboardDocument {
  const parsed: unknown = JSON.parse(raw);
  if (!isRecord(parsed)) throw new Error("dashboard JSON must be an object");
  if (parsed.version !== DASHBOARD_SCHEMA_VERSION) {
    throw new Error(`unsupported dashboard version: ${String(parsed.version)}`);
  }
  if (typeof parsed.id !== "string") throw new Error("dashboard id must be a string");
  const idErr = validateDashboardId(parsed.id);
  if (idErr) throw new Error(idErr);
  if (typeof parsed.name !== "string" || parsed.name.trim() === "") {
    throw new Error("dashboard name must be a non-empty string");
  }
  const folder = typeof parsed.folder === "string" ? parsed.folder.trim() : "";
  const description = typeof parsed.description === "string" ? parsed.description : "";
  const updated_at_ms = typeof parsed.updated_at_ms === "number" ? parsed.updated_at_ms : 0;
  const time_range =
    typeof parsed.time_range === "string" && parsed.time_range.trim() !== ""
      ? parsed.time_range.trim()
      : "1h";
  const refresh_secs =
    typeof parsed.refresh_secs === "number" && Number.isFinite(parsed.refresh_secs) && parsed.refresh_secs >= 0
      ? Math.floor(parsed.refresh_secs)
      : 0;

  if (!Array.isArray(parsed.panels)) throw new Error("dashboard panels must be an array");
  if (parsed.panels.length > MAX_DASHBOARD_PANELS) {
    throw new Error(`dashboard exceeds ${MAX_DASHBOARD_PANELS} panels`);
  }

  const seenIds = new Set<string>();
  const panels: DashboardPanel[] = parsed.panels.map((item, idx) => {
    if (!isRecord(item)) throw new Error(`panel[${idx}] must be an object`);
    if (typeof item.id !== "string" || item.id.trim() === "") {
      throw new Error(`panel[${idx}].id must be a non-empty string`);
    }
    if (seenIds.has(item.id)) throw new Error(`duplicate panel id "${item.id}"`);
    seenIds.add(item.id);
    if (typeof item.kind !== "string" || !VALID_KINDS.has(item.kind)) {
      throw new Error(`panel[${idx}].kind "${String(item.kind)}" is invalid`);
    }
    if (typeof item.signal !== "string" || !VALID_SIGNALS.has(item.signal)) {
      throw new Error(`panel[${idx}].signal "${String(item.signal)}" is invalid`);
    }
    const rawSpan = typeof item.col_span === "number" ? Math.round(item.col_span) : 6;
    const col_span = Math.min(12, Math.max(1, Number.isFinite(rawSpan) ? rawSpan : 6));
    const matchers: DashboardMatcher[] = Array.isArray(item.matchers)
      ? item.matchers
          .filter((m): m is Record<string, unknown> => isRecord(m) && typeof m.name === "string")
          .map((m) => ({
            name: String(m.name),
            value: typeof m.value === "string" ? m.value : "",
          }))
      : [];
    const panel: DashboardPanel = {
      id: item.id,
      title: typeof item.title === "string" && item.title.trim() !== "" ? item.title : item.id,
      kind: item.kind as DashboardPanelKind,
      signal: item.signal as SignalName,
      col_span,
      matchers,
    };
    if (typeof item.description === "string" && item.description !== "") {
      panel.description = item.description;
    }
    if (typeof item.metric === "string") panel.metric = item.metric;
    if (typeof item.agg === "string" && VALID_AGGS.has(item.agg)) {
      panel.agg = item.agg as AggFn;
    }
    if (typeof item.rate === "boolean") panel.rate = item.rate;
    if (typeof item.grouped === "boolean") panel.grouped = item.grouped;
    if (typeof item.sql === "string" && item.sql.trim() !== "") panel.sql = item.sql;
    if (typeof item.body_contains === "string" && item.body_contains !== "") {
      panel.body_contains = item.body_contains;
    }
    if (typeof item.limit === "number" && Number.isFinite(item.limit) && item.limit > 0) {
      panel.limit = Math.min(1000, Math.floor(item.limit));
    }
    if (typeof item.unit === "string" && item.unit !== "") panel.unit = item.unit;
    if (typeof item.warn_above === "number" && Number.isFinite(item.warn_above)) {
      panel.warn_above = item.warn_above;
    }
    if (typeof item.crit_above === "number" && Number.isFinite(item.crit_above)) {
      panel.crit_above = item.crit_above;
    }
    return panel;
  });

  return {
    version: DASHBOARD_SCHEMA_VERSION,
    id: parsed.id,
    name: parsed.name.trim(),
    folder,
    description,
    updated_at_ms,
    time_range,
    refresh_secs,
    panels,
  };
}

/** Deep-clone a dashboard document for safe editing without mutating the saved copy. */
export function cloneDashboard(doc: DashboardDocument): DashboardDocument {
  return {
    ...doc,
    panels: doc.panels.map((p) => ({
      ...p,
      matchers: p.matchers.map((m) => ({ ...m })),
    })),
  };
}

/** Filter and group dashboard summaries by folder for the sidebar tree.
 *  Unnamed folders are grouped under `"General"` first, followed by named
 *  folders sorted alphabetically. */
export function groupDashboardsByFolder(
  summaries: DashboardSummary[],
  query: string,
): FolderGroup[] {
  const q = query.trim().toLowerCase();
  const filtered = q
    ? summaries.filter(
        (d) =>
          d.name.toLowerCase().includes(q) ||
          d.folder.toLowerCase().includes(q) ||
          d.id.toLowerCase().includes(q) ||
          d.description.toLowerCase().includes(q),
      )
    : summaries;

  const byFolder = new Map<string, DashboardSummary[]>();
  for (const item of filtered) {
    const key = item.folder.trim() === "" ? "General" : item.folder.trim();
    let bucket = byFolder.get(key);
    if (!bucket) {
      bucket = [];
      byFolder.set(key, bucket);
    }
    bucket.push(item);
  }

  return [...byFolder.entries()]
    .sort(([a], [b]) => {
      if (a === "General" && b !== "General") return -1;
      if (b === "General" && a !== "General") return 1;
      return a.localeCompare(b);
    })
    .map(([folder, items]) => ({
      folder,
      items: [...items].sort((a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id)),
    }));
}

/** Look up milliseconds for a dashboard time-range label (defaults to 1h). */
export function dashboardRangeMs(label: string): number {
  const found = DASHBOARD_TIME_RANGES.find((r) => r.label === label);
  return found ? found.ms : 60 * 60_000;
}

/** Clean matchers for a panel, merging `panel.metric` as `__name__` for Metrics panels. */
export function effectivePanelMatchers(panel: DashboardPanel): DashboardMatcher[] {
  const out = panel.matchers
    .map((m) => ({ name: m.name.trim(), value: m.value }))
    .filter((m) => m.name !== "");
  if (panel.signal === "Metrics" && panel.metric && panel.metric.trim() !== "") {
    const metricName = panel.metric.trim();
    const existingIdx = out.findIndex((m) => m.name === "__name__");
    if (existingIdx >= 0) {
      out[existingIdx] = { name: "__name__", value: metricName };
    } else {
      out.unshift({ name: "__name__", value: metricName });
    }
  }
  return out;
}

export interface BuiltPanelQuery {
  spec: QuerySpec;
  stepMs: number;
  grouped: boolean;
  rate: boolean;
  resolveSeriesNames: boolean;
}

/** Build the wire `QuerySpec` for a dashboard panel over `[tsMinNs, tsMaxNs]`.
 *  Returns `null` when the panel is not yet configured (e.g. a metrics panel
 *  without a metric name or custom SQL). */
export function buildPanelQuery(
  panel: DashboardPanel,
  tsMinNs: bigint,
  tsMaxNs: bigint,
): BuiltPanelQuery | null {
  const spanMs = Number((tsMaxNs - tsMinNs) / 1_000_000n);
  const stepMs = chooseStepMs(spanMs);
  const matchers = effectivePanelMatchers(panel);
  const customSql = panel.sql?.trim() ?? "";

  if (panel.kind === "metrics") {
    const hasMetric = matchers.some((m) => m.name === "__name__" && m.value !== "");
    if (!hasMetric && customSql === "") return null;
    const grouped = panel.grouped === true;
    const rate = panel.rate === true;
    const agg: AggFn = panel.agg ?? "avg";
    const metricStepMs = chooseMetricsStepMs(spanMs, rate);
    const sql =
      customSql !== ""
        ? customSql
        : buildMetricsChartSql({ stepMs: metricStepMs, agg, grouped, rate });
    return {
      spec: {
        signal: Signal.Metrics,
        matchers,
        tsMin: tsMinNs,
        tsMax: tsMaxNs,
        sql,
        requestId: `dash-${panel.id}`,
      },
      stepMs: metricStepMs,
      grouped,
      rate,
      resolveSeriesNames: grouped && customSql === "",
    };
  }

  if (panel.kind === "volume") {
    const sql =
      customSql !== ""
        ? customSql
        : `SELECT CAST(date_bin(${stepIntervalSql(stepMs)}, ` +
          `to_timestamp_nanos(ts_unix_nano)) AS BIGINT) AS bucket_ns, ` +
          `severity, count(*) AS n FROM logs GROUP BY bucket_ns, severity ORDER BY bucket_ns`;
    return {
      spec: {
        signal: Signal.Logs,
        matchers,
        tsMin: tsMinNs,
        tsMax: tsMaxNs,
        sql,
        bodyContains: panel.body_contains?.trim() || undefined,
        requestId: `dash-${panel.id}`,
      },
      stepMs,
      grouped: false,
      rate: false,
      resolveSeriesNames: false,
    };
  }

  if (panel.kind === "stat") {
    const rate = panel.signal === "Metrics" && panel.rate === true;
    let sql = customSql;
    if (sql === "") {
      if (panel.signal === "Metrics") {
        const hasMetric = matchers.some((m) => m.name === "__name__" && m.value !== "");
        if (!hasMetric) return null;
        const agg: AggFn = panel.agg ?? "avg";
        sql = buildMetricsStatSql({ agg, rate });
      } else {
        const tableName = panel.signal.toLowerCase();
        sql = `SELECT count(*) AS total FROM ${tableName}`;
      }
    }
    return {
      spec: {
        signal: Signal[panel.signal],
        matchers,
        tsMin: tsMinNs,
        tsMax: tsMaxNs,
        sql,
        bodyContains: panel.signal === "Logs" ? panel.body_contains?.trim() || undefined : undefined,
        requestId: `dash-${panel.id}`,
      },
      stepMs,
      grouped: false,
      rate,
      resolveSeriesNames: false,
    };
  }

  // `table` panel
  const limit = panel.limit ?? 50;
  return {
    spec: {
      signal: Signal[panel.signal],
      matchers,
      tsMin: tsMinNs,
      tsMax: tsMaxNs,
      sql: customSql !== "" ? customSql : undefined,
      limit: customSql !== "" ? undefined : BigInt(limit),
      bodyContains: panel.signal === "Logs" ? panel.body_contains?.trim() || undefined : undefined,
      requestId: `dash-${panel.id}`,
    },
    stepMs,
    grouped: false,
    rate: false,
    resolveSeriesNames: false,
  };
}

/** Decode a `{bucket_ns, severity, n}` Arrow table into stacked severity bands. */
export function decodeLogVolume(table: Table, stepMs: number): VolumeData {
  const rows = table.toArray();
  const byBucket = new Map<number, Map<string, number>>();
  const classMeta = new Map<string, { label: string; cls: string; sev: number }>();
  let total = 0;

  for (const r of rows) {
    const o = (r?.toJSON?.() ?? {}) as Record<string, unknown>;
    const bucketNs = BigInt((o.bucket_ns ?? 0) as bigint | number | string);
    const bucketMs = Number(bucketNs / 1_000_000n);
    const sevNum = Number(o.severity ?? 0);
    const n = Number(o.n ?? 0);
    const info = severity(sevNum);
    total += n;

    let bucket = byBucket.get(bucketMs);
    if (!bucket) {
      bucket = new Map();
      byBucket.set(bucketMs, bucket);
    }
    bucket.set(info.cls, (bucket.get(info.cls) ?? 0) + n);
    if (!classMeta.has(info.cls)) {
      classMeta.set(info.cls, { label: info.label, cls: info.cls, sev: sevNum });
    }
  }

  const rawBuckets = [...byBucket.keys()].sort((a, b) => a - b);
  if (rawBuckets.length === 0) {
    return { buckets: [], series: [], total: 0, stepMs };
  }

  const minB = rawBuckets[0]!;
  const maxB = rawBuckets[rawBuckets.length - 1]!;
  const buckets: number[] = [];
  if (stepMs > 0 && (maxB - minB) / stepMs <= 1000) {
    for (let t = minB; t <= maxB; t += stepMs) buckets.push(t);
  } else {
    buckets.push(...rawBuckets);
  }

  const orderedClasses = [...classMeta.values()].sort((a, b) => a.sev - b.sev);
  const series: VolumeSeries[] = orderedClasses.map((meta) => ({
    label: meta.label,
    cls: meta.cls,
    sev: meta.sev,
    counts: buckets.map((b) => byBucket.get(b)?.get(meta.cls) ?? 0),
  }));

  return { buckets, series, total, stepMs };
}

/** Format a numeric stat value cleanly with an optional unit suffix. */
export function formatStatNumber(n: number, unit?: string): string {
  if (!Number.isFinite(n)) return "—";
  const abs = Math.abs(n);
  let numStr: string;
  if (Number.isInteger(n) && abs < 1_000_000) {
    numStr = n.toLocaleString("en-US");
  } else if (abs >= 1_000_000_000) {
    numStr = `${(n / 1_000_000_000).toFixed(2)}G`;
  } else if (abs >= 1_000_000) {
    numStr = `${(n / 1_000_000).toFixed(2)}M`;
  } else if (abs >= 1000) {
    numStr = n.toLocaleString("en-US", { maximumFractionDigits: 1 });
  } else if (abs >= 10) {
    numStr = n.toFixed(1);
  } else {
    numStr = n.toFixed(2).replace(/\.?0+$/, "") || "0";
  }
  const u = unit?.trim();
  return u ? `${numStr} ${u}` : numStr;
}

/** Extract the first scalar value from an Arrow result table for a `stat` panel. */
export function decodeStatValue(
  table: Table,
  panel: Pick<DashboardPanel, "unit" | "warn_above" | "crit_above">,
): StatResult {
  const fields = table.schema.fields;
  if (table.numRows === 0 || fields.length === 0) {
    return { numeric: null, display: "—", columnName: fields[0]?.name ?? null, severity: "normal" };
  }
  const row = table.get(0)?.toJSON?.() as Record<string, unknown> | undefined;
  const colName = fields[0]!.name;
  const raw = row ? row[colName] : null;
  if (raw === null || raw === undefined) {
    return { numeric: null, display: "—", columnName: colName, severity: "normal" };
  }

  let numeric: number | null = null;
  if (typeof raw === "number") numeric = raw;
  else if (typeof raw === "bigint") numeric = Number(raw);
  else if (typeof raw === "string" && raw.trim() !== "" && Number.isFinite(Number(raw))) {
    numeric = Number(raw);
  }

  let sev: "normal" | "warn" | "crit" = "normal";
  if (numeric !== null && Number.isFinite(numeric)) {
    if (panel.crit_above !== undefined && numeric >= panel.crit_above) {
      sev = "crit";
    } else if (panel.warn_above !== undefined && numeric >= panel.warn_above) {
      sev = "warn";
    }
  }

  const display =
    numeric !== null ? formatStatNumber(numeric, panel.unit) : fmtCell(raw);
  return { numeric, display, columnName: colName, severity: sev };
}

/** Decode an Arrow table into compact display rows for a `table` panel. */
export function decodeTablePreview(table: Table, maxRows = 100): TablePreview {
  const fields = table.schema.fields;
  const columns = fields.map((f) => f.name);
  const totalRows = table.numRows;
  const take = Math.min(totalRows, maxRows);
  const rows: string[][] = [];
  for (let i = 0; i < take; i++) {
    const obj = (table.get(i)?.toJSON?.() ?? {}) as Record<string, unknown>;
    rows.push(columns.map((c) => fmtCell(obj[c])));
  }
  return { columns, rows, totalRows };
}
