//! Stateful mock HTTP + binschema wire-protocol middleware for Scry's Web UI.
//!
//! Speaks the real `scry-webui` HTTP contracts (cookie auth, CSRF nonces,
//! `/api/targets`, `/api/query` binschema+Arrow frames, `/api/tail` streaming
//! ingest frames, and `/api/v1/alerts/*` REST endpoints) backed by deterministic
//! in-memory fixtures. Also exposes `/__mock/{reset,fault,bump-dashboard,requests}`
//! so Playwright tests can reset state or inject failures without restarting.

import crypto from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";

import type { AlertMonitor, MonitorSummary } from "../src/alertStore";
import { validateDashboardId, type DashboardDocument } from "../src/dashboards";
import type { Delivery, DeliveryCount, DeliveryDetail } from "../src/deliveryStore";
import type { NotificationTargetView, NotificationTargetWrite } from "../src/notificationTargetStore";
import { FrameDecoder, FrameEncoder, type FrameInput } from "../src/proto/generated-ingest";
import {
  QueryFrameDecoder,
  QueryFrameEncoder,
  type QueryFrameInput,
  type QueryRequestOutput,
} from "../src/proto/generated";
import { PROTOCOL_VERSION_V0, QueryErrCode, Signal } from "../src/protocol/constants";
import { deframe, frame } from "../src/protocol/framing";
import type { Silence, SilenceWrite } from "../src/silenceStore";
import {
  LABEL_NAMES,
  LABEL_VALUES,
  METRIC_SERIES,
  MOCK_PASSWORD,
  MOCK_TARGETS,
  SEED_TRACE_ID_HEX,
  buildSeedDashboards,
  buildSeedDeliveries,
  buildSeedFleet,
  buildSeedIssues,
  buildSeedLogs,
  buildSeedMonitors,
  buildSeedNotificationTargets,
  buildSeedSilences,
  encodeFramesOverviewTable,
  encodeLabelCountsTable,
  encodeLogVolumeTable,
  encodeLogsTable,
  encodeMetricSeriesNamesTable,
  encodeMetricsChartTable,
  encodeProfilesTable,
  encodeScalarStatTable,
  encodeSingleTraceTable,
} from "./fixtures";

export type NextFn = (err?: unknown) => void;

export interface MockFault {
  /** Force an HTTP status on the next request matching `pathPrefix`. */
  pathPrefix?: string;
  status?: number;
  /** Force a StreamError on the next `/api/query` QueryRequest. */
  queryError?: { code: number; message: string };
  /** Consume after one trigger (default true). */
  once?: boolean;
}

interface StoredDashboard {
  doc: DashboardDocument;
  json: string;
  etag: string;
}

interface MockState {
  sessions: Set<string>;
  csrfBySession: Map<string, Set<string>>;
  dashboards: Map<string, StoredDashboard>;
  etagCounter: number;
  monitors: Map<string, MonitorSummary>;
  silences: Map<string, Silence>;
  notificationTargets: Map<string, NotificationTargetView>;
  deliveries: Delivery[];
  deliveryCounts: DeliveryCount[];
  deliveryDetails: Record<string, DeliveryDetail>;
  faults: MockFault[];
  requests: { method: string; path: string; target: string }[];
}

function createInitialState(): MockState {
  const nowMs = Date.now();
  const dashboards = new Map<string, StoredDashboard>();
  for (const { doc, etag } of buildSeedDashboards(nowMs)) {
    dashboards.set(doc.id, { doc, json: JSON.stringify(doc), etag });
  }
  const monitors = new Map<string, MonitorSummary>();
  for (const m of buildSeedMonitors(nowMs)) {
    monitors.set(m.monitor.id, m);
  }
  const silences = new Map<string, Silence>();
  for (const s of buildSeedSilences(nowMs)) {
    silences.set(s.id, s);
  }
  const notificationTargets = new Map<string, NotificationTargetView>();
  for (const t of buildSeedNotificationTargets(nowMs)) {
    notificationTargets.set(t.id, t);
  }
  const { deliveries, counts, details } = buildSeedDeliveries(nowMs);
  return {
    sessions: new Set(),
    csrfBySession: new Map(),
    dashboards,
    etagCounter: 10,
    monitors,
    silences,
    notificationTargets,
    deliveries,
    deliveryCounts: counts,
    deliveryDetails: details,
    faults: [],
    requests: [],
  };
}

function readBody(req: IncomingMessage): Promise<Uint8Array> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(new Uint8Array(Buffer.concat(chunks))));
    req.on("error", reject);
  });
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(data),
    "cache-control": "no-store",
  });
  res.end(data);
}

function sendBytes(res: ServerResponse, status: number, bytes: Uint8Array): void {
  res.writeHead(status, {
    "content-type": "application/octet-stream",
    "content-length": bytes.byteLength,
    "cache-control": "no-store",
  });
  res.end(Buffer.from(bytes));
}

function parseCookies(req: IncomingMessage): Record<string, string> {
  const raw = req.headers.cookie ?? "";
  const out: Record<string, string> = {};
  for (const part of raw.split(";")) {
    const eq = part.indexOf("=");
    if (eq <= 0) continue;
    out[part.slice(0, eq).trim()] = decodeURIComponent(part.slice(eq + 1).trim());
  }
  return out;
}

function queryFrame(type: string, value: unknown): Uint8Array {
  const input = { msg: { type, value } } as unknown as QueryFrameInput;
  return frame(new QueryFrameEncoder().encode(input));
}

function ingestFrame(type: string, value: unknown): Uint8Array {
  const input = { msg: { type, value } } as unknown as FrameInput;
  return frame(new FrameEncoder().encode(input));
}

function concatBytes(...parts: Uint8Array[]): Uint8Array {
  const len = parts.reduce((n, p) => n + p.length, 0);
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.length;
  }
  return out;
}

function bytesToUuid(bytes: number[]): string {
  const hex = bytes.map((b) => b.toString(16).padStart(2, "0")).join("");
  if (hex.length !== 32) return hex;
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function bytesToHex(bytes: number[]): string {
  return bytes.map((b) => b.toString(16).padStart(2, "0")).join("");
}

function normalizeEtag(etag: string): string {
  return etag.trim().replace(/^W\//, "").replace(/^"(.*)"$/, "$1");
}

function parseIfMatch(req: IncomingMessage): string {
  const raw = req.headers["if-match"];
  if (typeof raw !== "string") return "";
  return normalizeEtag(raw);
}

function arrowQueryResponse(ipcBytes: Uint8Array, totalRows: bigint): Uint8Array {
  return concatBytes(
    queryFrame("SchemaMsg", { ipc_bytes: Array.from(ipcBytes) }),
    queryFrame("QueryStats", {
      server_total_us: 18_400n,
      admission_wait_us: 120n,
      catalog_us: 850n,
      cache_lookup_us: 140n,
      live_fetch_us: 1_900n,
      register_us: 900n,
      plan_us: 1_100n,
      execute_us: 11_800n,
      serialize_us: 720n,
      write_us: 310n,
      postings_fetch_us: 640n,
      bloom_fetch_us: 0n,
      df_opening_us: 3_200n,
      df_scanning_us: 6_900n,
      df_compute_us: 1_400n,
      cache_hit: 0,
      attempts: 1,
      blocks_considered: 12,
      blocks_scanned: 4,
      bytes_scanned: 245_760n,
      node_id: "queryd-mock-0",
      live_nodes: [{ addr: "10.0.0.10:4000", elapsed_us: 1_900n, rows: totalRows, ok: 1 }],
    }),
    queryFrame("EndOfStream", { total_rows: totalRows }),
  );
}

function handleQueryRequest(req: QueryRequestOutput): Uint8Array {
  const nowMs = Date.now();
  const tsMinNs =
    req.ts_min_present !== 0 ? req.ts_min : BigInt(nowMs - 3_600_000) * 1_000_000n;
  const tsMaxNs =
    req.ts_max_present !== 0 ? req.ts_max : BigInt(nowMs) * 1_000_000n;
  const sql = (req.sql ?? "").trim();
  const matchers = req.matchers ?? [];

  // Label value counts query (LabelBrowser / FieldsStrip).
  const labelCountMatch = /SELECT\s+labels\['([^']+)'\]\s+AS\s+v,\s+count\(\*\)\s+AS\s+c/i.exec(sql);
  if (labelCountMatch) {
    const labelName = labelCountMatch[1]!;
    const values = LABEL_VALUES[labelName] ?? ["default"];
    return arrowQueryResponse(encodeLabelCountsTable(labelName), BigInt(values.length));
  }

  // Logs signal
  if (req.signal === Signal.Logs) {
    if (/date_bin\(/i.test(sql) && /severity/i.test(sql)) {
      return arrowQueryResponse(encodeLogVolumeTable(tsMinNs, tsMaxNs, 12), 36n);
    }
    if (/SELECT\s+.*AS\s+value/i.test(sql) || /SELECT\s+count\(\*\)/i.test(sql)) {
      return arrowQueryResponse(encodeScalarStatTable(42), 1n);
    }
    let rows = buildSeedLogs(nowMs);
    if (matchers.length > 0) {
      rows = rows.filter((r) =>
        matchers.every((m) =>
          r.labels.some(([k, v]) => k === m.name && v === m.value),
        ),
      );
    }
    const needle = (req.body_contains ?? "").trim().toLowerCase();
    if (needle !== "") {
      rows = rows.filter((r) => r.body.toLowerCase().includes(needle));
    }
    if (req.limit > 0n && BigInt(rows.length) > req.limit) {
      rows = rows.slice(0, Number(req.limit));
    }
    return arrowQueryResponse(encodeLogsTable(rows), BigInt(rows.length));
  }

  // Metrics signal
  if (req.signal === Signal.Metrics) {
    if (/series_fingerprint\s+AS\s+fp,\s*labels/i.test(sql)) {
      return arrowQueryResponse(encodeMetricSeriesNamesTable(), BigInt(METRIC_SERIES.length));
    }
    if (/date_bin\(/i.test(sql) || /bucket_ns/i.test(sql)) {
      const grouped =
        /GROUP\s+BY\s+fp\s*,\s*bucket_ns/i.test(sql) ||
        /SELECT\s+bucket_ns\s*,\s*fp\s*,\s*r\s+AS\s+v/i.test(sql);
      const ipc = encodeMetricsChartTable(tsMinNs, tsMaxNs, grouped, matchers, 16);
      const count = grouped ? 16 * Math.max(1, METRIC_SERIES.length) : 16;
      return arrowQueryResponse(ipc, BigInt(count));
    }
    // Scalar / stat panel SQL (e.g. "SELECT 1.42 AS value")
    const literal = /SELECT\s+(-?\d+(?:\.\d+)?)\s+AS\s+value/i.exec(sql);
    const val = literal ? Number(literal[1]) : 1.42;
    return arrowQueryResponse(encodeScalarStatTable(val), 1n);
  }

  // Traces signal
  if (req.signal === Signal.Traces) {
    if (/AS\s+dur_ns/i.test(sql) && /GROUP\s+BY\s+trace_id/i.test(sql)) {
      return arrowQueryResponse(encodeFramesOverviewTable(nowMs), 2n);
    }
    const traceHex =
      req.trace_id && req.trace_id.length === 16 ? bytesToHex(req.trace_id) : SEED_TRACE_ID_HEX;
    return arrowQueryResponse(encodeSingleTraceTable(traceHex, nowMs), 4n);
  }

  // Profiles signal
  return arrowQueryResponse(encodeProfilesTable(nowMs), 2n);
}

function validateMonitorBody(monitor: AlertMonitor): string | null {
  if (!monitor.name?.trim()) return "name is required";
  if (!monitor.query?.sql?.trim()) return "sql is required";
  if (!Number.isFinite(monitor.every_seconds) || monitor.every_seconds < 10) {
    return "every_seconds must be at least 10 seconds";
  }
  return null;
}

export function createMockApiMiddleware() {
  let state = createInitialState();

  function activeSession(req: IncomingMessage): string | null {
    const token = parseCookies(req).scry_session;
    if (!token || !state.sessions.has(token)) return null;
    return token;
  }

  function resolveTarget(req: IncomingMessage) {
    const raw = typeof req.headers["x-scry-target"] === "string" ? req.headers["x-scry-target"].trim() : "";
    const id = raw || "home";
    return MOCK_TARGETS.find((t) => t.id === id) ?? null;
  }

  function consumeStatusFault(path: string): MockFault | null {
    const idx = state.faults.findIndex(
      (f) => f.status !== undefined && (!f.pathPrefix || path.startsWith(f.pathPrefix)),
    );
    if (idx < 0) return null;
    const fault = state.faults[idx]!;
    if (fault.once !== false) {
      state.faults.splice(idx, 1);
    }
    return fault;
  }

  function consumeQueryErrorFault(): MockFault | null {
    const idx = state.faults.findIndex((f) => f.queryError !== undefined);
    if (idx < 0) return null;
    const fault = state.faults[idx]!;
    if (fault.once !== false) {
      state.faults.splice(idx, 1);
    }
    return fault;
  }

  function requireCsrf(req: IncomingMessage, session: string): boolean {
    const token = req.headers["x-scry-csrf"];
    if (typeof token !== "string" || !token) return false;
    const set = state.csrfBySession.get(session);
    return !!set && set.has(token);
  }

  return async function mockApiMiddleware(
    req: IncomingMessage,
    res: ServerResponse,
    next: NextFn,
  ): Promise<void> {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const pathname = url.pathname;
    const method = (req.method ?? "GET").toUpperCase();

    if (!pathname.startsWith("/api/") && !pathname.startsWith("/__mock/")) {
      next();
      return;
    }

    const targetHeader =
      typeof req.headers["x-scry-target"] === "string" ? req.headers["x-scry-target"] : "";
    if (pathname.startsWith("/api/")) {
      state.requests.push({ method, path: pathname, target: targetHeader });
      if (state.requests.length > 200) state.requests.shift();
    }

    // ── Test control endpoints ───────────────────────────────────────
    if (pathname === "/__mock/reset" && method === "POST") {
      const raw = await readBody(req);
      let opts: { authed?: boolean } = {};
      if (raw.length > 0) {
        try {
          opts = JSON.parse(Buffer.from(raw).toString("utf8")) as { authed?: boolean };
        } catch {
          // ignore
        }
      }
      state = createInitialState();
      if (opts.authed) {
        const tok = "mock-session-fixed";
        state.sessions.add(tok);
        state.csrfBySession.set(tok, new Set());
        res.setHeader("set-cookie", `scry_session=${tok}; Path=/; HttpOnly; SameSite=Strict`);
      }
      sendJson(res, 200, { ok: true });
      return;
    }

    if (pathname === "/__mock/fault" && method === "POST") {
      const raw = await readBody(req);
      const fault = JSON.parse(Buffer.from(raw).toString("utf8")) as MockFault;
      state.faults.push(fault);
      sendJson(res, 200, { ok: true });
      return;
    }

    if (pathname === "/__mock/bump-dashboard" && method === "POST") {
      const raw = await readBody(req);
      const { id } = JSON.parse(Buffer.from(raw).toString("utf8")) as { id: string };
      const existing = state.dashboards.get(id);
      if (!existing) {
        sendJson(res, 404, { error: "not found" });
        return;
      }
      const nextEtag = `etag-${id}-${++state.etagCounter}`;
      const bumped: DashboardDocument = {
        ...existing.doc,
        updated_at_ms: Date.now(),
        description: `${existing.doc.description ?? ""} (updated by peer)`.trim(),
      };
      state.dashboards.set(id, { doc: bumped, json: JSON.stringify(bumped), etag: nextEtag });
      sendJson(res, 200, { etag: nextEtag });
      return;
    }

    if (pathname === "/__mock/requests" && method === "GET") {
      sendJson(res, 200, { requests: state.requests });
      return;
    }

    // ── Auth endpoints ───────────────────────────────────────────────
    if (pathname === "/api/me" && method === "GET") {
      res.writeHead(activeSession(req) ? 204 : 401, { "cache-control": "no-store" });
      res.end();
      return;
    }

    if (pathname === "/api/login" && method === "POST") {
      const raw = await readBody(req);
      let password = "";
      try {
        password = (JSON.parse(Buffer.from(raw).toString("utf8")) as { password?: string }).password ?? "";
      } catch {
        // invalid json
      }
      if (password !== MOCK_PASSWORD) {
        res.writeHead(401, { "cache-control": "no-store" });
        res.end();
        return;
      }
      const token = crypto.randomBytes(16).toString("hex");
      state.sessions.add(token);
      state.csrfBySession.set(token, new Set());
      res.writeHead(204, {
        "set-cookie": `scry_session=${token}; Path=/; HttpOnly; SameSite=Strict`,
        "cache-control": "no-store",
      });
      res.end();
      return;
    }

    if (pathname === "/api/logout" && method === "POST") {
      const sess = activeSession(req);
      if (sess) {
        state.sessions.delete(sess);
        state.csrfBySession.delete(sess);
      }
      res.writeHead(204, {
        "set-cookie": "scry_session=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0",
        "cache-control": "no-store",
      });
      res.end();
      return;
    }

    // Everything below requires an authenticated session.
    const session = activeSession(req);
    if (!session) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }

    // Fault injection check for authenticated API calls.
    const statusFault = consumeStatusFault(pathname);
    if (statusFault?.status) {
      sendJson(res, statusFault.status, { error: `injected mock HTTP ${statusFault.status}` });
      return;
    }

    if (pathname === "/api/csrf" && method === "GET") {
      const nonce = crypto.randomBytes(16).toString("hex");
      let set = state.csrfBySession.get(session);
      if (!set) {
        set = new Set();
        state.csrfBySession.set(session, set);
      }
      set.add(nonce);
      sendJson(res, 200, { csrfToken: nonce });
      return;
    }

    if (pathname === "/api/targets" && method === "GET") {
      sendJson(res, 200, { default: "home", targets: MOCK_TARGETS });
      return;
    }

    // ── Wire protocol relay: POST /api/query ─────────────────────────
    if (pathname === "/api/query" && method === "POST") {
      const target = resolveTarget(req);
      if (!target) {
        sendJson(res, 400, { error: "unknown target" });
        return;
      }
      const raw = await readBody(req);
      const frames = deframe(raw);
      if (frames.length === 0) {
        sendBytes(
          res,
          200,
          queryFrame("StreamError", {
            code: QueryErrCode.BAD_REQUEST,
            message: "empty query frame",
          }),
        );
        return;
      }
      const decoded = new QueryFrameDecoder(frames[0]!).decode() as unknown as {
        msg: { type: string; value: unknown };
      };
      const { type, value } = decoded.msg;

      if (type === "QueryRequest") {
        const queryFault = consumeQueryErrorFault();
        if (queryFault?.queryError) {
          sendBytes(res, 200, queryFrame("StreamError", queryFault.queryError));
          return;
        }
        sendBytes(res, 200, handleQueryRequest(value as QueryRequestOutput));
        return;
      }

      if (type === "LabelNamesRequest") {
        const v = value as { signal: number };
        sendBytes(
          res,
          200,
          queryFrame("LabelNamesResponse", { names: LABEL_NAMES[v.signal] ?? ["service", "env"] }),
        );
        return;
      }

      if (type === "LabelValuesRequest") {
        const v = value as { label_name: string };
        sendBytes(
          res,
          200,
          queryFrame("LabelValuesResponse", { values: LABEL_VALUES[v.label_name] ?? [] }),
        );
        return;
      }

      if (type === "FleetStatusRequest") {
        const instances = buildSeedFleet(Date.now());
        sendBytes(
          res,
          200,
          queryFrame("FleetStatusResponse", {
            source: "valkey",
            instances_json: instances.map((inst) => JSON.stringify(inst)),
          }),
        );
        return;
      }

      if (type === "IssueListRequest") {
        const { issues } = buildSeedIssues(Date.now());
        sendBytes(
          res,
          200,
          queryFrame("IssueListResponse", {
            issues_json: issues.map((iss) => JSON.stringify(iss)),
          }),
        );
        return;
      }

      if (type === "IssueOccurrencesRequest") {
        const v = value as { issue_id: number[] };
        const id = bytesToUuid(v.issue_id);
        const { issues, occurrences } = buildSeedIssues(Date.now());
        const issue = issues.find((i) => i.issue_id === id);
        const occs = occurrences[id] ?? [];
        sendBytes(
          res,
          200,
          queryFrame("IssueOccurrencesResponse", {
            issue_json: issue ? JSON.stringify(issue) : "",
            occurrences_json: occs.map((o) => JSON.stringify(o)),
          }),
        );
        return;
      }

      if (type === "DashboardListRequest") {
        const summaries = Array.from(state.dashboards.values())
          .sort((a, b) =>
            a.doc.folder.localeCompare(b.doc.folder) || a.doc.name.localeCompare(b.doc.name),
          )
          .map((entry) =>
            JSON.stringify({
              id: entry.doc.id,
              name: entry.doc.name,
              folder: entry.doc.folder,
              description: entry.doc.description ?? "",
              panel_count: entry.doc.panels.length,
              updated_at_ms: entry.doc.updated_at_ms,
              etag: entry.etag,
            }),
          );
        sendBytes(res, 200, queryFrame("DashboardListResponse", { dashboards_json: summaries }));
        return;
      }

      if (type === "DashboardGetRequest") {
        const v = value as { id: string };
        const err = validateDashboardId(v.id);
        if (err) {
          sendBytes(
            res,
            200,
            queryFrame("StreamError", { code: QueryErrCode.BAD_REQUEST, message: err }),
          );
          return;
        }
        const entry = state.dashboards.get(v.id);
        if (!entry) {
          sendBytes(
            res,
            200,
            queryFrame("DashboardGetResponse", { found: 0, etag: "", dashboard_json: "" }),
          );
          return;
        }
        sendBytes(
          res,
          200,
          queryFrame("DashboardGetResponse", {
            found: 1,
            etag: entry.etag,
            dashboard_json: entry.json,
          }),
        );
        return;
      }

      if (type === "DashboardPutRequest") {
        const v = value as { id: string; expected_etag: string; dashboard_json: string };
        const idErr = validateDashboardId(v.id);
        if (idErr) {
          sendBytes(
            res,
            200,
            queryFrame("StreamError", { code: QueryErrCode.BAD_REQUEST, message: idErr }),
          );
          return;
        }
        let parsed: DashboardDocument;
        try {
          parsed = JSON.parse(v.dashboard_json) as DashboardDocument;
        } catch {
          sendBytes(
            res,
            200,
            queryFrame("StreamError", {
              code: QueryErrCode.BAD_REQUEST,
              message: "invalid dashboard JSON",
            }),
          );
          return;
        }
        const existing = state.dashboards.get(v.id);
        const expected = v.expected_etag.trim();
        if (expected === "*") {
          if (existing) {
            sendBytes(
              res,
              200,
              queryFrame("StreamError", {
                code: QueryErrCode.CONFLICT,
                message: `dashboard '${v.id}' already exists`,
              }),
            );
            return;
          }
        } else if (expected !== "") {
          if (!existing || normalizeEtag(existing.etag) !== normalizeEtag(expected)) {
            sendBytes(
              res,
              200,
              queryFrame("StreamError", {
                code: QueryErrCode.CONFLICT,
                message: `dashboard '${v.id}' was modified concurrently`,
              }),
            );
            return;
          }
        }
        const etag = `etag-${v.id}-${++state.etagCounter}`;
        const storedDoc: DashboardDocument = {
          ...parsed,
          id: v.id,
          updated_at_ms: parsed.updated_at_ms || Date.now(),
        };
        const json = JSON.stringify(storedDoc);
        state.dashboards.set(v.id, { doc: storedDoc, json, etag });
        sendBytes(res, 200, queryFrame("DashboardPutResponse", { etag, dashboard_json: json }));
        return;
      }

      if (type === "DashboardDeleteRequest") {
        const v = value as { id: string; expected_etag: string };
        const idErr = validateDashboardId(v.id);
        if (idErr) {
          sendBytes(
            res,
            200,
            queryFrame("StreamError", { code: QueryErrCode.BAD_REQUEST, message: idErr }),
          );
          return;
        }
        const existing = state.dashboards.get(v.id);
        if (!existing) {
          sendBytes(res, 200, queryFrame("DashboardDeleteResponse", { deleted: 0 }));
          return;
        }
        const expected = v.expected_etag.trim();
        if (expected !== "" && normalizeEtag(existing.etag) !== normalizeEtag(expected)) {
          sendBytes(
            res,
            200,
            queryFrame("StreamError", {
              code: QueryErrCode.CONFLICT,
              message: `dashboard '${v.id}' was modified concurrently`,
            }),
          );
          return;
        }
        state.dashboards.delete(v.id);
        sendBytes(res, 200, queryFrame("DashboardDeleteResponse", { deleted: 1 }));
        return;
      }

      sendBytes(
        res,
        200,
        queryFrame("StreamError", {
          code: QueryErrCode.BAD_REQUEST,
          message: `unsupported request frame: ${type}`,
        }),
      );
      return;
    }

    // ── Live tail streaming relay: POST /api/tail ────────────────────
    if (pathname === "/api/tail" && method === "POST") {
      const target = resolveTarget(req);
      if (!target) {
        sendJson(res, 400, { error: "unknown target" });
        return;
      }
      if (!target.live) {
        sendJson(res, 409, { error: "live tail not configured for this target" });
        return;
      }
      const raw = await readBody(req);
      const frames = deframe(raw);
      let subscribedSignal: number = Signal.Logs;
      for (const body of frames) {
        const dec = new FrameDecoder(body).decode() as unknown as {
          msg: { type: string; value: { signal?: number } };
        };
        if (dec.msg.type === "Subscribe" && typeof dec.msg.value.signal === "number") {
          subscribedSignal = dec.msg.value.signal;
        }
      }

      res.writeHead(200, {
        "content-type": "application/octet-stream",
        "cache-control": "no-store",
        "transfer-encoding": "chunked",
      });
      res.write(
        Buffer.from(
          ingestFrame("HelloAck", {
            protocol_version: PROTOCOL_VERSION_V0,
            writer_id: "mock-queryd",
            session_id: 1n,
            capabilities: 0,
            suggested_batch_bytes: 65536,
            max_batch_bytes: 1048576,
            max_inflight_batches: 4,
          }),
        ),
      );

      let seq = 0;
      const emit = () => {
        if (res.writableEnded || res.destroyed) return;
        seq += 1;
        const ts = BigInt(Date.now()) * 1_000_000n;
        if (subscribedSignal === Signal.Logs) {
          res.write(
            Buffer.from(
              ingestFrame("TailRecord", {
                signal: Signal.Logs,
                ts_unix_nano: ts,
                severity: seq % 3 === 0 ? 17 : 9,
                labels: [
                  { key: "service", value: "api" },
                  { key: "env", value: "prod" },
                ],
                body: `live tail event #${seq} from mock ingester`,
                attributes: [{ key: "seq", value: String(seq) }],
              }),
            ),
          );
        } else {
          res.write(
            Buffer.from(
              ingestFrame("TailSample", {
                signal: Signal.Metrics,
                ts_unix_nano: ts,
                metric_type: 1,
                series_fingerprint: METRIC_SERIES[0]!.fp,
                value: 150 + seq * 3.5,
                labels: [
                  { key: "__name__", value: "http_requests_total" },
                  { key: "service", value: "api" },
                ],
              }),
            ),
          );
        }
      };

      emit();
      const timer = setInterval(emit, 180);
      req.on("close", () => clearInterval(timer));
      res.on("close", () => clearInterval(timer));
      return;
    }

    // ── Alerts REST API: /api/v1/alerts/* ────────────────────────────
    if (pathname.startsWith("/api/v1/alerts/")) {
      const target = resolveTarget(req);
      if (!target || !target.alerts) {
        sendJson(res, 409, { error: "alerts not configured for target" });
        return;
      }
      const isMutation = method !== "GET" && method !== "HEAD";
      if (isMutation) {
        if (!target.alert_mutations) {
          sendJson(res, 403, { error: "alert mutations are disabled for this target" });
          return;
        }
        if (!requireCsrf(req, session)) {
          sendJson(res, 403, { error: "invalid or missing CSRF token" });
          return;
        }
      }

      const sub = pathname.slice("/api/v1/alerts".length);

      // 1. Monitors
      if (sub === "/monitors" && method === "GET") {
        sendJson(res, 200, { monitors: Array.from(state.monitors.values()), next: null });
        return;
      }
      if (sub === "/monitors/validate" && method === "POST") {
        const monitor = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as AlertMonitor;
        const err = validateMonitorBody(monitor);
        if (err) {
          sendJson(res, 400, { error: err });
          return;
        }
        sendJson(res, 200, { ok: true });
        return;
      }
      if (sub === "/monitors" && method === "POST") {
        const monitor = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as AlertMonitor;
        const err = validateMonitorBody(monitor);
        if (err) {
          sendJson(res, 400, { error: err });
          return;
        }
        const now = `${Date.now()}000000`;
        const id = monitor.id || `mon-${crypto.randomBytes(4).toString("hex")}`;
        const saved: AlertMonitor = {
          ...monitor,
          id,
          revision: "1",
          created_at_unix_nano: now,
          updated_at_unix_nano: now,
        };
        const summary: MonitorSummary = {
          monitor: saved,
          state: {
            monitor_revision: 1,
            status: saved.enabled ? "inactive" : "disabled",
            since_unix_nano: now,
            last_evaluated_at_unix_nano: now,
            last_slot_id: "slot-new",
            last_value: null,
            last_error_class: null,
            transition_sequence: "1",
            stale: false,
          },
        };
        state.monitors.set(id, summary);
        sendJson(res, 201, summary);
        return;
      }
      const monMatch = /^\/monitors\/([^/]+)$/.exec(sub);
      if (monMatch) {
        const id = decodeURIComponent(monMatch[1]!);
        const existing = state.monitors.get(id);
        if (!existing) {
          sendJson(res, 404, { error: "monitor not found" });
          return;
        }
        const ifMatch = parseIfMatch(req);
        if (ifMatch && ifMatch !== existing.monitor.revision) {
          sendJson(res, 409, { error: "monitor revision conflict" });
          return;
        }
        if (method === "PUT") {
          const incoming = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as AlertMonitor;
          const err = validateMonitorBody(incoming);
          if (err) {
            sendJson(res, 400, { error: err });
            return;
          }
          const nextRev = String(Number(existing.monitor.revision) + 1);
          const now = `${Date.now()}000000`;
          const updated: MonitorSummary = {
            monitor: {
              ...incoming,
              id,
              revision: nextRev,
              created_at_unix_nano: existing.monitor.created_at_unix_nano,
              updated_at_unix_nano: now,
            },
            state: existing.state
              ? {
                  ...existing.state,
                  monitor_revision: Number(nextRev),
                  status: incoming.enabled ? existing.state.status : "disabled",
                }
              : null,
          };
          state.monitors.set(id, updated);
          sendJson(res, 200, updated);
          return;
        }
        if (method === "DELETE") {
          state.monitors.delete(id);
          res.writeHead(204);
          res.end();
          return;
        }
      }

      // 2. Silences
      if (sub === "/silences" && method === "GET") {
        sendJson(res, 200, { silences: Array.from(state.silences.values()) });
        return;
      }
      if (sub === "/silences" && method === "POST") {
        const body = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as SilenceWrite;
        const nowMs = Date.now();
        const nowNs = `${nowMs}000000`;
        const id = `sil-${crypto.randomBytes(4).toString("hex")}`;
        const starts = body.starts_at_unix_nano ?? nowNs;
        const status: Silence["status"] =
          Number(BigInt(starts) / 1_000_000n) > nowMs ? "scheduled" : "active";
        const saved: Silence = {
          id,
          revision: "1",
          scope: body.scope,
          reason: body.reason,
          starts_at_unix_nano: starts,
          ends_at_unix_nano: body.ends_at_unix_nano,
          created_at_unix_nano: nowNs,
          updated_at_unix_nano: nowNs,
          status,
        };
        state.silences.set(id, saved);
        sendJson(res, 201, saved);
        return;
      }
      const silMatch = /^\/silences\/([^/]+)$/.exec(sub);
      if (silMatch) {
        const id = decodeURIComponent(silMatch[1]!);
        const existing = state.silences.get(id);
        if (!existing) {
          sendJson(res, 404, { error: "silence not found" });
          return;
        }
        const ifMatch = parseIfMatch(req);
        if (ifMatch && ifMatch !== existing.revision) {
          sendJson(res, 409, { error: "silence revision conflict" });
          return;
        }
        const nowNs = `${Date.now()}000000`;
        const nextRev = String(Number(existing.revision) + 1);
        if (method === "PUT") {
          const body = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as SilenceWrite;
          const updated: Silence = {
            ...existing,
            revision: nextRev,
            scope: body.scope,
            reason: body.reason,
            starts_at_unix_nano: body.starts_at_unix_nano ?? existing.starts_at_unix_nano,
            ends_at_unix_nano: body.ends_at_unix_nano,
            updated_at_unix_nano: nowNs,
          };
          state.silences.set(id, updated);
          sendJson(res, 200, updated);
          return;
        }
        if (method === "DELETE") {
          const ended: Silence = {
            ...existing,
            revision: nextRev,
            ends_at_unix_nano: nowNs,
            updated_at_unix_nano: nowNs,
            status: "ended",
          };
          state.silences.set(id, ended);
          sendJson(res, 200, ended);
          return;
        }
      }

      // 3. Notification targets
      if (sub === "/notification-targets" && method === "GET") {
        sendJson(res, 200, { targets: Array.from(state.notificationTargets.values()), next: null });
        return;
      }
      if (sub === "/notification-targets/validate" && method === "POST") {
        const body = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as NotificationTargetWrite;
        if (!body.name?.trim()) {
          sendJson(res, 400, { error: "name is required" });
          return;
        }
        sendJson(res, 200, { ok: true });
        return;
      }
      if (sub === "/notification-targets" && method === "POST") {
        const body = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as NotificationTargetWrite;
        const nowNs = `${Date.now()}000000`;
        const id = `nt-${crypto.randomBytes(4).toString("hex")}`;
        const saved: NotificationTargetView = {
          schema_version: 1,
          id,
          revision: "1",
          name: body.name,
          enabled: body.enabled,
          kind: body.kind,
          timeout_ms: body.timeout_ms,
          headers: body.headers,
          format: body.format,
          secret_configured: body.secret.action === "set" && body.secret.value.length > 0,
          created_at_unix_nano: nowNs,
          updated_at_unix_nano: nowNs,
        };
        state.notificationTargets.set(id, saved);
        sendJson(res, 201, saved);
        return;
      }
      const ntActionMatch = /^\/notification-targets\/([^/]+)\/(preview|test)$/.exec(sub);
      if (ntActionMatch && method === "POST") {
        const id = decodeURIComponent(ntActionMatch[1]!);
        const action = ntActionMatch[2]!;
        const existing = state.notificationTargets.get(id);
        if (!existing) {
          sendJson(res, 404, { error: "notification target not found" });
          return;
        }
        if (action === "preview") {
          const sample = JSON.stringify(
            { transition: "firing", monitor_name: "Sample Monitor", target: existing.name },
            null,
            2,
          );
          const sha = crypto.createHash("sha256").update(sample).digest("hex");
          sendJson(res, 200, { content_type: "application/json", body: sample, body_sha256: sha });
          return;
        }
        sendJson(res, 200, {
          event_id: `test-${crypto.randomBytes(4).toString("hex")}`,
          outcome: "accepted",
          http_status: 200,
          error_class: null,
          duration_ms: 42,
        });
        return;
      }
      const ntMatch = /^\/notification-targets\/([^/]+)$/.exec(sub);
      if (ntMatch) {
        const id = decodeURIComponent(ntMatch[1]!);
        const existing = state.notificationTargets.get(id);
        if (!existing) {
          sendJson(res, 404, { error: "notification target not found" });
          return;
        }
        const ifMatch = parseIfMatch(req);
        if (ifMatch && ifMatch !== existing.revision) {
          sendJson(res, 409, { error: "notification target revision conflict" });
          return;
        }
        if (method === "PUT") {
          const body = JSON.parse(Buffer.from(await readBody(req)).toString("utf8")) as NotificationTargetWrite;
          const nextRev = String(Number(existing.revision) + 1);
          const updated: NotificationTargetView = {
            ...existing,
            revision: nextRev,
            name: body.name,
            enabled: body.enabled,
            kind: body.kind,
            timeout_ms: body.timeout_ms,
            headers: body.headers,
            format: body.format,
            secret_configured:
              body.secret.action === "set"
                ? body.secret.value.length > 0
                : body.secret.action === "clear"
                  ? false
                  : existing.secret_configured,
            updated_at_unix_nano: `${Date.now()}000000`,
          };
          state.notificationTargets.set(id, updated);
          sendJson(res, 200, updated);
          return;
        }
        if (method === "DELETE") {
          state.notificationTargets.delete(id);
          res.writeHead(204);
          res.end();
          return;
        }
      }

      // 4. Notification deliveries
      if (sub === "/notification-deliveries/summary" && method === "GET") {
        sendJson(res, 200, { counts: state.deliveryCounts });
        return;
      }
      if (sub === "/notification-deliveries" && method === "GET") {
        const statusFilter = url.searchParams.get("status");
        const monitorFilter = url.searchParams.get("monitor");
        const filtered = state.deliveries.filter((d) => {
          if (statusFilter && d.status !== statusFilter) return false;
          if (monitorFilter && d.monitor_id !== monitorFilter) return false;
          return true;
        });
        sendJson(res, 200, { deliveries: filtered, next: null });
        return;
      }
      const delivMatch = /^\/notification-deliveries\/([^/]+)$/.exec(sub);
      if (delivMatch && method === "GET") {
        const id = decodeURIComponent(delivMatch[1]!);
        const detail = state.deliveryDetails[id];
        if (!detail) {
          sendJson(res, 404, { error: "delivery not found" });
          return;
        }
        sendJson(res, 200, detail);
        return;
      }

      sendJson(res, 404, { error: `unknown alerts endpoint: ${method} ${sub}` });
      return;
    }

    sendJson(res, 404, { error: `unknown mock API endpoint: ${method} ${pathname}` });
  };
}
