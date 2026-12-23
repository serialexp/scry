import { createStore, produce } from "solid-js/store";

export type AlertSignal = "metrics" | "logs" | "traces" | "profiles";
export type AlertComparator = "lt" | "lte" | "gt" | "gte" | "eq" | "ne";
export type NoDataPolicy = "no_data" | "firing";
export type ExecutionErrorPolicy = "keep_last" | "error" | "firing";
export type AlertStatus =
  | "inactive"
  | "pending"
  | "firing"
  | "recovering"
  | "no_data"
  | "error"
  | "disabled";

export interface EqualityMatcher {
  name: string;
  value: string;
}

export interface AlertMonitor {
  schema_version: number;
  id: string;
  revision: string;
  name: string;
  enabled: boolean;
  query: {
    target_id: string;
    signal: AlertSignal;
    matchers: EqualityMatcher[];
    lookback_seconds: number;
    sql: string;
  };
  condition: { comparator: AlertComparator; threshold: number };
  every_seconds: number;
  jitter_seconds: number;
  for_seconds: number;
  recover_for_seconds: number;
  no_data: NoDataPolicy;
  execution_error: ExecutionErrorPolicy;
  labels: [string, string][];
  annotations: [string, string][];
  notification_target_ids: string[];
  created_at_unix_nano: string;
  updated_at_unix_nano: string;
}

export interface AlertInstanceState {
  /** A number, unlike `AlertMonitor.revision`. */
  monitor_revision: number;
  status: AlertStatus;
  since_unix_nano: string;
  last_evaluated_at_unix_nano: string;
  last_slot_id: string;
  last_value: number | null;
  last_error_class: string | null;
  transition_sequence: string;
  stale: boolean;
}

export interface MonitorSummary {
  monitor: AlertMonitor;
  state: AlertInstanceState | null;
}

export interface MonitorDraft {
  name: string;
  enabled: boolean;
  signal: AlertSignal;
  sql: string;
  lookbackSeconds: string;
  comparator: AlertComparator;
  threshold: string;
  everySeconds: string;
  jitterSeconds: string;
  forSeconds: string;
  recoverForSeconds: string;
  noData: NoDataPolicy;
  executionError: ExecutionErrorPolicy;
  notificationTargetIds: string[];
}

/** The service's own limit on targets per monitor. */
export const MAX_NOTIFICATION_TARGETS = 7;
/** The service's own minimum evaluation interval (seconds). */
export const MIN_MONITOR_INTERVAL_SECONDS = 10;

export const EMPTY_DRAFT: MonitorDraft = {
  name: "",
  enabled: true,
  signal: "metrics",
  sql: "",
  lookbackSeconds: "300",
  comparator: "gt",
  threshold: "0",
  everySeconds: "60",
  jitterSeconds: "0",
  forSeconds: "0",
  recoverForSeconds: "0",
  noData: "no_data",
  executionError: "error",
  notificationTargetIds: [],
};

export class AlertApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly conflict = false,
  ) {
    super(message);
    this.name = "AlertApiError";
  }
}

export type Fetch = typeof globalThis.fetch;

/** The default for API clients. Browsers reject native `fetch` when it is called
 *  as a method of another object, which `this.fetcher(…)` would do. */
export const browserFetch: Fetch = (input, init) => globalThis.fetch(input, init);

function endpoint(path: string): string {
  return `/api/v1/alerts${path}`;
}

export function targetHeaders(targetId: string): Headers {
  const headers = new Headers();
  if (targetId) headers.set("x-scry-target", targetId);
  return headers;
}

export async function responseError(response: Response): Promise<AlertApiError> {
  let message = `Alert API request failed (${response.status})`;
  const text = await response.text();
  if (text) {
    try {
      const body = JSON.parse(text) as { error?: string; message?: string };
      message = body.error ?? body.message ?? message;
    } catch {
      message = text;
    }
  }
  return new AlertApiError(message, response.status, response.status === 409 || response.status === 412);
}

async function csrfToken(fetcher: Fetch): Promise<string> {
  // Fetch per mutation. A cached nonce would outlive logout/login because the
  // module-level clients survive session changes.
  const response = await fetcher("/api/csrf", { credentials: "same-origin" });
  if (!response.ok) throw await responseError(response);
  const body = (await response.json()) as { csrfToken?: string; csrf_token?: string };
  const token = body.csrfToken ?? body.csrf_token;
  if (!token) throw new AlertApiError("CSRF response did not contain a token", 500);
  return token;
}

export async function mutationHeaders(fetcher: Fetch, targetId: string, expectedRevision = "0"): Promise<Headers> {
  const headers = targetHeaders(targetId);
  headers.set("content-type", "application/json");
  headers.set("x-scry-csrf", await csrfToken(fetcher));
  headers.set("Idempotency-Key", crypto.randomUUID());
  headers.set("If-Match", `"${expectedRevision}"`);
  return headers;
}

export class AlertApiClient {
  constructor(private readonly fetcher: Fetch = browserFetch) {}

  private mutationHeaders(targetId: string, expectedRevision?: string): Promise<Headers> {
    return mutationHeaders(this.fetcher, targetId, expectedRevision);
  }

  async list(targetId: string): Promise<MonitorSummary[]> {
    const monitors: MonitorSummary[] = [];
    let next: string | null = null;
    do {
      const query = new URLSearchParams({ limit: "500" });
      if (next) query.set("after", next);
      const response = await this.fetcher(`${endpoint("/monitors")}?${query}`, {
        credentials: "same-origin",
        headers: targetHeaders(targetId),
      });
      if (!response.ok) throw await responseError(response);
      const body = (await response.json()) as { monitors: MonitorSummary[]; next?: string | null } | MonitorSummary[];
      if (Array.isArray(body)) {
        monitors.push(...body);
        next = null;
      } else {
        monitors.push(...body.monitors);
        next = body.next ?? null;
      }
      if (monitors.length > 10_000) {
        throw new AlertApiError("Monitor list exceeds the browser safety limit", 507);
      }
    } while (next);
    return monitors;
  }

  async validate(targetId: string, monitor: AlertMonitor): Promise<void> {
    const response = await this.fetcher(endpoint("/monitors/validate"), {
      method: "POST",
      credentials: "same-origin",
      headers: await this.mutationHeaders(targetId),
      body: JSON.stringify(monitor),
    });
    if (!response.ok) throw await responseError(response);
  }

  async create(targetId: string, monitor: AlertMonitor): Promise<MonitorSummary> {
    const response = await this.fetcher(endpoint("/monitors"), {
      method: "POST",
      credentials: "same-origin",
      headers: await this.mutationHeaders(targetId),
      body: JSON.stringify(monitor),
    });
    if (!response.ok) throw await responseError(response);
    return (await response.json()) as MonitorSummary;
  }

  async update(targetId: string, monitor: AlertMonitor, expectedRevision: string): Promise<MonitorSummary> {
    const response = await this.fetcher(endpoint(`/monitors/${encodeURIComponent(monitor.id)}`), {
      method: "PUT",
      credentials: "same-origin",
      headers: await this.mutationHeaders(targetId, expectedRevision),
      body: JSON.stringify(monitor),
    });
    if (!response.ok) throw await responseError(response);
    return (await response.json()) as MonitorSummary;
  }

  async remove(targetId: string, id: string, expectedRevision: string): Promise<void> {
    const response = await this.fetcher(endpoint(`/monitors/${encodeURIComponent(id)}`), {
      method: "DELETE",
      credentials: "same-origin",
      headers: await this.mutationHeaders(targetId, expectedRevision),
    });
    if (!response.ok) throw await responseError(response);
  }
}

function positiveInteger(value: string, label: string, allowZero = false): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < (allowZero ? 0 : 1)) {
    throw new Error(`${label} must be ${allowZero ? "a non-negative" : "a positive"} whole number`);
  }
  return parsed;
}

export function monitorFromDraft(
  draft: MonitorDraft,
  targetId: string,
  current?: AlertMonitor,
  nowMs = Date.now(),
  id: string = crypto.randomUUID(),
): AlertMonitor {
  const threshold = Number(draft.threshold);
  if (!draft.name.trim()) throw new Error("Name is required");
  if (!targetId) throw new Error("Select a query target");
  if (!draft.sql.trim()) throw new Error("A restricted scalar SQL query is required");
  if (!Number.isFinite(threshold)) throw new Error("Threshold must be a finite number");
  if (draft.notificationTargetIds.length > MAX_NOTIFICATION_TARGETS) {
    throw new Error(`Select at most ${MAX_NOTIFICATION_TARGETS} notification targets`);
  }
  const now = (BigInt(nowMs) * 1_000_000n).toString();
  return {
    schema_version: 1,
    id: current?.id ?? id,
    revision: current ? (BigInt(current.revision) + 1n).toString() : "1",
    name: draft.name.trim(),
    enabled: draft.enabled,
    query: {
      target_id: targetId,
      signal: draft.signal,
      matchers: current?.query.matchers ?? [],
      lookback_seconds: positiveInteger(draft.lookbackSeconds, "Lookback"),
      sql: draft.sql.trim(),
    },
    condition: { comparator: draft.comparator, threshold },
    every_seconds: (() => {
      const seconds = positiveInteger(draft.everySeconds, "Interval");
      if (seconds < MIN_MONITOR_INTERVAL_SECONDS) {
        throw new Error(`Interval must be at least ${MIN_MONITOR_INTERVAL_SECONDS} seconds`);
      }
      return seconds;
    })(),
    jitter_seconds: positiveInteger(draft.jitterSeconds, "Jitter", true),
    for_seconds: positiveInteger(draft.forSeconds, "For duration", true),
    recover_for_seconds: positiveInteger(draft.recoverForSeconds, "Recovery duration", true),
    no_data: draft.noData,
    execution_error: draft.executionError,
    labels: current?.labels ?? [],
    annotations: current?.annotations ?? [],
    notification_target_ids: [...draft.notificationTargetIds],
    created_at_unix_nano: current?.created_at_unix_nano ?? now,
    updated_at_unix_nano: now,
  };
}

export function draftFromMonitor(monitor: AlertMonitor): MonitorDraft {
  return {
    name: monitor.name,
    enabled: monitor.enabled,
    signal: monitor.query.signal,
    sql: monitor.query.sql,
    lookbackSeconds: String(monitor.query.lookback_seconds),
    comparator: monitor.condition.comparator,
    threshold: String(monitor.condition.threshold),
    everySeconds: String(monitor.every_seconds),
    jitterSeconds: String(monitor.jitter_seconds),
    forSeconds: String(monitor.for_seconds),
    recoverForSeconds: String(monitor.recover_for_seconds),
    noData: monitor.no_data,
    executionError: monitor.execution_error,
    notificationTargetIds: [...monitor.notification_target_ids],
  };
}

export type DisplayAlertStatus = AlertStatus | "stale" | "unavailable";

export function displayStatus(summary: MonitorSummary): DisplayAlertStatus {
  if (summary.state && String(summary.state.monitor_revision) !== summary.monitor.revision) return "unavailable";
  if (!summary.monitor.enabled) return "disabled";
  if (!summary.state) return "unavailable";
  if (summary.state.stale) return "stale";
  return summary.state.status;
}

interface AlertStoreState {
  monitors: MonitorSummary[];
  /** Query target whose monitors are loaded; null until the first success. */
  loadedTarget: string | null;
  loading: boolean;
  saving: boolean;
  error: string | null;
  conflict: string | null;
  validated: boolean;
}

export function createAlertStore(client = new AlertApiClient()) {
  const [alerts, setAlerts] = createStore<AlertStoreState>({
    monitors: [], loadedTarget: null, loading: false, saving: false, error: null, conflict: null, validated: false,
  });

  let activeTarget: string | undefined;
  let generation = 0;

  const fail = (error: unknown) => {
    const apiError = error instanceof AlertApiError ? error : null;
    const message = error instanceof Error ? error.message : String(error);
    setAlerts({ error: message, conflict: apiError?.conflict ? `${message}. Reload before applying your changes again.` : null });
  };

  const isCurrent = (targetId: string, operationGeneration: number) =>
    generation === operationGeneration && (activeTarget === undefined || activeTarget === targetId);

  const load = async (targetId: string) => {
    const targetChanged = activeTarget !== undefined && activeTarget !== targetId;
    activeTarget = targetId;
    const operationGeneration = ++generation;
    setAlerts({
      ...(targetChanged ? { monitors: [], loadedTarget: null } : {}),
      loading: true,
      saving: false,
      error: null,
      conflict: null,
      validated: false,
    });
    try {
      const monitors = await client.list(targetId);
      if (isCurrent(targetId, operationGeneration)) setAlerts({ monitors, loadedTarget: targetId, loading: false });
    } catch (error) {
      if (isCurrent(targetId, operationGeneration)) {
        fail(error);
        setAlerts("loading", false);
      }
    }
  };

  const validate = async (targetId: string, monitor: AlertMonitor) => {
    const operationGeneration = generation;
    setAlerts({ saving: true, error: null, conflict: null, validated: false });
    try {
      await client.validate(targetId, monitor);
      if (!isCurrent(targetId, operationGeneration)) return false;
      setAlerts({ saving: false, validated: true });
      return true;
    } catch (error) {
      if (!isCurrent(targetId, operationGeneration)) return false;
      fail(error);
      setAlerts("saving", false);
      return false;
    }
  };

  const save = async (targetId: string, monitor: AlertMonitor, expectedRevision?: string) => {
    const operationGeneration = generation;
    setAlerts({ saving: true, error: null, conflict: null, validated: false });
    try {
      const summary = expectedRevision === undefined
        ? await client.create(targetId, monitor)
        : await client.update(targetId, monitor, expectedRevision);
      if (!isCurrent(targetId, operationGeneration)) return false;
      setAlerts(produce((state) => {
        const index = state.monitors.findIndex((entry) => entry.monitor.id === summary.monitor.id);
        if (index < 0) state.monitors.unshift(summary);
        else state.monitors[index] = summary;
        state.saving = false;
      }));
      return true;
    } catch (error) {
      if (!isCurrent(targetId, operationGeneration)) return false;
      fail(error);
      setAlerts("saving", false);
      return false;
    }
  };

  const remove = async (targetId: string, monitor: AlertMonitor) => {
    const operationGeneration = generation;
    setAlerts({ saving: true, error: null, conflict: null });
    try {
      await client.remove(targetId, monitor.id, monitor.revision);
      if (!isCurrent(targetId, operationGeneration)) return false;
      setAlerts(produce((state) => {
        state.monitors = state.monitors.filter((entry) => entry.monitor.id !== monitor.id);
        state.saving = false;
      }));
      return true;
    } catch (error) {
      if (!isCurrent(targetId, operationGeneration)) return false;
      fail(error);
      setAlerts("saving", false);
      return false;
    }
  };

  return { alerts, load, validate, save, remove };
}

export const alertStore = createAlertStore();
