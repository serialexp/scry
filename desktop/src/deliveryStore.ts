//! Notification deliveries: what alertd sent, is still trying to send, or gave
//! up on. Read-only; the service owns the retry schedule.

import { createStore, reconcile } from "solid-js/store";

import { browserFetch, responseError, targetHeaders, type Fetch } from "./alertStore";

export type DeliveryStatus = "pending" | "retrying" | "succeeded" | "delivery_failed" | "silenced";

export interface Delivery {
  event_id: string;
  monitor_id: string;
  monitor_name: string;
  target_id: string;
  target_name: string | null;
  transition: "firing" | "resolved";
  transition_sequence: string;
  status: DeliveryStatus;
  paused: boolean;
  blocked: boolean;
  /** Waiting for a silence, which ends at `next_attempt_at_unix_nano`. */
  held: boolean;
  attempt_count: number;
  created_at_unix_nano: string;
  /** Null while held: a silence does not use up the delivery window. */
  expires_at_unix_nano: string | null;
  next_attempt_at_unix_nano: string | null;
  last_result_at_unix_nano: string | null;
  last_http_status: number | null;
  last_error_class: string | null;
}

export interface DeliveryResult {
  attempt_id: string;
  outcome: "accepted" | "retryable_failure" | "permanent_failure" | "abandoned" | "held" | "released" | "silenced";
  http_status: number | null;
  error_class: string | null;
  started_at_unix_nano: string;
  finished_at_unix_nano: string;
}

export interface DeliveryDetail {
  delivery: Delivery;
  results: DeliveryResult[];
}

export interface DeliveryCount {
  status: DeliveryStatus;
  count: number;
  oldest_created_at_unix_nano: string;
}

/** The service accepts one filter at a time. */
export type DeliveryFilter =
  | { by: "all" }
  | { by: "monitor"; value: string }
  | { by: "status"; value: DeliveryStatus };

export const DELIVERY_STATUSES: readonly DeliveryStatus[] = ["pending", "retrying", "succeeded", "delivery_failed", "silenced"];

const STATUS_LABELS: Record<DeliveryStatus, string> = {
  pending: "pending",
  retrying: "retrying",
  succeeded: "delivered",
  delivery_failed: "failed",
  silenced: "silenced",
};

export function statusLabel(status: DeliveryStatus): string {
  return STATUS_LABELS[status];
}

/** What a row shows: a silence, a pause, or an earlier notification explains an
 *  unfinished delivery better than its retry state does. */
export function displayDelivery(delivery: Delivery): { label: string; tone: string } {
  if (delivery.held) return { label: "held", tone: "held" };
  if (delivery.paused) return { label: "paused", tone: "paused" };
  if (delivery.blocked) return { label: "waiting", tone: "waiting" };
  return { label: statusLabel(delivery.status), tone: delivery.status };
}

const ERROR_TEXT: Record<string, string> = {
  target_deleted: "The notification target was deleted.",
  target_disabled: "The notification target stayed disabled until the delivery expired.",
  horizon_expired: "The delivery window ended before the receiver accepted it.",
  intent_corrupt: "The stored notification could not be read.",
  target_revision_corrupt: "The stored target configuration could not be read.",
  target_unreadable: "The target configuration could not be read.",
  secret: "The signing secret could not be read or decrypted.",
  dns: "The receiver's name did not resolve.",
  network_policy: "The receiver's address is not public.",
  connect: "Could not connect to the receiver.",
  timeout: "The receiver did not answer in time.",
  transport: "The connection to the receiver failed.",
};

export function explainFailure(errorClass: string | null, httpStatus: number | null): string | null {
  if (httpStatus !== null && errorClass !== null) return `The receiver answered HTTP ${httpStatus}.`;
  if (errorClass === null) return null;
  return ERROR_TEXT[errorClass] ?? `Failed: ${errorClass.replaceAll("_", " ")}.`;
}

export function explainResult(result: DeliveryResult): string | null {
  switch (result.outcome) {
    case "accepted": return `Accepted with HTTP ${result.http_status}.`;
    case "held": return "Held, because a silence covers the monitor.";
    case "released": return "Released, because the silence ended and the alert is still firing.";
    case "silenced": return "Not sent: the alert was over before its silence was.";
    default: return explainFailure(result.error_class, result.http_status);
  }
}

const BASE = "/api/v1/alerts/notification-deliveries";
export const DELIVERY_PAGE = 100;
/** The service's page limit. */
const MAX_PAGE = 500;

export class DeliveryApiClient {
  constructor(private readonly fetcher: Fetch = browserFetch) {}

  private async get<T>(targetId: string, path: string): Promise<T> {
    const response = await this.fetcher(`${BASE}${path}`, {
      credentials: "same-origin",
      headers: targetHeaders(targetId),
    });
    if (!response.ok) throw await responseError(response);
    return (await response.json()) as T;
  }

  list(targetId: string, filter: DeliveryFilter, limit: number, after?: string) {
    const query = new URLSearchParams({ limit: String(limit) });
    if (filter.by !== "all") query.set(filter.by, filter.value);
    if (after) query.set("after", after);
    return this.get<{ deliveries: Delivery[]; next: string | null }>(targetId, `?${query}`);
  }

  async counts(targetId: string): Promise<DeliveryCount[]> {
    return (await this.get<{ counts: DeliveryCount[] }>(targetId, "/summary")).counts;
  }

  detail(targetId: string, eventId: string): Promise<DeliveryDetail> {
    return this.get(targetId, `/${encodeURIComponent(eventId)}`);
  }
}

interface DeliveryState {
  deliveries: Delivery[];
  next: string | null;
  counts: DeliveryCount[];
  loading: boolean;
  error: string | null;
  /** The expanded delivery; `detail` follows once loaded. */
  openId: string | null;
  detail: DeliveryDetail | null;
}

export function createDeliveryStore(client = new DeliveryApiClient()) {
  const [deliveries, setDeliveries] = createStore<DeliveryState>({
    deliveries: [], next: null, counts: [], loading: false, error: null, openId: null, detail: null,
  });
  // Bumped by every list request, so only the newest one is applied.
  let generation = 0;
  let scope = "";

  const message = (error: unknown) => (error instanceof Error ? error.message : String(error));

  const loadDetail = async (targetId: string, eventId: string) => {
    const operationScope = scope;
    const isOpen = () => scope === operationScope && deliveries.openId === eventId;
    try {
      const detail = await client.detail(targetId, eventId);
      if (isOpen()) setDeliveries("detail", detail);
    } catch (error) {
      if (isOpen()) setDeliveries("error", message(error));
    }
  };

  /** Load the newest deliveries. Repeating it for the same target and filter
   *  refreshes in place and keeps as many rows as were already loaded. */
  const load = async (targetId: string, filter: DeliveryFilter) => {
    const nextScope = JSON.stringify([targetId, filter]);
    const operationGeneration = ++generation;
    if (nextScope !== scope) {
      scope = nextScope;
      setDeliveries({ deliveries: [], next: null, openId: null, detail: null });
    }
    setDeliveries({ loading: true, error: null });
    const limit = Math.min(MAX_PAGE, Math.max(DELIVERY_PAGE, deliveries.deliveries.length));
    const openId = deliveries.openId;
    try {
      const [page, counts] = await Promise.all([
        client.list(targetId, filter, limit),
        client.counts(targetId),
        openId ? loadDetail(targetId, openId) : undefined,
      ]);
      if (generation !== operationGeneration) return;
      // Keep unchanged rows, so a poll does not rebuild the list under the reader.
      setDeliveries("deliveries", reconcile(page.deliveries, { key: "event_id" }));
      setDeliveries({ next: page.next, counts, loading: false });
    } catch (error) {
      if (generation === operationGeneration) setDeliveries({ error: message(error), loading: false });
    }
  };

  const loadMore = async (targetId: string, filter: DeliveryFilter) => {
    const after = deliveries.next;
    if (!after || deliveries.loading) return;
    const operationGeneration = ++generation;
    setDeliveries({ loading: true, error: null });
    try {
      const page = await client.list(targetId, filter, DELIVERY_PAGE, after);
      if (generation !== operationGeneration) return;
      setDeliveries((state) => ({
        deliveries: [...state.deliveries, ...page.deliveries], next: page.next, loading: false,
      }));
    } catch (error) {
      if (generation === operationGeneration) setDeliveries({ error: message(error), loading: false });
    }
  };

  const toggle = async (targetId: string, eventId: string) => {
    const opening = deliveries.openId !== eventId;
    setDeliveries({ openId: opening ? eventId : null, detail: null });
    if (opening) await loadDetail(targetId, eventId);
  };

  return { deliveries, load, loadMore, toggle };
}

export const deliveryStore = createDeliveryStore();
