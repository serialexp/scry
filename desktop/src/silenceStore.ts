//! Silences: time-bounded holds on the notifications of some or all monitors.

import { createStore, reconcile } from "solid-js/store";

import { AlertApiError, browserFetch, mutationHeaders, responseError, targetHeaders, type Fetch } from "./alertStore";
import { fromLocalInput, msToNanos, nanosToMs, toLocalInput } from "./alertTime";

export type SilenceScope = { kind: "all" } | { kind: "monitors"; ids: string[] };

export interface Silence {
  id: string;
  revision: string;
  scope: SilenceScope;
  reason: string;
  starts_at_unix_nano: string;
  ends_at_unix_nano: string;
  created_at_unix_nano: string;
  updated_at_unix_nano: string;
  status: "scheduled" | "active" | "ended";
}

export interface SilenceWrite {
  scope: SilenceScope;
  reason: string;
  /** Now, when absent. */
  starts_at_unix_nano?: string;
  ends_at_unix_nano: string;
}

export interface SilenceDraft {
  scope: SilenceScope["kind"];
  monitorIds: string[];
  reason: string;
  /** Local time; empty starts it now. */
  startsAt: string;
  endsAt: string;
}

/** The service's own limits. */
export const MAX_SILENCED_MONITORS = 50;
export const MAX_SILENCE_REASON = 200;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const MAX_SILENCE_MS = 90 * DAY;

export const SILENCE_PRESETS: readonly { label: string; ms: number }[] = [
  { label: "1 hour", ms: HOUR },
  { label: "4 hours", ms: 4 * HOUR },
  { label: "1 day", ms: DAY },
  { label: "1 week", ms: 7 * DAY },
];

/** The end field for a silence of `ms`, never shorter than that. */
export function endAfter(startsAt: string, ms: number, nowMs = Date.now()): string {
  const chosen = startsAt ? fromLocalInput(startsAt) : NaN;
  const end = (Number.isNaN(chosen) ? nowMs : chosen) + ms;
  return toLocalInput(Math.ceil(end / MINUTE) * MINUTE);
}

export function newSilenceDraft(monitorIds: string[] = [], nowMs = Date.now()): SilenceDraft {
  return { scope: "monitors", monitorIds, reason: "", startsAt: "", endsAt: endAfter("", HOUR, nowMs) };
}

export function draftFromSilence(silence: Silence): SilenceDraft {
  return {
    scope: silence.scope.kind,
    monitorIds: silence.scope.kind === "monitors" ? [...silence.scope.ids] : [],
    reason: silence.reason,
    startsAt: toLocalInput(nanosToMs(silence.starts_at_unix_nano)),
    endsAt: toLocalInput(nanosToMs(silence.ends_at_unix_nano)),
  };
}

export function silenceFromDraft(draft: SilenceDraft, existing?: Silence, nowMs = Date.now()): SilenceWrite {
  if (draft.scope === "monitors" && draft.monitorIds.length === 0) throw new Error("Select at least one monitor");
  // Fields hold whole minutes. One that was not changed keeps its exact time.
  const exact = (value: string, prior: string | undefined, label: string): string => {
    if (prior !== undefined && value === toLocalInput(nanosToMs(prior))) return prior;
    const ms = fromLocalInput(value);
    if (Number.isNaN(ms)) throw new Error(`${label} must be a date and time`);
    return msToNanos(ms);
  };
  const starts = draft.startsAt ? exact(draft.startsAt, existing?.starts_at_unix_nano, "Start") : undefined;
  const ends = exact(draft.endsAt, existing?.ends_at_unix_nano, "End");
  const startMs = starts === undefined ? nowMs : nanosToMs(starts);
  const endMs = nanosToMs(ends);
  if (endMs <= nowMs) throw new Error("The end must be in the future");
  if (endMs <= startMs) throw new Error("The end must be after the start");
  if (endMs - startMs > MAX_SILENCE_MS) throw new Error("A silence can last at most 90 days");
  return {
    scope: draft.scope === "all" ? { kind: "all" } : { kind: "monitors", ids: [...draft.monitorIds] },
    reason: draft.reason.trim(),
    ...(starts === undefined ? {} : { starts_at_unix_nano: starts }),
    ends_at_unix_nano: ends,
  };
}

/** When notifications of a monitor are allowed again, if they are held at
 *  `nowMs`. Silences that overlap or follow each other directly are one hold. */
export function silencedUntil(silences: readonly Silence[], monitorId: string, nowMs: number): string | null {
  const relevant = silences.filter(({ scope }) => scope.kind === "all" || scope.ids.includes(monitorId));
  const now = BigInt(nowMs) * 1_000_000n;
  let until = now;
  for (;;) {
    const next = relevant.reduce((latest, silence) => {
      const end = BigInt(silence.ends_at_unix_nano);
      return BigInt(silence.starts_at_unix_nano) <= until && end > latest ? end : latest;
    }, until);
    if (next === until) return until === now ? null : until.toString();
    until = next;
  }
}

const RANK: Record<Silence["status"], number> = { active: 0, scheduled: 1, ended: 2 };

/** Active ones first, by when they end; then upcoming; then the latest ended. */
export function compareSilences(a: Silence, b: Silence): number {
  if (a.status !== b.status) return RANK[a.status] - RANK[b.status];
  const key = a.status === "scheduled" ? "starts_at_unix_nano" : "ends_at_unix_nano";
  const order = nanosToMs(a[key]) - nanosToMs(b[key]);
  return a.status === "ended" ? -order : order;
}

const BASE = "/api/v1/alerts/silences";

export class SilenceApiClient {
  constructor(private readonly fetcher: Fetch = browserFetch) {}

  async list(targetId: string): Promise<Silence[]> {
    const response = await this.fetcher(BASE, { credentials: "same-origin", headers: targetHeaders(targetId) });
    if (!response.ok) throw await responseError(response);
    return ((await response.json()) as { silences: Silence[] }).silences;
  }

  private async mutate(method: string, targetId: string, path: string, revision?: string, body?: SilenceWrite): Promise<Silence> {
    const response = await this.fetcher(`${BASE}${path}`, {
      method,
      credentials: "same-origin",
      headers: await mutationHeaders(this.fetcher, targetId, revision),
      ...(body ? { body: JSON.stringify(body) } : {}),
    });
    if (!response.ok) throw await responseError(response);
    return (await response.json()) as Silence;
  }

  create(targetId: string, write: SilenceWrite): Promise<Silence> {
    return this.mutate("POST", targetId, "", undefined, write);
  }

  update(targetId: string, silence: Silence, write: SilenceWrite): Promise<Silence> {
    return this.mutate("PUT", targetId, `/${encodeURIComponent(silence.id)}`, silence.revision, write);
  }

  end(targetId: string, silence: Silence): Promise<Silence> {
    return this.mutate("DELETE", targetId, `/${encodeURIComponent(silence.id)}`, silence.revision);
  }
}

interface SilenceState {
  silences: Silence[];
  /** Query target whose silences are loaded; null until the first success. */
  loadedTarget: string | null;
  /** When they were loaded, which is when "is it silenced" was last answered. */
  loadedAtMs: number;
  loading: boolean;
  saving: boolean;
  error: string | null;
  conflict: string | null;
}

export function createSilenceStore(client = new SilenceApiClient()) {
  const [silences, setSilences] = createStore<SilenceState>({
    silences: [], loadedTarget: null, loadedAtMs: 0, loading: false, saving: false, error: null, conflict: null,
  });
  let activeTarget: string | undefined;
  // Bumped by every operation, so only the newest one is applied.
  let generation = 0;

  const fail = (error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    const conflict = error instanceof AlertApiError && error.conflict;
    setSilences({ error: message, conflict: conflict ? `${message}. Reload before applying your changes again.` : null });
  };

  const load = async (targetId: string) => {
    const operation = ++generation;
    if (activeTarget !== targetId) setSilences({ silences: [], loadedTarget: null });
    activeTarget = targetId;
    setSilences({ loading: true, saving: false, error: null, conflict: null });
    try {
      const loaded = await client.list(targetId);
      if (generation !== operation) return;
      setSilences("silences", reconcile(loaded, { key: "id" }));
      setSilences({ loadedTarget: targetId, loadedAtMs: Date.now() });
    } catch (error) {
      if (generation === operation) fail(error);
    }
    if (generation === operation) setSilences("loading", false);
  };

  const mutate = async (request: () => Promise<Silence>): Promise<boolean> => {
    const operation = ++generation;
    setSilences({ loading: false, saving: true, error: null, conflict: null });
    try {
      const saved = await request();
      if (generation !== operation) return false;
      const others = silences.silences.filter((silence) => silence.id !== saved.id);
      setSilences({ silences: [...others, saved], loadedAtMs: Date.now(), saving: false });
      return true;
    } catch (error) {
      if (generation !== operation) return false;
      fail(error);
      setSilences("saving", false);
      return false;
    }
  };

  const save = (targetId: string, write: SilenceWrite, existing?: Silence) =>
    mutate(() => (existing ? client.update(targetId, existing, write) : client.create(targetId, write)));
  const end = (targetId: string, silence: Silence) => mutate(() => client.end(targetId, silence));

  return { silences, load, save, end };
}

export const silenceStore = createSilenceStore();
