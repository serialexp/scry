import { describe, expect, it, vi } from "vitest";

import { AlertApiError } from "./alertStore";
import { fromLocalInput, msToNanos, toLocalInput } from "./alertTime";
import {
  SilenceApiClient,
  compareSilences,
  createSilenceStore,
  draftFromSilence,
  endAfter,
  newSilenceDraft,
  silenceFromDraft,
  silencedUntil,
  type Silence,
} from "./silenceStore";

const NOW = fromLocalInput("2026-03-04T10:00") + 12_345;
const HOUR = 3_600_000;

function silence(startMs: number, endMs: number, overrides: Partial<Silence> = {}): Silence {
  return {
    id: "s", revision: "3", scope: { kind: "monitors", ids: ["m"] }, reason: "deploy", status: "active",
    starts_at_unix_nano: msToNanos(startMs), ends_at_unix_nano: msToNanos(endMs),
    created_at_unix_nano: "1", updated_at_unix_nano: "1", ...overrides,
  };
}

describe("silence form", () => {
  it("starts now and lasts at least the chosen time", () => {
    const write = silenceFromDraft({ ...newSilenceDraft(["m"], NOW), reason: " deploy " }, undefined, NOW);
    expect(write).toEqual({
      scope: { kind: "monitors", ids: ["m"] },
      reason: "deploy",
      ends_at_unix_nano: msToNanos(fromLocalInput("2026-03-04T11:01")),
    });
    expect(endAfter("2026-03-05T08:30", 4 * HOUR, NOW)).toBe("2026-03-05T12:30");
  });

  it("keeps the exact times that were not edited", () => {
    const existing = silence(NOW - HOUR, NOW + HOUR);
    const draft = draftFromSilence(existing);
    expect(silenceFromDraft(draft, existing, NOW)).toMatchObject({
      starts_at_unix_nano: existing.starts_at_unix_nano, ends_at_unix_nano: existing.ends_at_unix_nano,
    });
    const moved = silenceFromDraft({ ...draft, endsAt: "2026-03-04T15:00" }, existing, NOW);
    expect(moved.ends_at_unix_nano).toBe(msToNanos(fromLocalInput("2026-03-04T15:00")));
  });

  it("rejects what the service would", () => {
    const draft = newSilenceDraft(["m"], NOW);
    const build = (overrides: Partial<typeof draft>) => () => silenceFromDraft({ ...draft, ...overrides }, undefined, NOW);
    expect(build({ monitorIds: [] })).toThrow("at least one monitor");
    expect(build({ endsAt: "" })).toThrow("End must be a date and time");
    expect(build({ endsAt: toLocalInput(NOW - HOUR) })).toThrow("in the future");
    expect(build({ startsAt: toLocalInput(NOW + 2 * HOUR) })).toThrow("after the start");
    expect(build({ endsAt: toLocalInput(NOW + 91 * 24 * HOUR) })).toThrow("at most 90 days");
    expect(build({ scope: "all", monitorIds: [] })()).toMatchObject({ scope: { kind: "all" } });
  });
});

describe("silenced monitors", () => {
  it("joins silences that overlap or touch, and ignores others", () => {
    const all = { scope: { kind: "all" } as const };
    const silences = [
      silence(NOW + HOUR, NOW + 2 * HOUR, all),
      silence(NOW - HOUR, NOW + HOUR),
      silence(NOW + 3 * HOUR, NOW + 4 * HOUR, all),
      silence(NOW - HOUR, NOW + 9 * HOUR, { scope: { kind: "monitors", ids: ["other"] } }),
    ];
    expect(silencedUntil(silences, "m", NOW)).toBe(msToNanos(NOW + 2 * HOUR));
    expect(silencedUntil(silences, "third", NOW)).toBeNull();
    expect(silencedUntil(silences, "m", NOW + 2 * HOUR)).toBeNull();
  });

  it("lists active, then upcoming, then the most recently ended", () => {
    const rows = [
      silence(1, 5, { id: "ended-first", status: "ended" }),
      silence(1, 9, { id: "ended-last", status: "ended" }),
      silence(30, 31, { id: "later", status: "scheduled" }),
      silence(20, 90, { id: "soon", status: "scheduled" }),
      silence(1, 60, { id: "active" }),
    ];
    expect(rows.sort(compareSilences).map((row) => row.id)).toEqual(["active", "soon", "later", "ended-last", "ended-first"]);
  });
});

describe("silence client", () => {
  it("ends a silence at the revision that was shown", async () => {
    const fetcher = vi.fn(async (url: RequestInfo | URL, _init?: RequestInit) =>
      new Response(JSON.stringify(url === "/api/csrf" ? { csrfToken: "nonce" } : silence(1, 2))));
    await new SilenceApiClient(fetcher as typeof fetch).end("prod", silence(1, 2));
    const [url, init] = fetcher.mock.calls[1];
    const headers = new Headers(init?.headers);
    expect([url, init?.method]).toEqual(["/api/v1/alerts/silences/s", "DELETE"]);
    expect(headers.get("if-match")).toBe('"3"');
    expect(headers.get("x-scry-csrf")).toBe("nonce");
    expect(headers.get("x-scry-target")).toBe("prod");
    expect(headers.get("idempotency-key")).toBeTruthy();
  });
});

describe("silence store", () => {
  const fakeClient = () => ({ list: vi.fn(), create: vi.fn(), update: vi.fn(), end: vi.fn() });
  const storeOf = (client: ReturnType<typeof fakeClient>) => createSilenceStore(client as unknown as SilenceApiClient);

  it("replaces a saved silence and ignores a list requested before it", async () => {
    const client = fakeClient();
    const old = silence(1, 2);
    client.list.mockResolvedValueOnce([old]);
    const store = storeOf(client);
    await store.load("prod");
    let finish!: (value: Silence[]) => void;
    client.list.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    const late = store.load("prod");
    client.end.mockResolvedValue({ ...old, revision: "4", status: "ended" });
    expect(await store.end("prod", old)).toBe(true);
    finish([old]);
    await late;
    expect(store.silences.silences.map((row) => row.revision)).toEqual(["4"]);
    expect(store.silences.loading).toBe(false);
  });

  it("asks for a reload after a conflict, and drops another connection's silences", async () => {
    const client = fakeClient();
    client.list.mockResolvedValueOnce([silence(1, 2)]).mockRejectedValueOnce(new Error("offline"));
    client.update.mockRejectedValue(new AlertApiError("changed", 409, true));
    const store = storeOf(client);
    await store.load("prod");
    const write = { scope: { kind: "all" } as const, reason: "", ends_at_unix_nano: "9" };
    expect(await store.save("prod", write, silence(1, 2))).toBe(false);
    expect(store.silences.conflict).toContain("Reload");
    expect(store.silences.silences).toHaveLength(1);
    await store.load("staging");
    expect(store.silences).toMatchObject({ silences: [], loadedTarget: null, error: "offline", conflict: null });
  });
});
