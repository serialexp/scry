import { describe, expect, it } from "vitest";
import { tableFromArrays } from "apache-arrow";
import { createDashboardStore, type DashboardClient } from "./dashboardStore";
import { QueryError, type DashboardSummary, type QueryResult, type QuerySpec } from "./protocol/client";
import { QueryErrCode } from "./protocol/constants";
import { createEmptyDashboard, type DashboardDocument } from "./dashboards";

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeQueryResult(n: number): QueryResult {
  return {
    table: tableFromArrays({ total: new Float64Array([n]) }),
    rowCount: 1,
    totalRows: 1n,
    elapsedMs: 5,
  };
}

function makeDoc(id: string, name: string, panelCount = 1): DashboardDocument {
  const doc = createEmptyDashboard(name, "Services");
  doc.id = id;
  doc.panels = Array.from({ length: panelCount }, (_, i) => ({
    id: `p-${i + 1}`,
    title: `Panel ${i + 1}`,
    kind: "stat" as const,
    signal: "Logs" as const,
    col_span: 4,
    matchers: [],
    sql: "SELECT count(*) AS total FROM logs",
  }));
  return doc;
}

describe("dashboardStore", () => {
  it("loads list, auto-selects first dashboard, and executes panels with bounded concurrency", async () => {
    const doc = makeDoc("svc-overview", "Service Overview", 6);
    let inFlight = 0;
    let maxInFlight = 0;
    const waiters: Array<ReturnType<typeof deferred<QueryResult>>> = [];

    const client: DashboardClient = {
      list: async () => [
        {
          id: doc.id,
          name: doc.name,
          folder: doc.folder,
          description: "",
          panel_count: doc.panels.length,
          updated_at_ms: 1000,
          etag: '"e1"',
        },
      ],
      get: async () => ({ found: true, etag: '"e1"', json: JSON.stringify(doc) }),
      put: async () => {
        throw new Error("unexpected put");
      },
      remove: async () => false,
      query: async (_dest: string, _spec: QuerySpec) => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        const d = deferred<QueryResult>();
        waiters.push(d);
        try {
          return await d.promise;
        } finally {
          inFlight--;
        }
      },
    };

    const store = createDashboardStore(client, () => "prod", () => 1_700_000_000_000);
    await store.refreshList();
    // Wait a tick for auto-select's get() to settle and kick off the first 4 panels.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    expect(store.state.activeDoc?.id).toBe("svc-overview");
    expect(maxInFlight).toBe(4);
    expect(waiters).toHaveLength(4);

    // Resolve first 4, then remaining 2.
    for (let i = 0; i < 4; i++) waiters[i]!.resolve(makeQueryResult(i + 1));
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();
    expect(waiters).toHaveLength(6);
    waiters[4]!.resolve(makeQueryResult(5));
    waiters[5]!.resolve(makeQueryResult(6));
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    expect(store.state.panelResults["p-6"]?.status).toBe("ready");
    expect(store.state.panelResults["p-6"]?.stat?.numeric).toBe(6);
    store.stopAutoRefresh();
  });

  it("handles optimistic ETag conflict on save and allows force overwrite", async () => {
    const doc = makeDoc("api", "API", 1);
    let expectedSeen: string[] = [];
    const client: DashboardClient = {
      list: async () => [],
      get: async () => ({ found: true, etag: '"v1"', json: JSON.stringify(doc) }),
      put: async (_dest, _id, expectedEtag, json) => {
        expectedSeen.push(expectedEtag);
        if (expectedEtag === '"v1"') {
          throw new QueryError(QueryErrCode.CONFLICT, "modified concurrently");
        }
        return { etag: '"v2"', json };
      },
      remove: async () => true,
      query: async () => makeQueryResult(1),
    };

    const store = createDashboardStore(client, () => "prod");
    await store.selectDashboard("api");
    store.startEditing();
    store.updateDraftMeta({ name: "API v2" });

    const firstOk = await store.saveDraft(false);
    expect(firstOk).toBe(false);
    expect(store.state.conflict).toBe(true);
    expect(expectedSeen).toEqual(['"v1"']);

    const forceOk = await store.saveDraft(true);
    expect(forceOk).toBe(true);
    expect(store.state.conflict).toBe(false);
    expect(store.state.activeEtag).toBe('"v2"');
    expect(store.state.activeDoc?.name).toBe("API v2");
    expect(expectedSeen).toEqual(['"v1"', ""]);
    store.stopAutoRefresh();
  });

  it("discards stale list responses when a newer refresh finishes first", async () => {
    const first = deferred<DashboardSummary[]>();
    const second = deferred<DashboardSummary[]>();
    let calls = 0;
    const client: DashboardClient = {
      list: () => (++calls === 1 ? first.promise : second.promise),
      get: async () => ({ found: false, etag: "", json: "" }),
      put: async () => ({ etag: "", json: "" }),
      remove: async () => false,
      query: async () => makeQueryResult(0),
    };

    const store = createDashboardStore(client, () => "prod");
    const p1 = store.refreshList();
    const p2 = store.refreshList(true);
    second.resolve([
      { id: "fresh", name: "Fresh", folder: "", description: "", panel_count: 0, updated_at_ms: 2, etag: "2" },
    ]);
    await p2;
    first.resolve([
      { id: "stale", name: "Stale", folder: "", description: "", panel_count: 0, updated_at_ms: 1, etag: "1" },
    ]);
    await p1;
    expect(store.state.summaries.map((s) => s.id)).toEqual(["fresh"]);
    store.stopAutoRefresh();
  });
});
