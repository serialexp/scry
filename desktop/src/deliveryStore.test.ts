import { describe, expect, it, vi } from "vitest";

import {
  DeliveryApiClient,
  createDeliveryStore,
  displayDelivery,
  explainFailure,
  type Delivery,
} from "./deliveryStore";

function delivery(event_id: string, overrides: Partial<Delivery> = {}): Delivery {
  return {
    event_id, monitor_id: "m", monitor_name: "API errors", target_id: "t", target_name: "pager",
    transition: "firing", transition_sequence: "1", status: "pending", paused: false, blocked: false, held: false,
    attempt_count: 0, created_at_unix_nano: "1", expires_at_unix_nano: "2", next_attempt_at_unix_nano: "1",
    last_result_at_unix_nano: null, last_http_status: null, last_error_class: null, ...overrides,
  };
}

const page = (ids: string[], next: string | null = null) => ({ deliveries: ids.map((id) => delivery(id)), next });
const ids = (store: ReturnType<typeof createDeliveryStore>) => store.deliveries.deliveries.map((row) => row.event_id);

function fakeClient() {
  return { list: vi.fn(), counts: vi.fn().mockResolvedValue([]), detail: vi.fn() };
}
const storeOf = (client: ReturnType<typeof fakeClient>) => createDeliveryStore(client as unknown as DeliveryApiClient);

describe("delivery presentation", () => {
  it("explains why an unfinished delivery is waiting", () => {
    expect(displayDelivery(delivery("a")).label).toBe("pending");
    expect(displayDelivery(delivery("a", { status: "succeeded" })).label).toBe("delivered");
    expect(displayDelivery(delivery("a", { blocked: true })).label).toBe("waiting");
    expect(displayDelivery(delivery("a", { blocked: true, paused: true })).label).toBe("paused");
    expect(displayDelivery(delivery("a", { held: true, paused: true })).label).toBe("held");
    expect(displayDelivery(delivery("a", { status: "silenced" })).label).toBe("silenced");
  });

  it("describes failures, including classes it does not know", () => {
    expect(explainFailure("http_status", 503)).toBe("The receiver answered HTTP 503.");
    expect(explainFailure("target_deleted", null)).toBe("The notification target was deleted.");
    expect(explainFailure("body_too_large", null)).toBe("Failed: body too large.");
    expect(explainFailure(null, 200)).toBeNull();
  });
});

describe("delivery client", () => {
  it("sends one filter and the cursor to the selected connection", async () => {
    const fetcher = vi.fn(async (_url: RequestInfo | URL, _init?: RequestInit) => new Response(JSON.stringify(page([]))));
    await new DeliveryApiClient(fetcher as typeof fetch).list("prod", { by: "status", value: "retrying" }, 100, "9.x");
    expect(fetcher.mock.calls[0][0]).toBe("/api/v1/alerts/notification-deliveries?limit=100&status=retrying&after=9.x");
    expect(new Headers(fetcher.mock.calls[0][1]?.headers).get("x-scry-target")).toBe("prod");
  });
});

describe("delivery store", () => {
  it("ignores a response for a filter that is no longer shown", async () => {
    const client = fakeClient();
    let finishFirst!: (value: ReturnType<typeof page>) => void;
    client.list
      .mockImplementationOnce(() => new Promise((resolve) => { finishFirst = resolve; }))
      .mockResolvedValueOnce(page(["failed"]));
    const store = storeOf(client);
    const first = store.load("prod", { by: "all" });
    await store.load("prod", { by: "status", value: "delivery_failed" });
    finishFirst(page(["old"]));
    await first;
    expect(ids(store)).toEqual(["failed"]);
  });

  it("keeps older rows and the open delivery across a refresh", async () => {
    const client = fakeClient();
    const many = Array.from({ length: 100 }, (_, index) => `row-${index}`);
    client.list
      .mockResolvedValueOnce(page(many, "cursor"))
      .mockResolvedValueOnce(page(["older"]))
      .mockResolvedValueOnce(page(["new", ...many]));
    client.detail.mockResolvedValue({ delivery: delivery("row-1"), results: [] });
    const store = storeOf(client);
    await store.load("prod", { by: "all" });
    await store.loadMore("prod", { by: "all" });
    expect(client.list.mock.calls[1]).toEqual(["prod", { by: "all" }, 100, "cursor"]);
    expect(ids(store)).toHaveLength(101);

    await store.toggle("prod", "row-1");
    await store.load("prod", { by: "all" });
    expect(client.list.mock.calls[2][2]).toBe(101);
    expect(ids(store)[0]).toBe("new");
    expect(store.deliveries.openId).toBe("row-1");
    expect(client.detail).toHaveBeenCalledTimes(2);

    await store.toggle("prod", "row-1");
    expect(store.deliveries.openId).toBeNull();
    expect(store.deliveries.detail).toBeNull();
  });

  it("reports a failed load and keeps what it had", async () => {
    const client = fakeClient();
    client.list.mockResolvedValueOnce(page(["a"])).mockRejectedValueOnce(new Error("offline"));
    const store = storeOf(client);
    await store.load("prod", { by: "all" });
    await store.load("prod", { by: "all" });
    expect(store.deliveries.error).toBe("offline");
    expect(ids(store)).toEqual(["a"]);
    expect(store.deliveries.loading).toBe(false);
  });
});
