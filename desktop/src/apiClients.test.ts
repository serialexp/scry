import { afterEach, describe, expect, it, vi } from "vitest";

import { AlertApiClient } from "./alertStore";
import { DeliveryApiClient } from "./deliveryStore";
import { NotificationTargetApiClient } from "./notificationTargetStore";
import { SilenceApiClient } from "./silenceStore";

afterEach(() => vi.unstubAllGlobals());

describe("clients using the browser's own fetch", () => {
  // Like the native function, which throws "Illegal invocation".
  const nativeLikeFetch = (body: unknown) =>
    function (this: unknown) {
      if (this !== undefined && this !== globalThis) throw new TypeError("Illegal invocation");
      return Promise.resolve(new Response(JSON.stringify(body)));
    };

  it("does not call it as a method of the client", async () => {
    vi.stubGlobal("fetch", nativeLikeFetch({ monitors: [], targets: [], deliveries: [], silences: [], next: null }));
    await expect(new AlertApiClient().list("prod")).resolves.toEqual([]);
    await expect(new NotificationTargetApiClient().list("prod")).resolves.toEqual([]);
    await expect(new SilenceApiClient().list("prod")).resolves.toEqual([]);
    await expect(new DeliveryApiClient().list("prod", { by: "all" }, 10)).resolves.toMatchObject({ deliveries: [] });
  });
});
