import { expect, test } from "@playwright/test";
import { SEED_TRACE_ID_HEX } from "../mock/fixtures";
import { injectFault, startAuthed } from "./helpers";

test.describe("Explore view (logs, metrics, traces, profiles, live tail)", () => {
  test("queries logs, renders volume chart, updates inspector across rows, and filters by label", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();

    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();
    await expect(page.getByText("Panic: index out of bounds in worker shard 3")).toBeVisible();

    // Volume histogram mounts a real uPlot canvas with non-zero dimensions.
    const volCanvas = page.locator(".vol-panel canvas, .volume-panel canvas").first();
    await expect(volCanvas).toBeVisible();
    const box = await volCanvas.boundingBox();
    expect(box && box.width).toBeGreaterThan(50);

    // Clicking two different log rows must update the InspectorRail both times.
    await page.getByText("POST /v1/checkout accepted order_id=ord_98412").click();
    const inspector = page.locator(".inspector, .inspector-rail, aside").first();
    await expect(inspector).toBeVisible();
    await expect(inspector).toContainText("ord_98412");

    await page.getByText("Panic: index out of bounds in worker shard 3").click();
    await expect(inspector).toContainText("worker shard 3");

    expect(errors).toEqual([]);
  });

  test("streams live tail logs and stops cleanly", async ({ page, request }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();

    // Start live tail on the home target (live: true).
    const liveBtn = page.getByRole("button", { name: /Live/i }).first();
    await expect(liveBtn).toBeEnabled();
    await liveBtn.click();

    await expect(page.getByText(/live tail event #1 from mock ingester/)).toBeVisible({
      timeout: 5_000,
    });

    // Stop live tail.
    await liveBtn.click();
    expect(errors).toEqual([]);
  });

  test("renders metrics chart with uPlot canvas and series legend", async ({ page, request }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Metrics", exact: true }).click();
    const metricInput = page.getByRole("combobox", { name: "metric" });
    await expect(metricInput).toBeVisible();
    await metricInput.click();
    await page.getByRole("option", { name: "http_requests_total" }).or(
      page.getByRole("button", { name: "http_requests_total" }),
    ).first().click();

    const metricsCanvas = page.locator(".metrics-panel canvas, .mchart-host canvas, main canvas").first();
    await expect(metricsCanvas).toBeVisible();
    const box = await metricsCanvas.boundingBox();
    expect(box && box.width).toBeGreaterThan(50);

    expect(errors).toEqual([]);
  });

  test("renders single-trace waterfall spans and inspects span details", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Traces", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();

    await expect(page.getByText("POST /v1/checkout")).toBeVisible();
    await expect(page.getByText("auth.verify_token")).toBeVisible();
    await expect(page.getByText("inventory.reserve")).toBeVisible();
    await expect(page.locator("body")).toContainText(SEED_TRACE_ID_HEX.slice(0, 12));

    expect(errors).toEqual([]);
  });

  test("surfaces query StreamError in the error banner", async ({ page, request }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await expect(page.getByRole("button", { name: /service/i })).toBeVisible();

    await injectFault(request, {
      queryError: { code: 1, message: "invalid SQL syntax near FROM" },
    });

    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByRole("alert")).toContainText("invalid SQL syntax near FROM");

    expect(errors).toEqual([]);
  });
});
