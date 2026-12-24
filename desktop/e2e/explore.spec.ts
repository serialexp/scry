import { expect, test } from "@playwright/test";
import { SEED_TRACE_ID_HEX } from "../mock/fixtures";
import { expectUnclippedVisible, injectFault, startAuthed } from "./helpers";

test.describe("Explore view (logs, metrics, traces, profiles, live tail)", () => {
  test("opens Fields chip dropdown unclipped, filters by value, and uses All fields overlay", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();
    await expect(page.getByText("Panic: index out of bounds in worker shard 3")).toBeVisible();

    // Clicking the `service` field chip must open a visible, unclipped dropdown.
    const serviceChip = page.locator(".field-chip").filter({ hasText: "service" });
    await expect(serviceChip).toBeVisible();
    await serviceChip.click();

    const fieldPop = page.getByRole("dialog", { name: "service values" });
    await expectUnclippedVisible(fieldPop, "service field dropdown");

    const apiOption = fieldPop.locator(".field-val").filter({ hasText: /^api/ });
    await expectUnclippedVisible(apiOption, "service=api dropdown option");
    await expect(fieldPop.locator(".field-val").filter({ hasText: /^worker/ })).toBeVisible();

    // Clicking a value drills down: closes popover, adds token chip, and filters rows.
    await apiOption.click();
    await expect(fieldPop).toBeHidden();
    await expect(page.locator(".qtoken").filter({ hasText: "service=api" })).toBeVisible();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();
    await expect(page.getByText("Panic: index out of bounds in worker shard 3")).toBeHidden();

    // Dismissing a chip dropdown by clicking outside and by pressing Escape.
    const envChip = page.locator(".field-chip").filter({ hasText: "env" });
    await envChip.click();
    const envPop = page.getByRole("dialog", { name: "env values" });
    await expectUnclippedVisible(envPop, "env field dropdown");
    await page.locator(".qbar").click({ position: { x: 10, y: 10 } });
    await expect(envPop).toBeHidden();

    await envChip.click();
    await expectUnclippedVisible(envPop, "env field dropdown (reopened)");
    await page.keyboard.press("Escape");
    await expect(envPop).toBeHidden();

    // "All fields" overlay opens unclipped, filters fields, loads values, and drills down.
    await page.locator(".fields-more").click();
    const overlay = page.getByRole("dialog", { name: "Fields" });
    await expectUnclippedVisible(overlay, "All fields overlay");
    await overlay.getByPlaceholder("filter fields…").fill("env");
    await overlay.locator(".fo-row").filter({ hasText: "env" }).click();
    const prodBtn = overlay.locator(".fo-value").filter({ hasText: "prod" });
    await expectUnclippedVisible(prodBtn, "overlay env=prod value");
    await prodBtn.click();
    await expect(overlay).toBeHidden();
    await expect(page.locator(".qtoken").filter({ hasText: "env=prod" })).toBeVisible();

    // Switching to Metrics also opens the `__name__` field chip dropdown unclipped.
    await page.getByRole("button", { name: "Metrics", exact: true }).click();
    const nameChip = page.locator(".field-chip").filter({ hasText: "__name__" });
    await expect(nameChip).toBeVisible();
    await nameChip.click();
    const namePop = page.getByRole("dialog", { name: "__name__ values" });
    await expectUnclippedVisible(namePop, "Metrics __name__ dropdown");
    await expect(namePop.locator(".field-val").filter({ hasText: "http_requests_total" })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(namePop).toBeHidden();

    expect(errors).toEqual([]);
  });

  test("queries logs, renders volume chart, opens TimingPopover, updates inspector, and jumps to trace", async ({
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

    // TimingPopover opens unclipped and shows per-phase breakdown + node id.
    const timingChip = page.locator("button.timing-chip");
    await expect(timingChip).toBeEnabled();
    await timingChip.click();
    const timingPanel = page.locator(".timing-panel");
    await expectUnclippedVisible(timingPanel, "TimingPopover panel");
    await expect(timingPanel).toContainText("execute");
    await expect(timingPanel).toContainText("queryd-mock-0");
    await page.keyboard.press("Escape");
    await expect(timingPanel).toBeHidden();

    // Typing `service=worker` and clicking Run directly commits the matcher & filters logs.
    const tokenInput = page.locator("input.token-input");
    await tokenInput.fill("service=worker");
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.locator(".qtoken").filter({ hasText: "service=worker" })).toBeVisible();
    await expect(page.getByText("Panic: index out of bounds in worker shard 3")).toBeVisible();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeHidden();

    // Remove matcher chip with × button and re-run to restore all logs.
    await page.locator(".qtoken .qtoken-x").click();
    await expect(page.locator(".qtoken")).toHaveCount(0);
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();

    // Clicking two different log rows must update the InspectorRail both times.
    await page.getByText("POST /v1/checkout accepted order_id=ord_98412").click();
    const inspector = page.locator("aside.inspector");
    await expect(inspector).toBeVisible();
    await expect(inspector).toContainText("ord_98412");

    await page.getByText("Panic: index out of bounds in worker shard 3").click();
    await expect(inspector).toContainText("worker shard 3");

    // Clicking "Open trace … →" in InspectorRail switches to Traces AND loads the waterfall.
    await inspector.locator("button.insp-trace-link").click();
    await expect(page.getByText("POST /v1/checkout")).toBeVisible();
    await expect(page.getByText("auth.verify_token")).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("streams live tail logs, stops cleanly, and respects target live capability", async ({
    page,
    request,
  }) => {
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

    // Switching to staging (live: false) disables the Live button.
    await page.locator("select.conn-target").selectOption("staging");
    await expect(liveBtn).toBeDisabled();

    expect(errors).toEqual([]);
  });

  test("renders metrics chart with unclipped combobox dropdown, aggregate & per-series toggles", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("button", { name: "Metrics", exact: true }).click();
    const metricInput = page.getByRole("combobox", { name: "metric" });
    await expect(metricInput).toBeVisible();
    await metricInput.click();

    const optionsList = page.locator("#metric-options");
    await expectUnclippedVisible(optionsList, "Metrics combobox options");
    const targetOption = optionsList.getByRole("option", { name: "http_requests_total" });
    await expectUnclippedVisible(targetOption, "http_requests_total option");
    await targetOption.click();

    const metricsCanvas = page.locator(".metrics-panel canvas, .mchart-host canvas, main canvas").first();
    await expect(metricsCanvas).toBeVisible();
    const box = await metricsCanvas.boundingBox();
    expect(box && box.width).toBeGreaterThan(50);

    // Counter metrics (`*_total`) automatically enable `rate (/s)` and `sum`.
    const rateToggle = page.getByLabel(/rate \(\/s\)/i);
    const perSeriesToggle = page.getByLabel(/per series/i);
    await expect(rateToggle).toBeChecked();
    await expect(page.locator("select.agg-select")).toHaveValue("sum");
    await expect(page.locator(".metrics-meta")).toContainText("rate/s");

    // Toggling rate off, changing aggregate, and enabling per-series keeps the chart rendered.
    await rateToggle.click();
    await expect(rateToggle).not.toBeChecked();
    await page.locator("select.agg-select").selectOption("avg");
    await perSeriesToggle.click();
    await expect(metricsCanvas).toBeVisible();

    // Switching to a gauge metric defaults back to raw (`rate` off) + `avg`.
    await metricInput.click();
    await metricInput.fill("process_resident_memory_bytes");
    await page.locator("#metric-options").getByRole("option", { name: "process_resident_memory_bytes" }).click();
    await expect(rateToggle).not.toBeChecked();
    await expect(page.locator("select.agg-select")).toHaveValue("avg");
    await expect(metricsCanvas).toBeVisible();

    // Round-trip Metrics -> Logs -> Metrics keeps charts alive.
    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.locator(".volume-panel canvas")).toBeVisible();
    await page.getByRole("button", { name: "Metrics", exact: true }).click();
    await expect(metricsCanvas).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("renders Traces waterfall, expands span details, runs Frames overview, and queries Profiles", async ({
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

    // Expanding a span reveals its attributes.
    await page.locator(".trace-span summary").first().click();
    await expect(page.locator(".trace-detail").first()).toContainText("http.method");

    // Advanced popover exposes Frames overview; clicking a frame drills into its waterfall.
    await page.locator("button.adv-toggle").click();
    await expect(page.locator(".qbar-adv")).toBeVisible();
    await page.getByRole("button", { name: /Frames overview/i }).click();
    const firstFrame = page.locator("button.frame-row").first();
    await expect(firstFrame).toBeVisible();
    await firstFrame.click();
    await expect(page.getByText("POST /v1/checkout")).toBeVisible();

    // Profiles signal hides FieldsStrip and renders table results.
    await page.getByRole("button", { name: "Profiles", exact: true }).click();
    await expect(page.locator(".fields-strip")).toBeHidden();
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.locator("table.data-table")).toBeVisible();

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
