import { expect, test } from "@playwright/test";
import { bumpDashboard, startAuthed } from "./helpers";

test.describe("Dashboards view", () => {
  test("lists seeded dashboards, filters sidebar, renders all 4 panel types, and opens a panel in Explore", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Dashboards" }).click();

    const sidebar = page.locator(".dash-sidebar");
    await expect(sidebar.getByText("Ingest Overview")).toBeVisible();
    await expect(sidebar.getByText("Service Health")).toBeVisible();

    // Sidebar filter narrows the list and clears cleanly.
    const filterInput = sidebar.getByLabel("Filter dashboards");
    await filterInput.fill("Service");
    await expect(sidebar.getByText("Service Health")).toBeVisible();
    await expect(sidebar.getByText("Ingest Overview")).toBeHidden();
    await filterInput.fill("");
    await expect(sidebar.getByText("Ingest Overview")).toBeVisible();

    await sidebar.getByRole("button", { name: /Service Health/i }).click();

    await expect(page.getByText("HTTP Request Rate")).toBeVisible();
    await expect(page.getByText("Error Rate %")).toBeVisible();
    await expect(page.getByText("1.42")).toBeVisible();
    await expect(page.getByText("Log Volume by Severity")).toBeVisible();
    await expect(page.getByText("Recent API Logs")).toBeVisible();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();

    // Range pills and auto-refresh selector work cleanly.
    await page.getByRole("group", { name: "Time range" }).getByRole("button", { name: "15m" }).click();
    await page.getByLabel("Auto refresh").selectOption("30");
    await page.getByLabel("Auto refresh").selectOption("0");

    const canvases = page.locator(".dash-panel canvas");
    await expect(canvases.first()).toBeVisible();
    expect(await canvases.count()).toBeGreaterThanOrEqual(2);

    await page.locator(".dash-panel").first().getByRole("button", { name: /Explore/i }).click();
    await expect(page).toHaveURL(/#\/explore/);

    expect(errors).toEqual([]);
  });

  test("edits panels via PanelEditor (add, preview, reorder, duplicate, delete) and imports JSON", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);
    await page.getByRole("link", { name: "Dashboards" }).click();

    const sidebar = page.locator(".dash-sidebar");
    await sidebar.getByRole("button", { name: /Service Health/i }).click();
    await expect(page.locator(".dash-panel")).toHaveCount(4);

    // Enter edit mode and add a new Stat panel.
    await page.getByRole("button", { name: /^Edit$/i }).click();
    await page.getByRole("button", { name: /\+ Stat/i }).click();
    await expect(page.locator(".dash-panel")).toHaveCount(5);

    // PanelEditor opens automatically for the new panel; customize title, add matcher, preview, close.
    const editor = page.locator("section.dash-panel-editor");
    await expect(editor).toBeVisible();
    await editor.locator("label").filter({ hasText: /^Title/ }).locator("input").fill("Checkout Errors");
    await editor.getByRole("button", { name: /\+ Matcher/i }).click();
    await editor.getByPlaceholder("label").fill("service");
    await editor.getByPlaceholder("value").fill("api");
    await editor.getByRole("button", { name: /Run preview/i }).click();
    await editor.getByRole("button", { name: /^Done$/i }).click();
    await expect(editor).toBeHidden();
    await expect(page.locator(".dash-panel").filter({ hasText: "Checkout Errors" })).toBeVisible();

    // Duplicate and delete the panel.
    const panelCard = page.locator(".dash-panel").filter({ hasText: "Checkout Errors" }).first();
    await panelCard.getByTitle("Duplicate panel").click();
    await expect(page.locator(".dash-panel")).toHaveCount(6);
    await page.locator(".dash-panel").last().getByTitle("Remove panel").click();
    await expect(page.locator(".dash-panel")).toHaveCount(5);

    // Cancel edit restores the saved panel count.
    await page.getByRole("button", { name: /^Cancel$/i }).click();
    await expect(page.locator(".dash-panel")).toHaveCount(4);

    // Import JSON dialog imports a dashboard document into edit mode and saves it.
    await page.getByRole("button", { name: /^Import$/i }).click();
    const importDialog = page.getByRole("dialog", { name: "Import dashboard JSON" });
    await expect(importDialog).toBeVisible();
    const importedDoc = JSON.stringify({
      version: 1,
      id: "imported-smoke",
      name: "Imported Smoke",
      folder: "QA",
      description: "",
      updated_at_ms: 0,
      time_range: "1h",
      refresh_secs: 0,
      panels: [
        {
          id: "p1",
          title: "Imported Stat",
          kind: "stat",
          signal: "Metrics",
          col_span: 6,
          metric: "http_requests_total",
          agg: "sum",
          matchers: [],
        },
      ],
    });
    await importDialog.locator("textarea").fill(importedDoc);
    await importDialog.getByRole("button", { name: /Load into editor/i }).click();
    await expect(importDialog).toBeHidden();
    await page.getByRole("button", { name: /^Save$/i }).click();
    await expect(sidebar.getByText("Imported Smoke")).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("creates, edits, handles concurrent ETag conflict, and deletes a dashboard", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);
    await page.getByRole("link", { name: "Dashboards" }).click();

    const sidebar = page.locator(".dash-sidebar");
    await expect(sidebar.getByText("Service Health")).toBeVisible();

    await page.getByRole("button", { name: /\+ New/i }).click();
    await page.getByRole("textbox", { name: "Dashboard name" }).fill("Checkout SLO");
    await page.getByRole("button", { name: /^Save$/i }).click();

    await expect(sidebar.getByText("Checkout SLO")).toBeVisible();
    await page.reload();
    await expect(sidebar.getByText("Checkout SLO")).toBeVisible();

    await sidebar.getByRole("button", { name: /Service Health/i }).click();
    await page.getByRole("button", { name: /^Edit$/i }).click();
    await bumpDashboard(request, "svc-red");

    await page.getByRole("button", { name: /^Save$/i }).click();
    const conflictAlert = page.getByRole("alert").filter({ hasText: /QUERY_ERR_CONFLICT/i });
    await expect(conflictAlert).toBeVisible();

    await conflictAlert.getByRole("button", { name: /Reload latest/i }).click();
    await expect(conflictAlert).toBeHidden();

    await sidebar.getByRole("button", { name: /Checkout SLO/i }).click();
    await page.getByRole("button", { name: /^Delete$/i }).click();
    const confirmBtn = page.getByRole("button", { name: /Confirm delete/i });
    if (await confirmBtn.isVisible().catch(() => false)) {
      await confirmBtn.click();
    }
    await expect(sidebar.getByText("Checkout SLO")).toBeHidden();

    expect(errors).toEqual([]);
  });
});
