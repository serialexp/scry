import { expect, test } from "@playwright/test";
import { bumpDashboard, startAuthed } from "./helpers";

test.describe("Dashboards view", () => {
  test("lists seeded dashboards, renders all 4 panel types, and opens a panel in Explore", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Dashboards" }).click();

    const sidebar = page.locator(".dash-sidebar");
    await expect(sidebar.getByText("Ingest Overview")).toBeVisible();
    await expect(sidebar.getByText("Service Health")).toBeVisible();

    await sidebar.getByRole("button", { name: /Service Health/i }).click();

    await expect(page.getByText("HTTP Request Rate")).toBeVisible();
    await expect(page.getByText("Error Rate %")).toBeVisible();
    await expect(page.getByText("1.42")).toBeVisible();
    await expect(page.getByText("Log Volume by Severity")).toBeVisible();
    await expect(page.getByText("Recent API Logs")).toBeVisible();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();

    const canvases = page.locator(".dash-panel canvas");
    await expect(canvases.first()).toBeVisible();
    expect(await canvases.count()).toBeGreaterThanOrEqual(2);

    await page.locator(".dash-panel").first().getByRole("button", { name: /Explore/i }).click();
    await expect(page).toHaveURL(/#\/explore/);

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
