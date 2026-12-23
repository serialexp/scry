import { expect, test } from "@playwright/test";
import { startAuthed } from "./helpers";

test.describe("Alerts views (monitors, silences, deliveries, notification targets)", () => {
  test("lists monitors, switches across all 4 alert sections, and inspects deliveries", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Alerts" }).click();

    await expect(page.getByText("API 5xx Rate High")).toBeVisible();
    await expect(page.getByText("Ingest Latency Budget")).toBeVisible();

    await page.getByRole("button", { name: "Silences" }).click();
    await expect(page.getByText("Planned deployment rollout window")).toBeVisible();

    await page.getByRole("button", { name: "Deliveries" }).click();
    await expect(page.getByText("API 5xx Rate High").first()).toBeVisible();

    await page.getByRole("button", { name: "Notification targets" }).click();
    await expect(page.getByText("Ops Webhook")).toBeVisible();
    await expect(page.getByText("Pager Backup")).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("enforces >=10s interval, creates, and deletes a monitor through CSRF REST API", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Alerts" }).click();
    await expect(page.getByText("API 5xx Rate High")).toBeVisible();

    await page.getByRole("button", { name: /New monitor/i }).click();
    await page.getByLabel("Name").fill("Worker Queue Depth");
    await page.getByLabel(/SQL/i).fill("SELECT count(*) FROM logs WHERE severity >= 17");

    const everyInput = page.getByLabel(/Evaluate every/i);
    await expect(everyInput).toHaveAttribute("min", "10");

    await page.getByRole("button", { name: /Save monitor/i }).click();
    await expect(page.getByText("Worker Queue Depth")).toBeVisible();

    await page.getByRole("button", { name: /Worker Queue Depth/i }).click();
    page.once("dialog", (dialog) => dialog.accept());
    await page.getByRole("button", { name: /^Delete$/i }).click();
    await expect(page.getByText("Worker Queue Depth")).toBeHidden();

    expect(errors).toEqual([]);
  });

  test("tests notification target preview and test send", async ({ page, request }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Alerts" }).click();
    await page.getByRole("button", { name: "Notification targets" }).click();
    await expect(page.getByText("Ops Webhook")).toBeVisible();

    await page.getByRole("button", { name: /Ops Webhook/i }).click();
    await page.getByRole("button", { name: /^Preview$/i }).click();
    await expect(page.locator("body")).toContainText("Sample Monitor");

    await page.getByRole("button", { name: /^Test send$/i }).click();
    await expect(page.locator("body")).toContainText(/accepted/i);
    await expect(page.locator("body")).toContainText("HTTP 200");

    expect(errors).toEqual([]);
  });
});
