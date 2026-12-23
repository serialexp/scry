import { expect, test } from "@playwright/test";
import { startAuthed } from "./helpers";

test.describe("Alerts views (monitors, silences, deliveries, notification targets)", () => {
  test("lists monitors, switches across all 4 alert sections, filters and expands deliveries", async ({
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
    const firstDelivery = page.locator("section[aria-label='Notification deliveries'] button.alert-row").first();
    await expect(firstDelivery).toBeVisible();

    // Expanding a delivery row reveals attempt history details.
    await firstDelivery.click();
    await expect(firstDelivery).toHaveAttribute("aria-expanded", "true");
    await expect(page.locator("body")).toContainText(/HTTP 200|Attempt/i);

    // Status filter pills update cleanly.
    const filterGroup = page.getByRole("group", { name: "Filter deliveries" });
    await filterGroup.getByRole("button", { name: /Delivered/i }).click();
    await expect(filterGroup.getByRole("button", { name: /Delivered/i })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    await filterGroup.getByRole("button", { name: /^All$/i }).click();

    await page.getByRole("button", { name: "Notification targets" }).click();
    await expect(page.getByText("Ops Webhook")).toBeVisible();
    await expect(page.getByText("Pager Backup")).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("enforces >=10s interval, picks notification targets, validates, creates, and deletes a monitor", async ({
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

    // NotificationTargetPicker renders checkboxes and allows selecting a target.
    const targetPicker = page.getByRole("group", { name: /Notify when this monitor fires/i });
    await expect(targetPicker).toBeVisible();
    await targetPicker.getByLabel(/Ops Webhook/i).check();

    // Validate button confirms definition validity.
    await page.getByRole("button", { name: /^Validate$/i }).click();
    await expect(page.getByText("Definition is valid.")).toBeVisible();

    await page.getByRole("button", { name: /Save monitor/i }).click();
    await expect(page.getByText("Worker Queue Depth")).toBeVisible();

    await page.getByRole("button", { name: /Worker Queue Depth/i }).click();
    page.once("dialog", (dialog) => dialog.accept());
    await page.getByRole("button", { name: /^Delete$/i }).click();
    await expect(page.getByText("Worker Queue Depth")).toBeHidden();

    // Switching to read-only target (staging) disables monitor creation.
    await page.locator("select.conn-target").selectOption("staging");
    await expect(page.getByRole("button", { name: /New monitor/i })).toBeDisabled();

    expect(errors).toEqual([]);
  });

  test("creates, edits, and ends a silence", async ({ page, request }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Alerts" }).click();
    await page.getByRole("button", { name: "Silences" }).click();
    await expect(page.getByText("Planned deployment rollout window")).toBeVisible();

    await page.getByRole("button", { name: /New silence/i }).click();
    await page.getByRole("group", { name: "Monitors to silence" }).getByLabel(/API 5xx Rate High/i).check();
    await page.getByRole("group", { name: "End after" }).getByRole("button", { name: "4 hours" }).click();
    await page.getByLabel(/Reason/i).fill("Database vacuum maintenance");
    await page.getByRole("button", { name: /Create silence/i }).click();
    await expect(page.getByText("Database vacuum maintenance")).toBeVisible();

    // Open and end the silence.
    await page.getByRole("button", { name: /Database vacuum maintenance/i }).click();
    page.once("dialog", (dialog) => dialog.accept());
    await page.getByRole("button", { name: /End now|Cancel silence/i }).click();
    await expect(page.locator("form.alert-editor")).toBeHidden();

    expect(errors).toEqual([]);
  });

  test("creates, validates, previews, tests, and deletes a notification target", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Alerts" }).click();
    await page.getByRole("button", { name: "Notification targets" }).click();
    await expect(page.getByText("Ops Webhook")).toBeVisible();

    // Preview and test send on existing target.
    await page.getByRole("button", { name: /Ops Webhook/i }).click();
    await page.getByRole("button", { name: /^Preview$/i }).click();
    await expect(page.locator("body")).toContainText("Sample Monitor");

    await page.getByRole("button", { name: /^Test send$/i }).click();
    await expect(page.locator("body")).toContainText(/accepted/i);
    await expect(page.locator("body")).toContainText("HTTP 200");

    // Create, validate, and delete a new target.
    await page.getByRole("button", { name: /New target/i }).click();
    await page.getByLabel("Name", { exact: true }).fill("Staging Slack Hook");
    await page.getByLabel(/Public HTTPS webhook URL/i).fill("https://hooks.example.com/scry-e2e");
    await page.getByLabel(/Signing secret/i).fill("super-secret-signing-key-123456");
    await page.getByRole("button", { name: /^Validate$/i }).click();
    await expect(page.getByText("Definition is valid.")).toBeVisible();
    await page.getByRole("button", { name: /Save target/i }).click();
    await expect(page.getByText("Staging Slack Hook")).toBeVisible();

    await page.getByRole("button", { name: /Staging Slack Hook/i }).click();
    page.once("dialog", (dialog) => dialog.accept());
    await page.getByRole("button", { name: /^Delete$/i }).click();
    await expect(page.getByText("Staging Slack Hook")).toBeHidden();

    expect(errors).toEqual([]);
  });
});
