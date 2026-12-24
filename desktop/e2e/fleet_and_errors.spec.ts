import { expect, test } from "@playwright/test";
import { SEED_ISSUE_1_ID } from "../mock/fixtures";
import { startAuthed } from "./helpers";

test.describe("Fleet and Errors views", () => {
  test("Fleet displays instances, refreshes on click, and reloads on target switch", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Fleet" }).click();

    await expect(page.getByRole("heading", { name: "ingest-app-1" })).toBeVisible();
    await expect(page.getByRole("heading", { name: "query-app-1" })).toBeVisible();
    await expect(page.getByRole("heading", { name: "gateway-edge-1" })).toBeVisible();
    await expect(page.getByRole("heading", { name: "agent-node-1" })).toBeVisible();
    await expect(page.locator(".fleet-card").first()).toContainText("0.25.0");

    // A page the agent can't scrape is named on its card, with the reason.
    const agent = page.locator(".fleet-card", { hasText: "agent-node-1" });
    await expect(agent.getByRole("list", { name: "Problems" })).toContainText(
      "Not scraping https://10.0.0.21:10250/metrics",
    );
    await expect(agent).toContainText("metrics page is larger than the 8 MiB limit");
    await expect(page.locator(".fleet-problems")).toHaveCount(1);

    // On a phone every number is still shown whole, not cut off.
    const desktop = page.viewportSize()!;
    await page.setViewportSize({ width: 390, height: 844 });
    const cutOff = await page
      .locator(".fleet-data dd")
      .evaluateAll((cells) => cells.filter((c) => c.scrollWidth > c.clientWidth).map((c) => c.textContent));
    expect(cutOff).toEqual([]);
    await page.setViewportSize(desktop);

    // Manual Refresh button works cleanly.
    await page.getByRole("button", { name: /^Refresh$/i }).click();
    await expect(page.getByRole("heading", { name: "ingest-app-1" })).toBeVisible();

    // Switching target triggers an immediate Fleet query to the new target.
    const reqPromise = page.waitForRequest(
      (req) => req.url().includes("/api/query") && req.headers()["x-scry-target"] === "staging",
    );
    await page.locator("select.conn-target").selectOption("staging");
    await reqPromise;
    await expect(page.getByRole("heading", { name: "ingest-app-1" })).toBeVisible();

    expect(errors).toEqual([]);
  });

  test("Errors lists tracked issues, refreshes, and navigates into issue detail occurrences", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    await page.getByRole("link", { name: "Errors" }).click();

    await expect(
      page.getByText("TypeError: Cannot read properties of undefined (reading 'reservationId')"),
    ).toBeVisible();
    await expect(
      page.getByText("ConnectionRefusedError: upstream webhook receiver refused connection"),
    ).toBeVisible();

    await page.getByRole("button", { name: /^Refresh$/i }).click();
    await expect(
      page.getByText("TypeError: Cannot read properties of undefined (reading 'reservationId')"),
    ).toBeVisible();

    // Click into issue #1 detail page.
    await page
      .getByText("TypeError: Cannot read properties of undefined (reading 'reservationId')")
      .click();
    await expect(page).toHaveURL(new RegExp(`#/errors/${SEED_ISSUE_1_ID}`));
    await expect(page.getByText("evt-1001")).toBeVisible();
    await expect(page.getByText("evt-1002")).toBeVisible();

    await page.getByRole("button", { name: /^Refresh$/i }).click();
    await expect(page.getByText("evt-1001")).toBeVisible();

    // Navigate back to All Issues.
    await page.getByRole("link", { name: /All Issues/i }).click();
    await expect(page).toHaveURL(/#\/errors$/);

    expect(errors).toEqual([]);
  });
});
