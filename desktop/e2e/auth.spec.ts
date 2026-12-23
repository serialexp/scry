import { expect, test } from "@playwright/test";
import { MOCK_PASSWORD } from "../mock/fixtures";
import { injectFault, loginViaUi, resetMock } from "./helpers";

test.describe("Authentication and session lifecycle", () => {
  test.beforeEach(async ({ request }) => {
    await resetMock(request);
  });

  test("rejects wrong password, signs in with valid password, persists across reload, and logs out", async ({
    page,
  }) => {
    const pageErrors: string[] = [];
    page.on("pageerror", (e) => pageErrors.push(e.message));

    await page.goto("/");
    await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();

    await page.getByLabel("Password").fill("wrong-password");
    await page.getByRole("button", { name: "Sign in" }).click();
    await expect(page.locator(".login-error")).toContainText("Incorrect password.");

    await page.getByLabel("Password").fill(MOCK_PASSWORD);
    await page.getByRole("button", { name: "Sign in" }).click();

    await expect(page.locator("header.app-header")).toBeVisible();
    await expect(page.locator("select.conn-target")).toHaveValue("home");

    // Reload should stay signed in via /api/me cookie check.
    await page.reload();
    await expect(page.locator("header.app-header")).toBeVisible();

    // Log out clears the cookie and drops back to the login form.
    await page.getByRole("button", { name: "Log out" }).click();
    await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();

    expect(pageErrors).toEqual([]);
  });

  test("drops back to login form when a query returns HTTP 401", async ({ page, request }) => {
    await loginViaUi(page);
    await expect(page.getByRole("button", { name: /service/i })).toBeVisible();
    await injectFault(request, { pathPrefix: "/api/query", status: 401 });

    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
  });
});
