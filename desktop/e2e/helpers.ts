import { expect, type APIRequestContext, type Page } from "@playwright/test";
import { MOCK_PASSWORD } from "../mock/fixtures";
import type { MockFault } from "../mock/handler";

export async function resetMock(
  request: APIRequestContext,
  opts?: { authed?: boolean },
): Promise<void> {
  const res = await request.post("/__mock/reset", {
    data: opts ?? {},
  });
  expect(res.ok()).toBe(true);
}

export async function injectFault(
  request: APIRequestContext,
  fault: MockFault,
): Promise<void> {
  const res = await request.post("/__mock/fault", { data: fault });
  expect(res.ok()).toBe(true);
}

export async function bumpDashboard(
  request: APIRequestContext,
  id: string,
): Promise<void> {
  const res = await request.post("/__mock/bump-dashboard", { data: { id } });
  expect(res.ok()).toBe(true);
}

/** Sign in through the real login form after resetting mock state. */
export async function loginViaUi(page: Page, password = MOCK_PASSWORD): Promise<void> {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.locator("header.app-header")).toBeVisible();
}

/** Reset mock server and sign in cleanly, capturing unexpected page errors. */
export async function startAuthed(page: Page, request: APIRequestContext): Promise<string[]> {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));
  await resetMock(request);
  await loginViaUi(page);
  return errors;
}
