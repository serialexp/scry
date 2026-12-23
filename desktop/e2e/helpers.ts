import { expect, type APIRequestContext, type Locator, type Page } from "@playwright/test";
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

/**
 * Assert that a floating popover, dropdown, modal, or interactive option is:
 *  1. visible in the DOM with a non-zero bounding box,
 *  2. inside the current viewport bounds,
 *  3. NOT clipped invisibly by any ancestor `overflow: hidden|auto|scroll|clip`,
 *  4. actually topmost at its center via `document.elementFromPoint`.
 */
export async function expectUnclippedVisible(
  locator: Locator,
  label: string,
): Promise<void> {
  await expect(locator, `${label} should be visible`).toBeVisible();
  const audit = await locator.evaluate((el) => {
    const r = el.getBoundingClientRect();
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    let clippedBy: string | null = null;
    let cur = el.parentElement;
    while (cur && cur !== document.documentElement) {
      const style = window.getComputedStyle(cur);
      const clipsX = style.overflowX !== "visible";
      const clipsY = style.overflowY !== "visible";
      if (clipsX || clipsY) {
        const cr = cur.getBoundingClientRect();
        const visW = clipsX ? Math.min(r.right, cr.right) - Math.max(r.left, cr.left) : r.width;
        const visH = clipsY ? Math.min(r.bottom, cr.bottom) - Math.max(r.top, cr.top) : r.height;
        if (visW < Math.min(r.width, 12) - 1 || visH < Math.min(r.height, 12) - 1) {
          clippedBy = `${cur.tagName.toLowerCase()}.${cur.className} (rect ${Math.round(cr.width)}x${Math.round(cr.height)}, overflow ${style.overflowX}/${style.overflowY})`;
          break;
        }
      }
      cur = cur.parentElement;
    }
    const cx = Math.min(vw - 1, Math.max(1, r.left + r.width / 2));
    const cy = Math.min(vh - 1, Math.max(1, r.top + r.height / 2));
    const hit = document.elementFromPoint(cx, cy);
    const hitInside = !!hit && (el === hit || el.contains(hit));
    return {
      width: r.width,
      height: r.height,
      left: r.left,
      top: r.top,
      right: r.right,
      bottom: r.bottom,
      vw,
      vh,
      clippedBy,
      hitInside,
      hitDesc: hit ? `${hit.tagName.toLowerCase()}.${hit.className}` : "null",
    };
  });
  expect(audit.width, `${label} width > 0`).toBeGreaterThan(0);
  expect(audit.height, `${label} height > 0`).toBeGreaterThan(0);
  expect(audit.left, `${label} left inside viewport`).toBeGreaterThanOrEqual(-1);
  expect(audit.top, `${label} top inside viewport`).toBeGreaterThanOrEqual(-1);
  expect(audit.right, `${label} right inside viewport (${audit.vw}px)`).toBeLessThanOrEqual(audit.vw + 1);
  expect(audit.bottom, `${label} bottom inside viewport (${audit.vh}px)`).toBeLessThanOrEqual(audit.vh + 1);
  expect(audit.clippedBy, `${label} must not be clipped by ancestor overflow`).toBeNull();
  expect(
    audit.hitInside,
    `${label} must be clickable at center (elementFromPoint hit ${audit.hitDesc})`,
  ).toBe(true);
}
