import { expect, test } from "@playwright/test";
import { startAuthed } from "./helpers";

test.describe("Responsive layout and viewport bounds", () => {
  test("desktop viewport (1280x800) has no horizontal overflow across views", async ({
    page,
    request,
  }) => {
    const errors = await startAuthed(page, request);

    for (const nav of ["Explore", "Dashboards", "Alerts", "Errors", "Fleet"]) {
      await page.getByRole("link", { name: nav }).click();
      await page.waitForTimeout(150);
      const overflow = await page.evaluate(
        () => document.documentElement.scrollWidth - window.innerWidth,
      );
      expect(overflow, `${nav} should not overflow horizontally at 1280px`).toBeLessThanOrEqual(1);
    }

    expect(errors).toEqual([]);
  });

  test("mobile viewport (390x844) keeps top bar nav, target picker, and logout within viewport", async ({
    page,
    request,
  }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    const errors = await startAuthed(page, request);

    const headerOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth - window.innerWidth,
    );
    expect(headerOverflow, "page should not overflow horizontally on a 390px phone").toBeLessThanOrEqual(1);

    for (const locator of [
      page.getByRole("link", { name: "Fleet" }),
      page.locator("select.conn-target"),
      page.getByRole("button", { name: "Log out" }),
    ]) {
      const box = await locator.boundingBox();
      expect(box).not.toBeNull();
      expect(box!.x + box!.width, "header control must stay inside 390px viewport").toBeLessThanOrEqual(391);
    }

    expect(errors).toEqual([]);
  });
});
