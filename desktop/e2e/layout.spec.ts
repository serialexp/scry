import { expect, test } from "@playwright/test";
import { expectUnclippedVisible, startAuthed } from "./helpers";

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

  test("mobile viewport (390x844) keeps header, fields dropdown, overlay, advanced panel, and timing popover inside viewport", async ({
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

    // Switch to Logs and verify Fields chip dropdown + All fields overlay fit on 390px phone.
    await page.getByRole("button", { name: "Logs", exact: true }).click();
    await page.getByRole("button", { name: /^Run$/i }).click();
    await expect(page.getByText("POST /v1/checkout accepted order_id=ord_98412")).toBeVisible();

    await page.locator(".field-chip").filter({ hasText: "service" }).click();
    const fieldPop = page.getByRole("dialog", { name: "service values" });
    await expectUnclippedVisible(fieldPop, "mobile service field dropdown");
    await page.keyboard.press("Escape");
    await expect(fieldPop).toBeHidden();

    await page.locator(".fields-more").click();
    const overlay = page.getByRole("dialog", { name: "Fields" });
    await expectUnclippedVisible(overlay, "mobile All fields overlay");
    await overlay.getByRole("button", { name: "Close fields" }).click();
    await expect(overlay).toBeHidden();

    // Advanced panel stacks cleanly without horizontal overflow.
    await page.locator("button.adv-toggle").click();
    await expect(page.locator(".qbar-adv")).toBeVisible();
    const advOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth - window.innerWidth,
    );
    expect(advOverflow, "advanced panel should not overflow horizontally on 390px phone").toBeLessThanOrEqual(1);
    await page.locator("button.adv-toggle").click();

    // TimingPopover stays inside 390px viewport.
    await page.locator("button.timing-chip").click();
    await expectUnclippedVisible(page.locator(".timing-panel"), "mobile TimingPopover");

    expect(errors).toEqual([]);
  });
});
