import { expect, test } from "@playwright/test";

test("endpoint list shows health for each endpoint", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Endpoint health" })).toBeVisible();
  const alpha = page.getByRole("row", { name: /alpha/ });
  await expect(alpha).toContainText("closed");
  await expect(alpha.getByRole("cell").nth(2)).toHaveText("6");
  await expect(alpha.getByRole("cell").nth(5)).toHaveText("2");
  await expect(page.getByRole("row", { name: /gamma/ })).toContainText("open");
});

test("keyboard only: skip link, arrow keys between endpoints, Enter opens one", async ({ page }) => {
  await page.goto("/");
  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: "Skip to content" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.locator("#content")).toBeFocused();

  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: "alpha" })).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(page.getByRole("link", { name: "beta" })).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("ArrowUp");
  await expect(page.getByRole("link", { name: "beta" })).toBeFocused();
  await page.keyboard.press("ArrowUp");
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/endpoints\/alpha$/);
  await expect(page.getByRole("heading", { name: "alpha" })).toBeVisible();
});

test("detail page shows the gap timeline and dead letters", async ({ page }) => {
  await page.goto("/endpoints/alpha");
  const gaps = page.getByRole("region", { name: "Gap timeline" });
  await expect(gaps.getByRole("listitem")).toHaveCount(2);
  await expect(gaps.getByRole("listitem").first()).toContainText("dead #3 to #4");
  await expect(gaps.getByRole("listitem").last()).toContainText("pending #5 to #6");
  const dead = page.getByRole("region", { name: "Dead letters" });
  await expect(dead.getByRole("row", { name: /HTTP 503/ })).toBeVisible();
  await expect(dead.getByRole("row", { name: /HttpTimeoutException/ })).toBeVisible();
});

test("keyboard only: preview, then confirm, a replay", async ({ page }) => {
  await page.goto("/endpoints/delta");
  await expect(page.getByRole("region", { name: "Dead letters" }).getByRole("row")).toHaveCount(4); // header + 3
  await page.getByLabel("From sequence").focus();
  await page.keyboard.type("2");
  await page.keyboard.press("Tab");
  await page.keyboard.type("4");
  await expect(page.getByRole("button", { name: /^Replay/ })).toHaveCount(0);
  await page.keyboard.press("Enter"); // submits the form: Preview
  await expect(page.getByRole("status")).toHaveText("3 deliveries would be replayed.");

  // Changing the range removes the confirm button until the new range is previewed.
  await page.getByLabel("To sequence").focus();
  await page.keyboard.type("0");
  await expect(page.getByRole("button", { name: /^Replay/ })).toHaveCount(0);
  await page.keyboard.press("Backspace");
  await expect(page.getByRole("button", { name: "Replay 3 deliveries" })).toBeVisible();

  await page.keyboard.press("Tab"); // Preview button
  await page.keyboard.press("Tab"); // Replay button
  await expect(page.getByRole("button", { name: "Replay 3 deliveries" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("status")).toHaveText("Queued 3 deliveries for replay.");

  await page.reload();
  await expect(page.getByRole("region", { name: "Dead letters" })).toContainText("None.");
  await expect(page.getByRole("region", { name: "Gap timeline" }).getByRole("listitem")).toHaveCount(1);
});

test("replay rejects a range that is too large", async ({ page }) => {
  await page.goto("/endpoints/beta");
  await page.getByLabel("From sequence").fill("1");
  await page.getByLabel("To sequence").fill("50000");
  await page.getByRole("button", { name: "Preview" }).click();
  await expect(page.getByRole("status")).toContainText("Error");
});
