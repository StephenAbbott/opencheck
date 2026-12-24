import { expect, test, type Page } from "@playwright/test";

/**
 * A page opened while OpenCheck restarts (the 502-pages ticket, 23 Dec 2026).
 *
 * A deploy takes the server away for a moment. A reader whose HTML arrived
 * just before it got 502 for the script or the stylesheet and saw a blank
 * page. The inline script in index.html says so and loads the page again.
 */

const MESSAGE = "OpenCheck is restarting. This page will load again by itself in a moment.";

/** Nothing leaves the machine, and `kind` of file answers 502 while down. */
async function restarting(page: Page, kind: RegExp) {
  const state = { down: true, versionUp: true, loads: 0 };
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname !== "127.0.0.1" && url.hostname !== "localhost") {
      return route.fulfill({ status: 200, contentType: "text/css", body: "" });
    }
    if (route.request().isNavigationRequest()) state.loads += 1;
    const broken = url.pathname === "/version.json" ? !state.versionUp : kind.test(url.pathname);
    if (state.down && broken) return route.fulfill({ status: 502, body: "Bad Gateway" });
    return route.continue();
  });
  return state;
}

for (const [what, kind] of [
  ["script", /^\/assets\/index-[^/]+\.js$/],
  ["stylesheet", /^\/assets\/index-[^/]+\.css$/],
] as const) {
  test(`a page whose ${what} answers 502 says so, then loads by itself`, async ({ page }) => {
    const state = await restarting(page, kind);
    state.versionUp = false;
    await page.goto("/");
    await expect(page.getByText(MESSAGE)).toBeVisible();
    await page.waitForTimeout(3000);
    expect(state.loads, "it waits for the server before loading again").toBe(1);

    state.down = false;
    await expect(page.locator("h1")).toHaveCount(1, { timeout: 20_000 });
    await expect(page.getByText(MESSAGE)).toHaveCount(0, { timeout: 20_000 });
    expect(state.loads).toBe(2);
  });
}

test("a script that never loads stops after three tries and offers a link", async ({ page }) => {
  const state = await restarting(page, /^\/assets\/index-[^/]+\.js$/);
  await page.goto("/");
  await expect(page.getByText("OpenCheck did not finish loading.")).toBeVisible({ timeout: 30_000 });
  expect(state.loads).toBe(4);

  state.down = false;
  await page.getByRole("link", { name: "Load the page again" }).click();
  await expect(page.locator("h1")).toHaveCount(1);
});
