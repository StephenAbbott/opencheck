import { expect, test, type ConsoleMessage, type Page } from "@playwright/test";
import { CHECK_MODES } from "../src/lib/checkMode";

/**
 * Six pages and a report (Phase 168).
 *
 * The vitest suite could not have caught any of the three failures that made
 * the case for this file, because none of them was a wrong value:
 *
 *  - **the v1/v2 mix** — two design-system generations on one page;
 *  - **the double verdict** — one sentence, rendered twice;
 *  - **the tab overflow** — four modes in a strip that fits three, at 390px.
 *
 * All three are properties of a rendered page: how many of a thing there
 * are, and whether it fits. So the assertions below are mostly counting and
 * measuring, and they run over every route a reader can reach plus one
 * curated report. What each page *says* is asserted next door, in the unit
 * and component suites, where a failure names the sentence rather than the
 * screenshot.
 */

/** BP: the cheapest complete report — bulk BODS, no keys (a homepage card until Phase 312). */
const BP = "213800LH1BZH3DI6G760";

/** Rosneft: a curated card with bulk BODS, and a network whose rows are wider than a phone. */
const ROSNEFT = "253400JT3MQWNDKMJE44";

/**
 * Nothing leaves the machine. The page asks Google Fonts for three families
 * and that is the only third party it talks to; letting the request through
 * makes the run depend on a CDN — closed in a sandbox, slow on a bad day —
 * to prove something about fonts that this file does not test.
 *
 * Answered empty rather than aborted: an aborted request is itself a console
 * error, which would have made the console assertion below assert the mock.
 */
test.beforeEach(async ({ page }) => {
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === "127.0.0.1" || url.hostname === "localhost") return route.continue();
    return route.fulfill({ status: 200, contentType: "text/css", body: "" });
  });
});

const ROUTES = [
  { path: "/", name: "home" },
  { path: "/sources", name: "sources" },
  { path: "/features", name: "features" },
  { path: "/about", name: "about" },
  { path: "/api", name: "api" },
  { path: "/changelog", name: "changelog" },
  { path: "/batch", name: "batch" },
  { path: "/changes", name: "changes" },
  { path: "/analyse", name: "analyse" },
  { path: "/glossary", name: "glossary" },
  { path: "/knowability", name: "what can be known" },
  { path: "/knowability/cyprus", name: "what can be known in one country" },
] as const;

/**
 * Console noise we accept. Deliberately short: an allowlist that grows
 * without argument is how a console check stops meaning anything.
 */
const IGNORED_CONSOLE = [
  /favicon/i,
  /Download the React DevTools/i,
  // The graph measures itself on a hidden tab and Cytoscape says so.
  /has no size|container has no/i,
];

function watchConsole(page: Page): string[] {
  const errors: string[] = [];
  page.on("console", (msg: ConsoleMessage) => {
    if (msg.type() !== "error") return;
    const text = msg.text();
    if (!IGNORED_CONSOLE.some((re) => re.test(text))) errors.push(text);
  });
  page.on("pageerror", (err) => errors.push(`pageerror: ${err.message}`));
  return errors;
}

/** Nothing may stick out sideways: the whole class the tab overflow belongs to. */
async function expectNoHorizontalOverflow(page: Page) {
  const overflow = await page.evaluate(() => {
    const doc = document.documentElement;
    // 1px of tolerance for sub-pixel layout, and report the widest offender
    // so a failure says which element to look at rather than just "wider".
    if (doc.scrollWidth <= window.innerWidth + 1) return null;
    let worst: { tag: string; right: number } | null = null;
    for (const el of document.body.querySelectorAll<HTMLElement>("*")) {
      const right = el.getBoundingClientRect().right;
      if (right > window.innerWidth + 1 && (!worst || right > worst.right)) {
        worst = {
          tag: `${el.tagName.toLowerCase()}.${(el.className || "").toString().split(" ")[0]}`,
          right,
        };
      }
    }
    return { scrollWidth: doc.scrollWidth, innerWidth: window.innerWidth, worst };
  });
  expect(overflow, "page scrolls sideways").toBeNull();
}

test.describe("every page a reader can reach", () => {
  for (const route of ROUTES) {
    test(`${route.name} renders, once, without console errors`, async ({ page }) => {
      const errors = watchConsole(page);
      await page.goto(route.path);

      // One first-level heading per page: the outline is a decision, and a
      // second <h1> is how two page templates end up stacked on one route.
      await expect(page.locator("h1")).toHaveCount(1);
      await expect(page.locator("header")).toHaveCount(1);
      await expect(page.getByRole("contentinfo")).toHaveCount(1);
      await expectNoHorizontalOverflow(page);
      expect(errors, `console errors on ${route.path}`).toEqual([]);
    });
  }

  test("the routes are real URLs, not just in-page state", async ({ page }) => {
    // Deep-linking and the back button are the same mechanism; the nav
    // pushes history, so a reload of /sources has to serve /sources.
    await page.goto("/sources");
    await expect(page.getByRole("heading", { name: "Sources", exact: true, level: 2 })).toBeVisible();
    await page.goto("/");
    await page.getByRole("link", { name: "Sources", exact: true }).first().click();
    await expect(page).toHaveURL(/\/sources$/);
    await page.goBack();
    await expect(page).toHaveURL(/\/$/);
  });
});

test("the sources page carries the weekly sweep's verdict", async ({ page }) => {
  await page.goto("/sources");
  const cards = page.getByRole("listitem");
  await expect(cards.first()).toBeVisible();
  expect(await cards.count()).toBeGreaterThan(30);

  // Health is read from a release asset the deployment may or may not reach.
  // When it is there, every card the sweep knows carries a verdict and a
  // disclosure; when it is not, the catalogue renders exactly as before —
  // both are correct, so the smoke asserts the pair rather than one of them.
  const strip = page.getByText(/Last sweep ·/);
  if (await strip.count()) {
    await expect(strip.first()).toBeVisible();
    const details = page.getByRole("button", { name: /Health details/ });
    expect(await details.count()).toBeGreaterThan(0);
    const first = details.first();
    const before = await first.getAttribute("aria-expanded");
    await first.click();
    await expect(first).toHaveAttribute("aria-expanded", before === "true" ? "false" : "true");
  } else {
    await expect(page.getByRole("button", { name: /Health details/ })).toHaveCount(0);
  }
});

test("a curated report answers once, and says so at the top", async ({ page }) => {
  const errors = watchConsole(page);
  await page.goto(`/?lei=${BP}`);

  const verdict = page.getByRole("region", { name: "What this check found" });
  await expect(verdict).toBeVisible({ timeout: 150_000 });

  // The double verdict, pinned where it happened. One top, one subject, and
  // it opens with the ownership answer; the strip it replaced is not there too.
  await expect(verdict).toHaveCount(1);
  await expect(verdict.getByRole("heading", { name: "Who owns and controls it?" })).toHaveCount(1);
  await expect(page.getByRole("heading", { name: "What we found" })).toHaveCount(0);
  // Once, and at the top: the limits the answer is given within.
  await expect(verdict.getByTestId("knowability-band")).toHaveCount(1);
  await expect(page.locator("h1")).toHaveCount(1);

  await expect(page.getByText(/BP P\.L\.C\./i).first()).toBeVisible();
  await expect(page.getByRole("tablist", { name: "Check mode" })).toHaveCount(1);

  // Coverage is a claim about the registry, not about this run's luck: it
  // must name a denominator, never "10 of 10" alone (Phase 156).
  await expect(verdict.getByText(/sources? (apply|answered)/).first()).toBeVisible();

  await expectNoHorizontalOverflow(page);
  expect(errors, "console errors on a curated report").toEqual([]);
});

test.describe("the report at phone width", () => {
  test.use({ viewport: { width: 390, height: 844 } });

  test("shows every check mode without a sideways scroll", async ({ page }) => {
    await page.goto(`/?lei=${BP}`);
    await expect(page.getByRole("region", { name: "What this check found" })).toBeVisible({
      timeout: 150_000,
    });

    const tabs = page.getByRole("tablist", { name: "Check mode" }).getByRole("tab");
    // Five since Phase 185 (Subsidiaries). Read the count from the strip's
    // own source of truth rather than restating it: CHECK_MODES is what
    // App.tsx renders, so a sixth mode moves this assertion by itself.
    await expect(tabs).toHaveCount(CHECK_MODES.length);

    // The failure was not that the tabs were missing — it was that two of
    // them sat outside the viewport, so they did not exist unless you knew
    // to swipe. Phase 157 stacked them into a 2-column grid below `sm` (an
    // odd fifth cell spans the last row, Phase 185); this measures the
    // outcome rather than the class names.
    for (const tab of await tabs.all()) {
      await expect(tab).toBeVisible();
      const box = (await tab.boundingBox())!;
      expect(box.x, "a tab starts off-screen").toBeGreaterThanOrEqual(-1);
      expect(box.x + box.width, "a tab ends off-screen").toBeLessThanOrEqual(391);
      // Phase 157 asked for 56px targets; anything under 44 fails WCAG 2.5.5.
      expect(box.height, "tab target too small to hit").toBeGreaterThanOrEqual(44);
    }

    await expectNoHorizontalOverflow(page);
  });

  test("puts the ownership answer, then the mode tabs, on the first screen", async ({ page }) => {
    await page.goto(`/?lei=${BP}`);
    const verdict = page.getByRole("region", { name: "What this check found" });
    await expect(verdict).toBeVisible({ timeout: 150_000 });
    const tabsBox = (await page.getByRole("tablist", { name: "Check mode" }).boundingBox())!;
    const verdictBox = (await verdict.boundingBox())!;
    // The Opus 5.5 check measured the tabs ~1,290px down Shell at 390px,
    // under every verdict column, so Phase 245 put them first. The answer is
    // short enough to go above them again, as long as both stay on the first
    // screen. Measured as an order and against 844px, not as class names.
    expect(tabsBox.y, "the tabs sit above the answer").toBeGreaterThan(verdictBox.y);
    expect(tabsBox.y, "the tabs start below the first screen").toBeLessThan(844);
    // One search entry point on a report: the header's, not a row above the subject.
    await expect(page.getByRole("button", { name: "Search for another company or person" })).toBeVisible();
    await expect(page.getByText("More search options — national ID, person name")).toHaveCount(0);
  });

  test("draws the FullCheck network without a sideways scroll", async ({ page }) => {
    // Rosneft's FullCheck scrolled the page to 1,050px at 390px (12 Nov 2026).
    // The culprit was not the canvas marks but the "Read as text" tree (open
    // first on a phone): its rows scroll sideways inside it, and the rows'
    // absolutely positioned screen-reader text escaped that scroll box until
    // the tree became their containing block.
    await page.goto(`/?lei=${ROSNEFT}&mode=full`);
    // On a phone the path to the top comes first and the network is one press
    // away (23 Dec 2026).
    const show = page.getByRole("button", { name: "Show the whole network" });
    await expect(show).toBeVisible({ timeout: 150_000 });
    await expect(page.getByRole("heading", { name: "Path to the top" })).toBeVisible();
    await expect(page.getByRole("tree")).toHaveCount(0);
    await show.click();
    const tree = page.getByRole("tree").first();
    await expect(tree).toBeVisible({ timeout: 150_000 });
    // Offline, no screen runs and no source gives an integrated-ownership
    // figure, so no row is as wide as Rosneft's were in production, and none
    // ends in the "Integrated ownership:" screen-reader label that escaped.
    // Recreate both on the real tree: widen the rows as the signal chips did,
    // and end the first row with screen-reader text as that cell does.
    await page.addStyleTag({ content: '[role="tree"] > [role="treeitem"] { min-width: 1200px; }' });
    await tree.locator('[role="treeitem"]').first().evaluate((row) => {
      // The cell is a flex item holding the label, as BodsTree renders it: an
      // absolutely positioned child of the flex row itself would sit at its start.
      const cell = document.createElement("span");
      cell.className = "flex-shrink-0";
      const label = document.createElement("span");
      label.className = "sr-only";
      label.textContent = "Integrated ownership: ";
      cell.append(label, "75–100%");
      row.appendChild(cell);
    });
    expect(
      await tree.evaluate((el) => el.scrollWidth > el.clientWidth),
      "the tree's rows fit a phone, so the leak cannot show",
    ).toBe(true);
    await expectNoHorizontalOverflow(page);
  });
});

test("at 1280×800 the mode tabs are on the first screen (Phase 245)", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.goto(`/?lei=${BP}`);
  await expect(page.getByRole("region", { name: "What this check found" })).toBeVisible({
    timeout: 150_000,
  });
  const box = (await page.getByRole("tablist", { name: "Check mode" }).boundingBox())!;
  // Whole strip in view, not just its top edge.
  expect(box.y + box.height, "the tabs end below the first screen").toBeLessThanOrEqual(800);
  await expect(page.getByRole("button", { name: "More search options" })).toBeVisible();
});

test.describe("every page at 320px (Phase 241)", () => {
  // WCAG 1.4.10: content reflows at 320 CSS px. The Opus 5.5 check found
  // /changelog, /api and /about scrolling sideways there, and the header nav
  // clipped to "Fea" — invisible to the overflow check above, because the
  // header's `overflow-hidden` swallowed it while the link stayed focusable.
  test.use({ viewport: { width: 320, height: 720 } });

  for (const route of ROUTES) {
    test(`${route.name} reflows without a sideways scroll`, async ({ page }) => {
      await page.goto(route.path);
      await expect(page.locator("h1")).toHaveCount(1);
      await expectNoHorizontalOverflow(page);
      // Every nav item is wholly on screen, not clipped by the header.
      const items = page.getByRole("navigation", { name: "Site navigation" }).getByRole("button");
      expect(await items.count()).toBeGreaterThan(0);
      for (const item of await items.all()) {
        const box = (await item.boundingBox())!;
        expect(box.x, "a nav item starts off-screen").toBeGreaterThanOrEqual(0);
        expect(box.x + box.width, "a nav item is clipped").toBeLessThanOrEqual(320);
      }
    });
  }
});

test.describe("the header is one row on a phone report (Phase 251)", () => {
  // On an iPhone (390px) a report page's header broke onto two lines: the mark
  // on one, the search icon and the three links on the next. 360px is the
  // narrowest common phone; below it (320) the row may wrap, and the Phase 241
  // test above holds it to wrapping rather than clipping.
  test.use({ viewport: { width: 360, height: 800 } });

  test("mark, search icon and every nav link share one line", async ({ page }) => {
    await page.goto(`/?lei=${BP}`);
    await expect(page.getByRole("region", { name: "What this check found" })).toBeVisible({
      timeout: 150_000,
    });
    const banner = page.getByRole("banner");
    const mark = banner.getByRole("button", { name: "OpenCheck — back to homepage" });
    const items = banner.getByRole("navigation", { name: "Site navigation" }).getByRole("button");
    await expect(
      items.filter({ has: page.locator("svg") }),
      "the report page shows the search icon",
    ).toHaveCount(1);
    const markBox = (await mark.boundingBox())!;
    const markMid = markBox.y + markBox.height / 2;
    for (const item of await items.all()) {
      const box = (await item.boundingBox())!;
      expect(
        Math.abs(box.y + box.height / 2 - markMid),
        `"${(await item.getAttribute("aria-label")) ?? (await item.textContent())}" wrapped below the mark`,
      ).toBeLessThanOrEqual(4);
      expect(box.x + box.width, "a nav item is clipped").toBeLessThanOrEqual(360);
    }
  });
});

test("the arrow keys walk every check mode (Phase 241)", async ({ page }) => {
  await page.goto(`/?lei=${BP}`);
  await expect(page.getByRole("region", { name: "What this check found" })).toBeVisible({
    timeout: 150_000,
  });
  const tablist = page.getByRole("tablist", { name: "Check mode" });
  await tablist.getByRole("tab", { selected: true }).focus();
  // Before Phase 241 focus moved into the panel after the first →, so the
  // second press did nothing: a keyboard user moved one tab at a time.
  for (let i = 1; i < CHECK_MODES.length; i++) {
    await page.keyboard.press("ArrowRight");
    await expect(tablist.getByRole("tab", { selected: true })).toHaveAttribute("id", `tab-${CHECK_MODES[i]}`);
    await expect(page.locator(`#tab-${CHECK_MODES[i]}`)).toBeFocused();
  }
  await page.keyboard.press("Home");
  await expect(page.locator(`#tab-${CHECK_MODES[0]}`)).toBeFocused();
  await page.keyboard.press("End");
  await expect(page.locator(`#tab-${CHECK_MODES[CHECK_MODES.length - 1]}`)).toBeFocused();
});

test.describe("the Subsidiaries tab's rows at phone width (Phase 261)", () => {
  // Phase 261 gave each GLEIF row a lapsed-LEI chip, a date line and a
  // "via" line or an outside-parent sentence, so the rows got longer. The
  // offline backend has no GLEIF network, so the one answer this test needs
  // is supplied in the Phase 255 shape — the longest lines a real row carries.
  test.use({ viewport: { width: 390, height: 844 } });

  const MID = "213800C2Y6KDQCD2WZ09";
  const OUTSIDE = "213800AAAAAAAAAAAA99";
  const children = [
    {
      lei: MID, name: "SHELL INTERNATIONAL EXPLORATION AND PRODUCTION HOLDINGS LIMITED",
      jurisdiction: "GB", status: "ACTIVE", relation: "both", link: `https://search.gleif.org/#/record/${MID}`,
      relationship_start: "2013-11-01", relationship_end: null,
      lei_registration: { status: "ISSUED", label: "Issued", flag: false, since: null, next_renewal_date: "2027-01-01" },
      direct_parent_lei: null, direct_parent_in_network: null,
    },
    {
      lei: "549300XNL1VRVIODFM92", name: "SHELL DEEPWATER BORNEO SUBSIDIARY COMPANY B.V.",
      jurisdiction: "NL", status: "ACTIVE", relation: "ultimate", link: "https://search.gleif.org/",
      relationship_start: "2001-04-01", relationship_end: "2021-03-03",
      lei_registration: { status: "LAPSED", label: "Lapsed", flag: true, since: "2019-10-19", next_renewal_date: "2019-10-19" },
      direct_parent_lei: MID, direct_parent_in_network: true,
    },
    {
      lei: "5493000000000000BG01", name: "BG INTERNATIONAL (CNS) LIMITED",
      jurisdiction: "GB", status: "ACTIVE", relation: "ultimate", link: "https://search.gleif.org/",
      relationship_start: null, relationship_end: null,
      lei_registration: { status: "PENDING_ARCHIVAL", label: "Pending archival", flag: true, since: null, next_renewal_date: null },
      direct_parent_lei: OUTSIDE, direct_parent_in_network: false,
    },
  ];
  const network = {
    lei: BP, available: true, reason: null, children_available: true, direct_available: true,
    ultimate_available: true, snapshot_fallback: false, snapshot_date: null, snapshot_source: null,
    degraded_detail: null, unavailable_reason: null, direct_total: 1, ultimate_total: 3,
    distinct_fetched: 3, indirect_only: 2, node_estimate: 3, render_mode: "table", truncated: false,
    jurisdictions: [{ code: "US-DE", count: 17 }, { code: "CA-AB", count: 6 }, { code: "CA", count: 5 }],
    countries: [{ code: "US", count: 17 }, { code: "CA", count: 11 }],
    enriched: false, children, bods: null,
  };

  test("carries the new row lines without a sideways scroll", async ({ page }) => {
    await page.route(
      (url) => url.pathname === "/subsidiaries",
      (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(network) }),
    );
    await page.goto(`/?lei=${BP}&mode=subsidiaries`);
    const panel = page.locator("#panel-subsidiaries");
    await expect(panel.getByTestId("country-spread")).toContainText("CA 11", { timeout: 150_000 });
    await expect(panel.getByTestId("enrichment-note")).toBeVisible();
    await expect(panel.getByText(/^LEI lapsed since/)).toBeVisible();
    await expect(panel.getByRole("link", { name: children[0].name }).last()).toBeVisible();
    await expect(panel.getByText(new RegExp(`GLEIF names ${OUTSIDE}`))).toBeVisible();
    await expect(panel.getByText(/^Consolidated 1 Apr 2001 – ended 3 Mar 2021$/)).toBeVisible();
    await expectNoHorizontalOverflow(page);
  });
});

test.describe("the daily changes page at phone width", () => {
  test.use({ viewport: { width: 390, height: 844 } });

  // The e2e backend holds no daily changes, so the empty page passed the
  // route sweep above while a real day scrolled sideways by 111px: the curl
  // lines in the download box widened the grid's implicit column. A day with
  // rows, parent LEIs and a file is what the page is like in production.
  const DAY = "2026-11-26";
  const index = {
    available: true,
    days: [{ day: DAY, bands: { headline: 1, record: 1, new: 3 }, sources: {} }],
    files: [{
      day: DAY, bods: `/changes/${DAY}.jsonl.gz`, csv: `/changes/${DAY}.csv`,
      json: `/daily-changes/${DAY}.json`, bytes: 123456, statements: 582, leis: 200,
    }],
  };
  const dayBody = {
    day: DAY, complete: true, counts: { headline: 1, record: 1, new: 3 }, sources: {},
    opensanctions_notice: "",
    rows: [
      {
        lei: "5493001KJTIIGC8Y1R12", name: "A COMPANY WITH A LONG REGISTERED NAME LIMITED",
        jurisdiction: "GB", source: "gleif", band: "headline", reasons: ["parent_changed"],
        changes: [
          { field: "direct_parent_lei", old: "213800LH1BZH3DI6G760", new: "253400JT3MQWNDKMJE44" },
          { field: "ultimate_parent_lei", old: "213800LH1BZH3DI6G760", new: "253400JT3MQWNDKMJE44" },
        ],
        as_of: "2026-11-26T16:00:00Z",
      },
      {
        lei: "529900T8BM49AURSDO55", name: "ANOTHER COMPANY GMBH", jurisdiction: "DE",
        source: "gleif", band: "record", reasons: ["legal_name"],
        changes: [{ field: "legal_name", old: "OLD NAME GMBH", new: "ANOTHER COMPANY GMBH" }],
        as_of: "2026-11-26T16:00:00Z",
      },
    ],
  };

  test("a day with rows fits the screen", async ({ page }) => {
    await page.route(
      (url) => url.pathname === "/daily-changes",
      (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(index) }),
    );
    await page.route(
      (url) => url.pathname === `/daily-changes/${DAY}.json`,
      (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(dayBody) }),
    );
    await page.goto(`/changes?day=${DAY}`);
    await expect(page.getByText("A COMPANY WITH A LONG REGISTERED NAME LIMITED")).toBeVisible();
    await expect(page.getByText(/curl -OJL/)).toBeAttached();
    await expectNoHorizontalOverflow(page);
  });
});

test.describe("the blog at phone width", () => {
  test.use({ viewport: { width: 390, height: 844 } });

  // The blog is server-rendered by the backend, so it is read there directly.
  // "What changed today" was 541px wide on an iPhone (27 Nov 2026):
  // its curl line, in a <pre>, widened the one-column grid the post folds
  // into below 860px, and the title, date box and image went with it.
  const BACKEND = "http://127.0.0.1:8000";

  test("every post fits the screen", async ({ page, request }) => {
    const feed = await (await request.get(`${BACKEND}/blog/sitemap.xml`)).text();
    const posts = [...feed.matchAll(/<loc>[^<]*?(\/blog\/[^<]+)<\/loc>/g)].map((m) => m[1]);
    expect(posts.length).toBeGreaterThan(0);
    for (const path of ["/blog", ...posts]) {
      await page.goto(`${BACKEND}${path}`);
      const width = await page.evaluate(() => document.documentElement.scrollWidth);
      expect(width, `${path} scrolls sideways`).toBeLessThanOrEqual(391);
    }
  });
});
