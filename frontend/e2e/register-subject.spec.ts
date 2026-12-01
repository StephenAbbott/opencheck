import { expect, test, type ConsoleMessage, type Page } from "@playwright/test";

/**
 * A company with no LEI, from the name search to its report (the no-LEI
 * search ticket, 1 Dec 2026).
 *
 * The unit suites pin the pieces — `registerSearch.ts` merges and words the
 * rows, `registerSubject.ts` turns `?scheme=&id=` into a subject — but not the
 * journey: that a row under "On national registers (no LEI)" is a link, that
 * following it runs the register-anchored stream rather than the LEI one, and
 * that the report it draws is one page with the three modes a register
 * subject is offered and the sentence saying what is not.
 *
 * The e2e backend has no register indexes and no Companies House key, so the
 * two register streams are answered here with a fictional company in the
 * shapes production sends (read from api.opencheck.world on 1 Dec 2026), and
 * GLEIF's own search — which the page calls from the browser — answers that
 * it holds no such company. Nothing leaves the machine.
 */

const SCHEME = "GB-COH";
const NUMBER = "OC999901";
const NAME = "EXAMPLE TRADING LLP";

function sse(events: Array<[string, unknown]>): string {
  return events.map(([event, data]) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`).join("");
}

const REGISTER = {
  scheme: SCHEME,
  id: NUMBER,
  source_id: "companies_house",
  register_name: "UK Companies House",
};

const SEARCH_STREAM = sse([
  ["started", { query: "Example Trading", sources: [{ source_id: "companies_house", source_name: "UK Companies House", tier: "live" }] }],
  [
    "rows",
    {
      source_id: "companies_house",
      outcome: "answered",
      elapsed_ms: 412,
      lei_checked: true,
      rows: [
        {
          name: NAME, register: REGISTER, status: "dissolved", status_rank: 2, jurisdiction: "GB",
          match: "exact", match_rank: 0, summary: `${SCHEME} ${NUMBER} · dissolved`, lei: null, lei_source: null,
        },
      ],
    },
  ],
  ["done", { query: "Example Trading", answered: 1, timeout: 0, error: 0, lei_checked: true }],
]);

const VERDICT = "Dissolved on 19 January 2016, according to UK Companies House. No risk signals surfaced across the sources that answered.";

const LOOKUP_STREAM = sse([
  ["source_started", { source_id: "companies_house", source_name: "UK Companies House" }],
  [
    "register_done",
    {
      scheme: SCHEME, id: NUMBER, legal_name: NAME, jurisdiction: "GB",
      derived_identifiers: { gb_coh: NUMBER },
      register_record: {
        source_id: "companies_house", register: "Companies House", identifier: NUMBER,
        url: `https://find-and-update.company-information.service.gov.uk/company/${NUMBER}`,
      },
    },
  ],
  [
    "hit",
    {
      source_id: "companies_house", hit_id: NUMBER, kind: "entity", name: NAME,
      summary: `${SCHEME} ${NUMBER}`, finding: "No person with significant control named; 2 officers listed.",
      identifiers: { gb_coh: NUMBER }, raw: {}, is_stub: false,
    },
  ],
  ["source_completed", { source_id: "companies_house", hit_count: 1 }],
  ["sources_applicable", { source_ids: ["companies_house", "find_tender_uk"] }],
  ["source_started", { source_id: "find_tender_uk", source_name: "Find a Tender (UK public procurement)" }],
  ["source_completed", { source_id: "find_tender_uk", hit_count: 0 }],
  ["risk_signals", { signals: [], degraded_sources: [], verdict: VERDICT, source_liveness: {} }],
  ["done", { lei: null, scheme: SCHEME, id: NUMBER, bods_issues: [], license_notices: [], run_completed_at: "2026-12-01T14:32:14+00:00" }],
]);

const IGNORED_CONSOLE = [/favicon/i, /Download the React DevTools/i, /has no size|container has no/i];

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

test.beforeEach(async ({ page }) => {
  // Registered first, so the specific routes below are matched before it.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.hostname === "api.gleif.org") {
      return route.fulfill({
        status: 200,
        contentType: "application/vnd.api+json",
        headers: { "access-control-allow-origin": "*" },
        body: JSON.stringify({ data: [], meta: { pagination: { total: 0, lastPage: 1, currentPage: 1 } } }),
      });
    }
    if (url.hostname === "127.0.0.1" || url.hostname === "localhost") return route.continue();
    return route.fulfill({ status: 200, contentType: "text/css", body: "" });
  });
  await page.route(
    (url) => url.pathname === "/search/registers/stream",
    (route) => route.fulfill({ status: 200, contentType: "text/event-stream", body: SEARCH_STREAM }),
  );
  await page.route(
    (url) => url.pathname === "/lookup-register-stream",
    (route) => {
      const params = new URL(route.request().url()).searchParams;
      expect(params.get("scheme")).toBe(SCHEME);
      expect(params.get("id")).toBe(NUMBER);
      return route.fulfill({ status: 200, contentType: "text/event-stream", body: LOOKUP_STREAM });
    },
  );
});

test("a company with no LEI is found by name and checked on its register number", async ({ page }) => {
  const errors = watchConsole(page);
  const leiStreams: string[] = [];
  page.on("request", (req) => {
    if (new URL(req.url()).pathname === "/lookup-stream") leiStreams.push(req.url());
  });

  await page.goto("/");
  const nameBox = page.getByRole("searchbox", { name: "Company name" });
  await nameBox.fill("Example Trading");
  await nameBox.press("Enter");

  const section = page.locator("section", { has: page.getByRole("heading", { name: "On national registers (no LEI)" }) });
  await expect(section).toBeVisible();
  const row = section.getByRole("link", { name: new RegExp(`${NAME}.*${NUMBER}, no LEI`) });
  await expect(row).toHaveAttribute("href", `/?scheme=${SCHEME}&id=${NUMBER}`);
  await row.click();

  await expect(page).toHaveURL(new RegExp(`[?&]scheme=${SCHEME}&id=${NUMBER}`));
  await expect(page.locator("h1")).toHaveCount(1);
  await expect(page.locator("h1")).toContainText(NAME);
  await expect(page.getByText(/This company has no LEI, so OpenCheck checked it by its register number/)).toBeVisible();
  await expect(page.getByText(VERDICT.split(".")[0])).toBeVisible();

  // The modes a register subject is offered, and no others.
  await expect(page.getByRole("tab")).toHaveText(["QuickCheck", "FullCheck", "BackgroundCheck"]);
  // Two sources applied and both answered; GLEIF was never asked, so it is
  // not counted (it read "3 of 3" before the fix of 1 Dec 2026).
  await expect(page.getByText(/^2 of 2 sources answered/)).toBeVisible();
  expect(leiStreams, "the register report must not run the LEI stream").toEqual([]);
  expect(errors).toEqual([]);
});

test("a register report opened from its URL fits a phone", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`/?scheme=${SCHEME}&id=${NUMBER}`);
  await expect(page.locator("h1")).toContainText(NAME);
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  expect(overflow, "page scrolls sideways").toBeLessThanOrEqual(1);
});
