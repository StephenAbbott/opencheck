/**
 * The places the 30 Nov 2026 production explorer still found an ISO date
 * ("notice published 2026-03-09", "GLEIF Golden Copy of 2026-11-30",
 * "Entry source: Electronic submission, 2020-12-18"). Each says the day in
 * the house form — "9 Mar 2026" — and no sentence here may carry a
 * YYYY-MM-DD.
 */
import { describe, expect, it } from "vitest";

import { dateLabel } from "./findTender";
import { mirrorCaption } from "./vocab";
import { registerStatusLabel } from "./liveness";
import { bodaccChangeLines, checkedSentence } from "./watchlist";
import { rowFinding } from "./sourceFinding";
import { describeRoleInterest } from "./backgroundCheck";

const ISO_DAY = /\b\d{4}-\d{2}-\d{2}\b/;

describe("dates the reader sees", () => {
  it("Find a Tender's notice dates", () => {
    const line = dateLabel({ ocid: "o", award_id: "a", date: "2026-03-09", date_basis: "published" });
    expect(line).toBe("notice published 9 Mar 2026");
  });

  it("the GLEIF mirror caption", () => {
    const line = mirrorCaption("2026-11-30");
    expect(line).toContain("GLEIF Golden Copy of 30 Nov 2026");
    expect(line).not.toMatch(ISO_DAY);
  });

  it("a register status's since date", () => {
    const line = registerStatusLabel({ source: "x", liveness: "terminal", since: "2019-04-03", raw: null });
    expect(line).toBe("Dissolved · since 3 Apr 2019");
  });

  it("watchlist lines", () => {
    const lines = bodaccChangeLines({
      notices: [{ label: "Sale", effective: "2023-07-24", published: "2023-08-01" }],
    } as never);
    expect(lines[0]).toContain("judgment of 24 July 2023; published in BODACC 1 Aug 2023");
    const checked = checkedSentence([{ liveness: "live", retrieved_at: "2026-11-30T09:00:00Z" } as never]);
    expect(checked).toContain("on 30 Nov 2026");
  });

  it("a finding stored before the backend worded its dates", () => {
    const row = rowFinding({ finding: "On the register since 2014-05-20, Private company.", summary: "" });
    expect(row?.lead).toBe("On the register since 20 May 2014, Private company.");
  });

  // The 7 Dec 2026 explorer: "Director, from 2010-12-07 — CAMPBELL KEMP
  // HOLDINGS LIMITED (7 Dec 2010)" on BackgroundCheck. The register's
  // details keep the ISO day in the export; the role line words it, and
  // drops the clause when it only repeats the start date shown beside it.
  it("a BackgroundCheck role taken from a register's details", () => {
    expect(
      describeRoleInterest({ details: "Director, from 2010-12-07", startDate: "2010-12-07" }),
    ).toBe("Director");
    const other = describeRoleInterest({ details: "Secretary, from 2011-01-03", startDate: "2010-12-07" });
    expect(other).toBe("Secretary, from 3 Jan 2011");
    expect(describeRoleInterest({ details: "Entry source: Electronic submission, 2020-12-18" })).not.toMatch(ISO_DAY);
  });
});
