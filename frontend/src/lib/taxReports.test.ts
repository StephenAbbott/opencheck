import { describe, expect, it } from "vitest";
import type { TaxReportsPayload } from "./api";
import { linkLabel, taxReportsView } from "./taxReports";

const payload: TaxReportsPayload = {
  status: "found",
  reports: [
    { group: "IBERDROLA", parent: "Iberdrola, S.A.", url: "https://www.taxplorer.eu/company/iberdrola/" },
  ],
  match_basis: "legal name and country",
  matched_on: "2026-12-22",
  source_url: "https://www.taxplorer.eu/",
  summary: "One sentence.",
};

describe("taxReportsView", () => {
  it("says nothing without a report", () => {
    expect(taxReportsView(null)).toBeNull();
    expect(taxReportsView(undefined)).toBeNull();
    expect(taxReportsView({ ...payload, reports: [] })).toBeNull();
  });

  it("carries the match basis and writes the date in words", () => {
    const view = taxReportsView(payload)!;
    expect(view.basis).toBe("legal name and country");
    expect(view.matchedOn).toBe("Matched 22 Dec 2026");
    expect(taxReportsView({ ...payload, matched_on: null })!.matchedOn).toBeNull();
  });

  it("names the group in the link", () => {
    expect(linkLabel(payload.reports[0])).toBe(
      "IBERDROLA: revenue, profit, tax and employees by country",
    );
  });
});
