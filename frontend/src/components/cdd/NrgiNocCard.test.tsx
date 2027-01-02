/**
 * NrgiNocCard — claims that live in the markup: NRGI's figures are said to be
 * NRGI's, a blank is not shown as zero, no owner or state share is stated,
 * NRGI's warning on investment decisions is shown and the LEI is a graded match.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";

import { NrgiNocCard } from "./NrgiNocCard";
import type { SourceHit } from "../../lib/api";

function hit(): SourceHit {
  return {
    source_id: "nrgi_noc",
    hit_id: "OW6OFBNCKXC4US5C7523",
    name: "Equinor",
    summary: "NRGI national oil company · 2012–2024",
    raw: {
      lei: "OW6OFBNCKXC4US5C7523",
      gleif_legal_name: "EQUINOR ASA",
      latest_year: "2024",
      edition: "December 2026",
      terms_url: "https://www.nationaloilcompanydata.org/legal/terms-of-use",
      not_for_investment: "NRGI says the data is not intended for use in investment decisions.",
      companies: [
        {
          name: "Equinor", nrgi_id: "Statoil", country: "Norway", country_iso3: "NOR", region: "Western Europe",
          production_level: "Above 500,000 boe/day", production_group: "Internationalized operators",
          match: { method: "reviewed", basis: "matched by hand", gleif_name: "EQUINOR ASA", note: "" },
          years: [
            {
              year: "2024",
              figures: { transfers_total: 27904.26, dividends: 5747.26, total_revenue: 42864, reserves_boe: 5571000000 },
              answers: { audited: true, shares_traded: true },
              data_source: "Company Reporting",
              converted: true,
              documents: ["Statoil Annual Report & Form 20-F 2024"],
            },
            { year: "2013", figures: { total_revenue: 130000, transfers_total: 50000 }, answers: {}, data_source: "Company Reporting",
              figure_sources: { transfers_total: "EITI" }, converted: false, documents: [] },
            { year: "2012", figures: { total_revenue: 120000 }, answers: {}, data_source: "EITI", converted: false, documents: [] },
          ],
        },
      ],
    },
  } as unknown as SourceHit;
}

describe("NrgiNocCard", () => {
  it("shows the latest year's transfers and finances as NRGI publishes them", () => {
    render(<NrgiNocCard hit={hit()} />);
    expect(screen.getByText("US$27.9bn")).toBeInTheDocument();
    expect(screen.getByText("Dividends")).toBeInTheDocument();
    expect(screen.getByText("5.57bn boe")).toBeInTheDocument();
    expect(screen.getByText(/Audited by an independent external auditor/)).toBeInTheDocument();
    expect(screen.getByText(/NRGI converted the amounts to US dollars/)).toBeInTheDocument();
    expect(screen.getByText(/can differ from the company's accounts/)).toBeInTheDocument();
  });

  it("names a figure's source when it is not the year's", () => {
    const h = hit();
    const latest = (h.raw as { companies: { years: Record<string, unknown>[] }[] }).companies[0].years[0];
    latest.figure_sources = { reserves_boe: "EITI" };
    render(<NrgiNocCard hit={h} />);
    expect(screen.getByText("Reserves (EITI)")).toBeInTheDocument();
    expect(screen.getByText("Total revenue")).toBeInTheDocument();
    expect(screen.getByText(/took the figures not marked otherwise from the company's own reports/)).toBeInTheDocument();
    expect(screen.getByText("revenue US$130.0bn · to government US$50.0bn (EITI)")).toBeInTheDocument();
  });

  it("never shows a blank as zero", () => {
    render(<NrgiNocCard hit={hit()} />);
    expect(screen.queryByText("Royalties")).toBeNull();
    expect(screen.queryByText("Income tax")).toBeNull();
  });

  it("states no owner and carries NRGI's warning", () => {
    const { container } = render(<NrgiNocCard hit={hit()} />);
    const text = container.textContent ?? "";
    expect(text).toMatch(/publishes no ownership or state share/);
    expect(text).not.toMatch(/state-owned|owned by|shareholder/i);
    expect(text).toMatch(/not intended for use in investment decisions/);
  });

  it("lists earlier years one line each", () => {
    render(<NrgiNocCard hit={hit()} />);
    expect(screen.getByText("revenue US$120.0bn")).toBeInTheDocument();
  });
});
