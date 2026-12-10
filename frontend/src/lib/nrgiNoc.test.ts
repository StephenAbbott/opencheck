import { describe, expect, it } from "vitest";

import {
  dataSourceWords,
  formatCount,
  formatUsdMillion,
  nrgiAndOtherPaymentsNote,
  nrgiTile,
  yearSpan,
  type NrgiNocBundle,
  type NrgiYear,
} from "./nrgiNoc";

const year = (y: string, figures: NrgiYear["figures"] = {}): NrgiYear => ({
  year: y,
  figures,
  answers: {},
  data_source: "Company Reporting",
  converted: true,
  documents: [],
});

function bundle(years: NrgiYear[]): NrgiNocBundle {
  return {
    lei: "OW6OFBNCKXC4US5C7523",
    gleif_legal_name: "EQUINOR ASA",
    latest_year: years[0]?.year ?? null,
    companies: [
      {
        name: "Equinor", nrgi_id: "Statoil", country: "Norway", country_iso3: "NOR", region: "Western Europe",
        production_level: "", production_group: "", years,
        match: { method: "reviewed", basis: "checked by hand", gleif_name: "EQUINOR ASA", note: "" },
      },
    ],
  };
}

describe("nrgi values", () => {
  it("formats USD millions compactly", () => {
    expect(formatUsdMillion(27904.26)).toBe("US$27.9bn");
    expect(formatUsdMillion(312.44)).toBe("US$312.4m");
    expect(formatUsdMillion(0.5)).toBe("US$500k");
    expect(formatUsdMillion(-53721)).toBe("−US$53.7bn");
  });

  it("formats counts compactly", () => {
    expect(formatCount(5_571_000_000)).toBe("5.57bn");
    expect(formatCount(1_943_000)).toBe("1.94m");
    expect(formatCount(25_155)).toBe("25,155");
  });

  it("spans the years covered", () => {
    expect(yearSpan([year("2024"), year("2012")])).toBe("2012–2024");
    expect(yearSpan([year("2018")])).toBe("2018");
  });

  it("names NRGI's data sources in words", () => {
    expect(dataSourceWords("EITI")).toBe("the country's EITI report");
    expect(dataSourceWords("None")).toBeNull();
  });

  it("tiles transfers first, then revenue, then the years", () => {
    expect(nrgiTile(bundle([year("2024", { transfers_total: 27904.26, total_revenue: 1 })]))).toEqual({
      stat: "US$27.9bn", unit: "to government", sub: "2024 · as NRGI publishes it",
    });
    expect(nrgiTile(bundle([year("2024", { total_revenue: 42864 })])).unit).toBe("revenue");
    expect(nrgiTile(bundle([year("2024", { employees: 3 }), year("2020")])).stat).toBe("2020–2024");
  });

  it("notes NRGI beside EITI or ESTMA only", () => {
    expect(nrgiAndOtherPaymentsNote(["nrgi_noc"])).toBeNull();
    expect(nrgiAndOtherPaymentsNote(["eiti"])).toBeNull();
    const note = nrgiAndOtherPaymentsNote(["nrgi_noc", "estma"]) ?? "";
    expect(note).toMatch(/not added/);
    expect(note).not.toMatch(/\b(owned|owner|owners|ownership)\b/i);
  });
});
