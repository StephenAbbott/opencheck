import { describe, expect, it } from "vitest";

import type { CountryRow } from "./api";
import { changeNote, checkedLabel, countryFilters, countryKey, submitDetailsUrl, visibleCountries } from "./countries";

const row = (code: string, name: string, over: Partial<CountryRow> = {}): CountryRow => ({
  code,
  name,
  slug: name.toLowerCase(),
  recorded: true,
  group: "authorities",
  who: "Authorities and obliged entities only",
  reads: "Officers",
  last_checked: "2026-10-21",
  next_change: null,
  ...over,
});

const ROWS = [
  row("CW", "Curaçao", { recorded: false, group: "not_recorded", last_checked: null }),
  row("CY", "Cyprus"),
  row("GB", "United Kingdom", { group: "anyone" }),
  row("MA", "Morocco", { group: "anyone", last_checked: null }),
  row("RU", "Russia", { recorded: false, group: "not_recorded", last_checked: null }),
  row("US", "United States"),
];
const codes = (rows: CountryRow[]) => rows.map((r) => r.code);

describe("the Knowability list", () => {
  it("counts each filter and drops one with nothing in it", () => {
    expect(countryFilters(ROWS).map((f) => [f.id, f.count])).toEqual([
      ["all", 4],
      ["anyone", 2],
      ["authorities", 2],
      ["not_recorded", 2],
    ]);
  });

  it("shows recorded countries first and the rest on request", () => {
    expect(codes(visibleCountries(ROWS, "all", ""))).toEqual(["CY", "GB", "MA", "US"]);
    expect(codes(visibleCountries(ROWS, "not_recorded", ""))).toEqual(["CW", "RU"]);
  });

  it("finds a country not recorded yet, without its accents", () => {
    expect(codes(visibleCountries(ROWS, "all", "curacao"))).toEqual(["CW"]);
    expect(codes(visibleCountries(ROWS, "anyone", "curacao"))).toEqual([]);
  });

  it("puts a two-letter code before names that contain it", () => {
    expect(codes(visibleCountries(ROWS, "all", "us"))).toEqual(["US", "CY", "RU"]);
  });

  it("dates a checked row, marks a draft, and says nothing of an unrecorded one", () => {
    expect(checkedLabel(ROWS[1])).toBe("21 Oct 2026");
    expect(checkedLabel(ROWS[3])).toBe("Draft");
    expect(checkedLabel(ROWS[0])).toBe("");
    expect(changeNote(row("SE", "Sweden", { next_change: "2027-07-10" }))).toBe(
      "A change is announced for 10 July 2027.",
    );
    expect(changeNote(ROWS[1])).toBeNull();
  });

  it("opens the GitHub form with the country filled in", () => {
    const url = new URL(submitDetailsUrl("Côte d'Ivoire"));
    expect(url.searchParams.get("template")).toBe("country-details.yml");
    expect(url.searchParams.get("country")).toBe("Côte d'Ivoire");
    expect(new URL(submitDetailsUrl()).searchParams.has("country")).toBe(false);
  });

  it("reads the country from the address", () => {
    expect(countryKey("/knowability")).toBeNull();
    expect(countryKey("/knowability/")).toBeNull();
    expect(countryKey("/knowability/cyprus/")).toBe("cyprus");
  });
});
