import { describe, expect, it } from "vitest";

import type { FieldSource } from "./api";
import { DEFAULT_PLACE, hasLicenceCondition, initialPlace, placeOptions, sourceNotes } from "./fieldSources";

const source = (over: Partial<FieldSource> = {}): FieldSource => ({
  source_id: "brreg",
  name: "Brønnøysund Register Centre",
  tiers: ["live"],
  tier_words: "read live",
  licence: "NLOD-2.0",
  commercial_use: "yes",
  share_alike: false,
  requires_api_key: false,
  derived_from: [],
  ...over,
});

describe("placeOptions", () => {
  it("orders countries by name and puts each state under its country", () => {
    const opts = placeOptions(["US", "NO", "US-NY", "US-CT", "GB"], {
      US: "United States",
      NO: "Norway",
      GB: "United Kingdom",
      "US-NY": "New York, United States",
      "US-CT": "Connecticut, United States",
    });
    expect(opts.map((o) => o.code)).toEqual(["NO", "GB", "US", "US-CT", "US-NY"]);
    expect(opts[0].label).toBe("Norway (NO)");
    expect(opts[4].label).toBe(" New York (US-NY)");
  });

  it("keeps a state whose country has no table, and falls back to the code", () => {
    const opts = placeOptions(["US-DC"], {});
    expect(opts).toEqual([{ code: "US-DC", label: "US-DC (US-DC)" }]);
  });
});

describe("sourceNotes", () => {
  it("says nothing for an open, keyless register", () => {
    expect(sourceNotes(source())).toEqual([]);
    expect(hasLicenceCondition(source())).toBe(false);
  });

  it("names every condition in the generated page's order", () => {
    const s = source({
      commercial_use: "no",
      share_alike: true,
      requires_api_key: true,
      derived_from: ["companies_house"],
    });
    expect(sourceNotes(s)).toEqual([
      "non-commercial",
      "share-alike",
      "needs an API key",
      "republishes registers",
    ]);
    expect(hasLicenceCondition(s)).toBe(true);
    expect(sourceNotes(source({ commercial_use: "conditional" }))).toEqual([
      "commercial use on conditions",
    ]);
  });
});

describe("initialPlace", () => {
  it("opens on the country a link names, and on the default otherwise", () => {
    expect(initialPlace("?country=gb")).toBe("GB");
    expect(initialPlace("?country=US-NY")).toBe("US-NY");
    expect(initialPlace("")).toBe(DEFAULT_PLACE);
    expect(initialPlace("?country=<b>")).toBe(DEFAULT_PLACE);
  });
});
