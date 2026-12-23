import { describe, expect, it } from "vitest";

import cases from "./nationalNumberCases.json";
import {
  COUNTRY_OPTIONS,
  RA_CODES,
  nationalIdQuery,
  raCodeFor,
  validateNationalId,
} from "./raCodes";

/**
 * The national-ID reverse lookup fails closed: a query scoped to the wrong
 * registration authority returns an empty result set, which is exactly what a
 * company that does not exist returns. Nothing about a wrong RA code is
 * visible from the outside, so the only defence is pinning it.
 *
 * backend/tests/test_ra_codes.py parses this module and asserts the codes and
 * sub-registry rules match the backend's. These tests cover what a parse
 * cannot: that the lookup logic itself behaves.
 */

describe("raCodeFor", () => {
  it("returns the country's authority when the number says nothing more", () => {
    expect(raCodeFor("GB", "00102498")).toBe("RA000585");
    expect(raCodeFor("NL", "34362985")).toBe("RA000463");
  });

  it("routes Scottish company numbers to Scotland's authority", () => {
    // Until Phase 141 these were scoped to RA000585, England & Wales — the one
    // registry a Scottish company is guaranteed not to be in.
    for (const n of ["SC651281", "SO301234", "SF001234"]) {
      expect(raCodeFor("GB", n)).toBe("RA000587");
    }
  });

  it("routes Northern Irish company numbers to Northern Ireland's authority", () => {
    for (const n of ["NI012345", "NC001234", "R0001234"]) {
      expect(raCodeFor("GB", n)).toBe("RA000586");
    }
  });

  it("never returns the Pensions Regulator's code", () => {
    // RA000591 is The Pensions Regulator, not a company registry. It sat in
    // the backend helper as Northern Ireland's code for months.
    const numbers = ["NI012345", "NC001234", "R0001234", "SC651281", "00102498"];
    for (const n of numbers) expect(raCodeFor("GB", n)).not.toBe("RA000591");
  });

  it("ignores case and surrounding whitespace", () => {
    expect(raCodeFor("GB", "  sc651281 ")).toBe("RA000587");
    expect(raCodeFor("GB", "ni012345")).toBe("RA000586");
  });

  it("falls back to the country default without a number", () => {
    expect(raCodeFor("GB")).toBe("RA000585");
    expect(raCodeFor("GB", "   ")).toBe("RA000585");
  });

  it("scopes nothing for a country it does not know", () => {
    // An unscoped GLEIF query is a wider search; a wrongly scoped one finds
    // nothing at all. Guessing is the worse failure.
    expect(raCodeFor("ZZ", "12345")).toBe("");
    expect(raCodeFor("", "12345")).toBe("");
  });
});

describe("COUNTRY_OPTIONS", () => {
  it("offers every country that has an entry", () => {
    // The hand-listed version silently omitted New Zealand: a correct code, a
    // working backend mapping, and no way to pick it.
    expect(COUNTRY_OPTIONS.map((o) => o.code).sort()).toEqual(
      Object.keys(RA_CODES).sort(),
    );
  });

  it("is sorted by country name", () => {
    const names = COUNTRY_OPTIONS.map((o) => o.entry.countryName);
    expect(names).toEqual([...names].sort((a, b) => a.localeCompare(b, "en")));
  });

  it("carries a real entry for every option", () => {
    for (const { code, entry } of COUNTRY_OPTIONS) {
      expect(entry, `${code} has no entry`).toBeTruthy();
      expect(entry.raCode).toMatch(/^RA\d{6}$/);
      expect(entry.idLabel.length).toBeGreaterThan(0);
    }
  });
});

describe("sub-registry declarations", () => {
  it("declares codes distinct from the country default", () => {
    // A sub-registry that repeats the default is a no-op rule, which reads as
    // coverage without being any.
    for (const [code, entry] of Object.entries(RA_CODES)) {
      for (const rule of entry.subRegistries ?? []) {
        expect(rule.raCode, `${code} sub-registry repeats the default`).not.toBe(
          entry.raCode,
        );
        expect(rule.prefixes.length).toBeGreaterThan(0);
        expect(rule.label.length).toBeGreaterThan(0);
      }
    }
  });

  it("does not let two rules claim the same prefix", () => {
    for (const [code, entry] of Object.entries(RA_CODES)) {
      const seen = new Set<string>();
      for (const rule of entry.subRegistries ?? []) {
        for (const prefix of rule.prefixes) {
          expect(seen.has(prefix), `${code} claims ${prefix} twice`).toBe(false);
          seen.add(prefix);
        }
      }
    }
  });
});

describe("validateNationalId", () => {
  it("accepts the prefixed forms its own hint invites", () => {
    // The GB format hint names OC, SC and NI explicitly; a validator that
    // warned on them would contradict the field's own instructions.
    for (const n of ["SC651281", "NI012345", "OC301234", "00102498"]) {
      expect(validateNationalId("GB", n)).toBe(true);
    }
  });

  it("does not warn about a number missing only its leading zeros", () => {
    expect(validateNationalId("GB", "102498")).toBe(true);
    expect(validateNationalId("GB", "sc 45551")).toBe(true);
    expect(validateNationalId("GB", "123456789")).toBe(false);
  });

  it("stays advisory for empty input and unknown countries", () => {
    expect(validateNationalId("GB", "")).toBe(true);
    expect(validateNationalId("ZZ", "whatever")).toBe(true);
  });

  it("accepts a Belgian enterprise number with or without its dots", () => {
    // GLEIF files the number dotted (0202.239.951) and the resolver searches
    // both spellings; until 30 Oct 2026 the field asked for ten digits, the
    // one spelling GLEIF never matched.
    expect(validateNationalId("BE", "0202.239.951")).toBe(true);
    expect(validateNationalId("BE", "0202239951")).toBe(true);
  });

  it("accepts a ΓΕΜΗ number in both the padded and unpadded forms", () => {
    // GLEIF stores some zero-padded to 12 and some not, and the ΓΕΜΗ API
    // accepts either, so neither may be rejected here.
    expect(validateNationalId("GR", "160228803000")).toBe(true);
    expect(validateNationalId("GR", "003324001000")).toBe(true);
  });
});

describe("nationalIdQuery", () => {
  // Phase 265: France files the same SIREN under Sirene (RA000189), Infogreffe
  // (RA000192) and — from GLEIF's RA list v1.9 — the RNE (RA001129), plain or
  // grouped in threes. The picker scoped to RA000189 alone and sent the number
  // as typed, so TotalEnergies SE (RA000192, "542 051 180") was unreachable.
  const FRENCH = ["RA000189", "RA000192", "RA001129"];

  it("searches every French authority in both spellings", () => {
    expect(nationalIdQuery("RA000189", "542051180")).toEqual({
      values: ["542051180", "542 051 180"],
      raCodes: FRENCH,
    });
  });

  it("widens from any French authority, and reads a spaced SIREN", () => {
    for (const code of FRENCH) {
      expect(nationalIdQuery(code, " 542 051 180 ")).toEqual({
        values: ["542051180", "542 051 180"],
        raCodes: FRENCH,
      });
    }
  });

  it("zero-pads a SIREN as the backend does", () => {
    expect(nationalIdQuery("RA000189", "86280393").values).toEqual([
      "086280393",
      "086 280 393",
    ]);
  });

  it("sends a non-SIREN as typed rather than inventing a spelling", () => {
    expect(nationalIdQuery("RA000189", "RCS Nanterre").values).toEqual([
      "RCS Nanterre",
    ]);
  });

  it("searches every Peruvian authority for a RUC", () => {
    const PERUVIAN = ["RA000482", "RA000689", "RA000979", "RA000980"];
    for (const code of PERUVIAN) {
      expect(nationalIdQuery(code, "20100047218")).toEqual({
        values: ["20100047218"],
        raCodes: PERUVIAN,
      });
    }
  });

  it("searches every Argentine authority in both CUIT spellings", () => {
    const ARGENTINE = ["RA000009", "RA000010", "RA000800"];
    for (const code of ARGENTINE) {
      expect(nationalIdQuery(code, "33-67913936-9")).toEqual({
        values: ["33679139369", "33-67913936-9"],
        raCodes: ARGENTINE,
      });
    }
    expect(nationalIdQuery("RA000010", "1917865").values).toEqual(["1917865"]);
  });

  it("searches both Japanese authorities in every corporate-number spelling", () => {
    for (const value of ["2021001021865", "0210-01-021865", "021001021865", "０２１０－０１－０２１８６５"]) {
      expect(nationalIdQuery("RA000412", value)).toEqual({
        values: ["2021001021865", "0210-01-021865", "021001021865"],
        raCodes: ["RA000412", "RA001075"],
      });
    }
    expect(nationalIdQuery("RA001075", "1021001021865").values).toEqual(["1021001021865"]);
  });

  // The same cases run against the backend (test_national_numbers.py).
  it.each(cases)("searches $country $typed as GLEIF files it", ({ country, typed, values }) => {
    expect(nationalIdQuery(raCodeFor(country, typed), typed).values).toEqual(values);
  });

  it("scopes a Scottish number to Scotland only", () => {
    expect(nationalIdQuery("RA000587", " SC651281 ")).toEqual({
      values: ["SC651281"],
      raCodes: ["RA000587"],
    });
    expect(nationalIdQuery("", "12345")).toEqual({
      values: ["12345"],
      raCodes: [],
    });
  });
});
