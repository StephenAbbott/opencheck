import { describe, expect, it } from "vitest";

import type { RiskSignal } from "./api";
import { sanctionListing } from "./sanctionListing";

const listed = (summary: string, evidence: Record<string, unknown>) => ({ code: "SANCTIONED", summary, evidence }) as RiskSignal;
const EVIDENCE = {
  designation_dates: [
    { authority: "Office of Foreign Assets Control", listing_date: "2018-11-05", modified_at: "2025-03-28" },
    { authority: "Council of the European Union", listing_date: "2025-09-29", modified_at: "2025-12-12" },
  ],
  undated_listings: [{ authority: "Principauté de Monaco" }],
};

describe("sanctionListing", () => {
  it("turns the dates the backend wrote as sentences into rows, and says each once", () => {
    const { text, rows } = sanctionListing(listed(
      "OpenSanctions lists its record of X as sanctioned. First listed on 5 Nov 2018 (Office of Foreign Assets Control). " +
      "The source last changed its record on 12 Dec 2025 (Council of the European Union). " +
      "2 of 3 listings are dated, and their dates are in the evidence; 1 carries no date at the source.",
      EVIDENCE,
    ));
    expect(text).toBe("OpenSanctions lists its record of X as sanctioned.");
    expect(rows).toEqual([
      { label: "First listed", value: "5 Nov 2018 (Office of Foreign Assets Control)" },
      { label: "Last changed", value: "12 Dec 2025 (Council of the European Union)" },
      { label: "Listings", value: "3, of which 2 have a date" },
    ]);
  });

  it("keeps any sentence it does not recognise word for word", () => {
    const reworded = "X is sanctioned. It was first listed on 5 November 2018.";
    expect(sanctionListing(listed(reworded, EVIDENCE)).text).toBe(reworded);
  });

  it("leaves a signal with no listings alone", () => {
    expect(sanctionListing(listed("Debarred.", {}))).toEqual({ text: "Debarred.", rows: [] });
  });
});
