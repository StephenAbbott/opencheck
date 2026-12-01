import { describe, expect, it } from "vitest";
import type { SourceHit } from "./api";
import { CCEW_DIRECTORS_NOTE, ccewDirectorsNoteApplies } from "./charityCard";

const hit = (raw: Record<string, unknown>, is_stub = false): SourceHit => ({
  source_id: "ccew",
  hit_id: "1089464",
  kind: "entity",
  name: "CANCER RESEARCH UK",
  summary: "GB-CHC 1089464",
  identifiers: {},
  raw,
  is_stub,
});

describe("the charitable-company note on the Charity Commission card", () => {
  it("shows for a registered charity with a company number", () => {
    expect(ccewDirectorsNoteApplies("ccew", [hit({ company_no: "04325234", status: "Registered" })])).toBe(true);
  });
  it("does not show for a trust, a removed charity or another source", () => {
    expect(ccewDirectorsNoteApplies("ccew", [hit({ status: "Registered" })])).toBe(false);
    expect(ccewDirectorsNoteApplies("ccew", [hit({ company_no: "04325234", status: "Removed" })])).toBe(false);
    expect(ccewDirectorsNoteApplies("companies_house", [hit({ company_no: "04325234", status: "Registered" })])).toBe(false);
  });
  it("says two people, never one", () => {
    expect(CCEW_DIRECTORS_NOTE).toContain("two people");
  });
});
