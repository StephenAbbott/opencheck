/**
 * GLEIF data quality checks: what the chip says, in which tone, and that the
 * not-the-company sentence is always there.
 */
import { describe, expect, it } from "vitest";

import type { GleifDataQuality, SubjectProfile } from "./api";
import {
  GLEIF_DQ_HEADING,
  GLEIF_DQ_NOT_ENTITY,
  gleifDataQualityFromProfile,
  gleifDataQualityView,
} from "./gleifDataQuality";

const WORLDPAY: GleifDataQuality = {
  conformity_flag: "NON_CONFORMING",
  corroboration_level: "FULLY_CORROBORATED",
  registration_status: "ISSUED",
  source_id: "gleif",
  tone: "warn",
  chip: "Does not meet GLEIF policy · fully corroborated",
  sentences: [
    "GLEIF's conformity flag reads non-conforming: the record does not meet GLEIF's policy on renewal, on reporting its parents, or both.",
    "The LEI issuer checked the record's reference data against an authoritative source, such as the company register.",
    GLEIF_DQ_NOT_ENTITY,
  ],
};

describe("gleifDataQualityView", () => {
  it("keeps the server's words and tone", () => {
    const view = gleifDataQualityView(WORLDPAY);
    expect(view?.tone).toBe("warn");
    expect(view?.chip).toBe(WORLDPAY.chip);
    expect(view?.sentences).toEqual(WORLDPAY.sentences);
  });

  it("never carries the risk tone", () => {
    const view = gleifDataQualityView({ ...WORLDPAY, tone: "risk" });
    expect(view?.tone).toBe("neutral");
  });

  it("always ends on the not-the-company sentence", () => {
    const view = gleifDataQualityView({ ...WORLDPAY, sentences: [] });
    expect(view?.sentences).toEqual([GLEIF_DQ_NOT_ENTITY]);
  });

  it("shows nothing for a run without the payload", () => {
    expect(gleifDataQualityView(null)).toBeNull();
    expect(gleifDataQualityView(undefined)).toBeNull();
    expect(gleifDataQualityView({ ...WORLDPAY, chip: null })).toBeNull();
    expect(gleifDataQualityFromProfile(null)).toBeNull();
    expect(
      gleifDataQualityFromProfile({ lei_registration: { status: "ISSUED" } } as unknown as SubjectProfile),
    ).toBeNull();
  });

  it("is labelled as GLEIF data quality checks", () => {
    expect(GLEIF_DQ_HEADING).toBe("GLEIF data quality checks");
  });
});
