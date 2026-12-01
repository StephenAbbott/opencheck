import { describe, expect, it } from "vitest";
import {
  NO_LEI_SENTENCE,
  isRegisterSubject,
  modeForRegisterSubject,
  normaliseSubjectRef,
  parseRegisterSubject,
  registerCheckRef,
  registerSubjectLabel,
  registerSubjectRef,
  savedSubjectRef,
  setSubjectParams,
  subjectFromSearch,
  subjectParams,
} from "./registerSubject";

describe("register subject references", () => {
  it("builds and reads SCHEME:id, and never mistakes an LEI for one", () => {
    expect(registerSubjectRef(" gb-coh ", " OC346224 ")).toBe("GB-COH:OC346224");
    expect(parseRegisterSubject("GB-COH:OC346224")).toEqual({ scheme: "GB-COH", id: "OC346224" });
    expect(parseRegisterSubject("213800LH1BZH3DI6G760")).toBeNull();
    expect(parseRegisterSubject(":x")).toBeNull();
    expect(isRegisterSubject("US-DC:L00005029230")).toBe(true);
    expect(isRegisterSubject(null)).toBe(false);
  });

  it("keeps a number's own case and upper-cases an LEI", () => {
    expect(normaliseSubjectRef("gb-coh:oc346224")).toBe("GB-COH:oc346224");
    expect(normaliseSubjectRef(" 213800lh1bzh3di6g760 ")).toBe("213800LH1BZH3DI6G760");
  });

  it("names the subject in query parameters and addresses one way", () => {
    expect(subjectParams("GB-COH:OC346224")).toEqual({ scheme: "GB-COH", id: "OC346224" });
    expect(subjectParams("213800LH1BZH3DI6G760")).toEqual({ lei: "213800LH1BZH3DI6G760" });
    expect(subjectFromSearch("?scheme=gb-coh&id=OC346224&mode=full")).toBe("GB-COH:OC346224");
    expect(subjectFromSearch("?lei=213800lh1bzh3di6g760")).toBe("213800LH1BZH3DI6G760");
    expect(subjectFromSearch("?scheme=GB-COH")).toBeNull();
    const url = new URL("https://opencheck.world/?lei=213800LH1BZH3DI6G760&mode=full");
    setSubjectParams(url, "GB-COH:OC346224");
    expect(url.searchParams.get("lei")).toBeNull();
    expect(url.search).toBe("?mode=full&scheme=GB-COH&id=OC346224");
    setSubjectParams(url, "213800LH1BZH3DI6G760");
    expect(url.searchParams.get("scheme")).toBeNull();
    expect(url.searchParams.get("lei")).toBe("213800LH1BZH3DI6G760");
  });

  it("offers QuickCheck, FullCheck and BackgroundCheck only", () => {
    expect(["quick", "full", "background"].every((m) => modeForRegisterSubject(m as never))).toBe(true);
    expect(modeForRegisterSubject("subsidiaries")).toBe(false);
    expect(modeForRegisterSubject("history")).toBe(false);
    expect(modeForRegisterSubject("esg")).toBe(false);
  });

  it("says what is left out, and reads a saved report's subject", () => {
    expect(NO_LEI_SENTENCE).toContain("watchlist, the share card and the AI summary");
    expect(registerSubjectLabel({ scheme: "GB-COH", id: "OC346224" })).toBe("GB-COH OC346224");
    expect(savedSubjectRef({ lei: null, scheme: "GB-COH", id: "OC346224" })).toBe("GB-COH:OC346224");
    expect(savedSubjectRef({ lei: "213800LH1BZH3DI6G760" })).toBe("213800LH1BZH3DI6G760");
  });

  it("checks a national number on the country's register, except where it cannot", () => {
    expect(registerCheckRef("gb", "OC346224")).toBe("REG-GB:OC346224");
    expect(registerCheckRef("CA", "1709920-7")).toBeNull();
    expect(registerCheckRef("NL", "12345678")).toBeNull();
    expect(registerCheckRef("GB", "  ")).toBeNull();
  });
});
