import { describe, expect, it } from "vitest";

import apiPageSource from "../components/ApiPage.tsx?raw";
import { API_SECTION_IDS, apiSectionFromHash } from "./apiSections";

describe("apiSectionFromHash", () => {
  it("names a known section, with or without the #", () => {
    expect(apiSectionFromHash("#mcp")).toBe("mcp");
    expect(apiSectionFromHash("quickstart")).toBe("quickstart");
  });

  it("ignores an empty, unknown or malformed fragment", () => {
    expect(apiSectionFromHash("")).toBeNull();
    expect(apiSectionFromHash("#")).toBeNull();
    expect(apiSectionFromHash("#mcp-heading")).toBeNull();
    expect(apiSectionFromHash("#%E0%A4%A")).toBeNull();
  });

  it("lists only ids the API page actually carries", () => {
    for (const id of API_SECTION_IDS) {
      expect(apiPageSource, id).toMatch(new RegExp(`id="${id}"`));
    }
  });
});
