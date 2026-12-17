import { describe, expect, it } from "vitest";

import {
  AI_DATA_NOTE_AFTER,
  AI_DATA_NOTE_BEFORE,
  AI_DATA_NOTE_TERMS,
  ANTHROPIC_RETENTION_URL,
  ANTHROPIC_TERMS_URL,
} from "./aiDataNote";

describe("the AI summary data note", () => {
  it("says what is sent and to whom, before and after", () => {
    for (const s of [AI_DATA_NOTE_BEFORE, AI_DATA_NOTE_AFTER]) {
      expect(s).toContain("names of any officers and owners");
      expect(s).toContain("Anthropic’s API");
    }
  });

  it("states the sourced retention and training terms, and no more", () => {
    expect(AI_DATA_NOTE_TERMS).toContain("within 30 days");
    expect(AI_DATA_NOTE_TERMS).toContain("flagged");
    expect(AI_DATA_NOTE_TERMS).toContain("bar training");
    // Never a promise OpenCheck cannot make on Anthropic's behalf.
    expect(AI_DATA_NOTE_TERMS).not.toMatch(/never stored|not stored|guarantee/i);
  });

  it("links Anthropic's own pages", () => {
    expect(ANTHROPIC_RETENTION_URL).toMatch(/^https:\/\/privacy\.claude\.com\//);
    expect(ANTHROPIC_TERMS_URL).toBe("https://www.anthropic.com/legal/commercial-terms");
  });
});
