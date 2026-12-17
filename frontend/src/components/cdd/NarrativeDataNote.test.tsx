/**
 * The data-handling note on the AI summary (ACRA responsible-AI ticket).
 * Pinned: it is on the page before "Generate summary" is pressed, links
 * Anthropic's own pages, and is not shown on a saved report (nothing is sent).
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";

import { NarrativePanel } from "./NarrativePanel";
import { AI_DATA_NOTE_BEFORE, ANTHROPIC_RETENTION_URL, ANTHROPIC_TERMS_URL } from "../../lib/aiDataNote";

const LEI = "254900RT9QQBQZVH8O89";

describe("NarrativePanel data note", () => {
  it("says what is sent before the button is pressed, with Anthropic's pages linked", () => {
    render(<NarrativePanel lei={LEI} />);
    expect(screen.getByRole("button", { name: "Generate summary" })).toBeInTheDocument();
    expect(screen.getByText(AI_DATA_NOTE_BEFORE, { exact: false })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Anthropic’s data retention" })).toHaveAttribute(
      "href",
      ANTHROPIC_RETENTION_URL,
    );
    expect(screen.getByRole("link", { name: "commercial terms" })).toHaveAttribute("href", ANTHROPIC_TERMS_URL);
  });

  it("is not shown on a saved report with no summary, where nothing is sent", () => {
    render(<NarrativePanel lei={LEI} saved={{ narrative: null, dispositions: null }} />);
    expect(screen.queryByText(AI_DATA_NOTE_BEFORE, { exact: false })).toBeNull();
  });
});
