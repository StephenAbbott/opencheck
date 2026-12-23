/**
 * The data-handling note on the AI summary (ACRA responsible-AI ticket).
 * Pinned: one line saying what is sent is on the page, and the full note is
 * beside it, before "Generate summary" is pressed; the note links
 * Anthropic's own pages, and the line is not shown on a saved report (nothing is sent).
 */
import { describe, expect, it } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";

import { NarrativePanel } from "./NarrativePanel";
import { AI_DATA_NOTE_BEFORE, AI_DATA_NOTE_SHORT, ANTHROPIC_RETENTION_URL, ANTHROPIC_TERMS_URL } from "../../lib/aiDataNote";

const LEI = "254900RT9QQBQZVH8O89";

describe("NarrativePanel data note", () => {
  it("says what is sent before the button is pressed, with Anthropic's pages linked", () => {
    render(<NarrativePanel lei={LEI} />);
    expect(screen.getByRole("button", { name: "Generate summary" })).toBeInTheDocument();
    expect(screen.getByText(AI_DATA_NOTE_SHORT)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "What is sent and kept" }));
    expect(screen.getByText(AI_DATA_NOTE_BEFORE, { exact: false })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Anthropic’s data retention" })).toHaveAttribute(
      "href",
      ANTHROPIC_RETENTION_URL,
    );
    expect(screen.getByRole("link", { name: "commercial terms" })).toHaveAttribute("href", ANTHROPIC_TERMS_URL);
  });

  it("is not shown on a saved report with no summary, where nothing is sent", () => {
    render(<NarrativePanel lei={LEI} saved={{ narrative: null, dispositions: null }} />);
    expect(screen.queryByText(AI_DATA_NOTE_SHORT)).toBeNull();
    expect(screen.queryByRole("button", { name: "What is sent and kept" })).toBeNull();
  });
});
