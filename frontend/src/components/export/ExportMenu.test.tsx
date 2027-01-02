/**
 * The Export menu's "Discrepancy note" item (the discrepancy-report ticket):
 * enabled with its description when the run has a register disagreement,
 * aria-disabled with the reason when it has none, and still reachable by
 * keyboard either way — a greyed-out control that does not say why is a
 * dead end.
 */
import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";

import { ExportMenu } from "./ExportMenu";
import {
  RECORDS_BUSY,
  RECORDS_DESCRIPTION,
  RECORDS_LABEL,
  RECORDS_UNAVAILABLE,
  recordsItem,
} from "../../lib/savedReport";
import {
  DISCREPANCY_NOTE_DESCRIPTION,
  DISCREPANCY_NOTE_LABEL,
  DISCREPANCY_NOTE_UNAVAILABLE,
} from "../../lib/discrepancyNote";
import { REVIEW_PAGE_DESCRIPTION, REVIEW_PAGE_LABEL, WORKSHEET_LABEL, worksheetItem } from "../../lib/firmRecords";

function open(note: { label: string; description: string; disabled?: boolean; onSelect: () => void }) {
  render(
    <ExportMenu pdfBusy={false} mdBusy={false} onPdf={() => {}} onMarkdown={() => {}} note={note} />,
  );
  fireEvent.click(screen.getByRole("button", { name: /export/i }));
  return screen.getByRole("menuitem", { name: new RegExp(DISCREPANCY_NOTE_LABEL) });
}

describe("ExportMenu discrepancy note", () => {
  it("downloads when the run has a disagreement", () => {
    const onSelect = vi.fn();
    const item = open({ label: DISCREPANCY_NOTE_LABEL, description: DISCREPANCY_NOTE_DESCRIPTION, onSelect });
    expect(item).not.toHaveAttribute("aria-disabled");
    expect(item).toHaveTextContent(DISCREPANCY_NOTE_DESCRIPTION);
    fireEvent.click(item);
    expect(onSelect).toHaveBeenCalledTimes(1);
  });

  it("is aria-disabled with its reason when nothing qualifies, and does nothing when pressed", () => {
    const onSelect = vi.fn();
    const item = open({
      label: DISCREPANCY_NOTE_LABEL,
      description: DISCREPANCY_NOTE_UNAVAILABLE,
      disabled: true,
      onSelect,
    });
    expect(item).toHaveAttribute("aria-disabled", "true");
    expect(item).toHaveTextContent(DISCREPANCY_NOTE_UNAVAILABLE);
    fireEvent.click(item);
    expect(onSelect).not.toHaveBeenCalled();
  });

  it("sits in the Report group after the Markdown item", () => {
    open({ label: DISCREPANCY_NOTE_LABEL, description: DISCREPANCY_NOTE_DESCRIPTION, onSelect: () => {} });
    const names = screen.getAllByRole("menuitem").map((el) => el.textContent ?? "");
    const md = names.findIndex((n) => n.includes("Report as Markdown"));
    const note = names.findIndex((n) => n.includes(DISCREPANCY_NOTE_LABEL));
    expect(md).toBeGreaterThanOrEqual(0);
    expect(note).toBe(md + 1);
  });
});

describe("ExportMenu records file (the Article 77 ticket)", () => {
  function openWith(savedReportId: string | null, onSelect = vi.fn(), busy = false) {
    render(
      <ExportMenu
        pdfBusy={false}
        mdBusy={false}
        onPdf={() => {}}
        onMarkdown={() => {}}
        records={{ ...recordsItem(savedReportId, busy), onSelect }}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: /export/i }));
    return screen.getAllByRole("menuitem")[0];
  }

  it("is the first item and downloads for a saved report", () => {
    const onSelect = vi.fn();
    const item = openWith("A".repeat(22), onSelect);
    expect(item).toHaveTextContent(RECORDS_LABEL);
    expect(item).toHaveTextContent(RECORDS_DESCRIPTION);
    expect(item).not.toHaveAttribute("aria-disabled");
    fireEvent.click(item);
    expect(onSelect).toHaveBeenCalledTimes(1);
  });

  it("says to save the report first, and does nothing when pressed", () => {
    const onSelect = vi.fn();
    const item = openWith(null, onSelect);
    expect(item).toHaveAttribute("aria-disabled", "true");
    expect(item).toHaveTextContent(RECORDS_UNAVAILABLE);
    fireEvent.click(item);
    expect(onSelect).not.toHaveBeenCalled();
  });

  it("cannot be pressed twice while the file is being prepared", () => {
    const item = openWith("A".repeat(22), vi.fn(), true);
    expect(item).toHaveTextContent(RECORDS_BUSY);
    expect(item).toHaveAttribute("aria-disabled", "true");
  });

  it("keeps every item in the arrow-key order", () => {
    openWith("A".repeat(22));
    const items = screen.getAllByRole("menuitem");
    for (const el of items) {
      expect(el).toHaveFocus();
      fireEvent.keyDown(el, { key: "ArrowDown" });
    }
    expect(items[0]).toHaveFocus();
  });
});

describe("ExportMenu keep line (the Article 77 ticket)", () => {
  function openMenu(savedExpiresAt?: string) {
    render(
      <ExportMenu
        pdfBusy={false}
        mdBusy={false}
        onPdf={() => {}}
        onMarkdown={() => {}}
        savedExpiresAt={savedExpiresAt}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: /export/i }));
    return screen.getByRole("menuitem", { name: /Report as PDF/ });
  }

  it("tells the reader to keep the file, and describes both downloads with it", () => {
    const words =
      "Download and keep this file in your own records. OpenCheck deletes saved reports after 90 days unless extended.";
    expect(openMenu()).toHaveAccessibleDescription(words);
    expect(screen.getByRole("menuitem", { name: /Report as Markdown/ })).toHaveAccessibleDescription(words);
  });

  it("gives the date on a saved report", () => {
    expect(openMenu("2027-03-29T12:00:00Z")).toHaveAccessibleDescription(
      "Download and keep this file in your own records. OpenCheck deletes this saved report after 29 Mar 2027 unless it is extended.",
    );
  });
});

describe("ExportMenu items for a firm's own file (the Article 77 ticket)", () => {
  function openMenu(checked = false) {
    const onToggle = vi.fn();
    const onSelect = vi.fn();
    render(
      <ExportMenu
        pdfBusy={false}
        mdBusy={false}
        onPdf={() => {}}
        onMarkdown={() => {}}
        review={{ label: REVIEW_PAGE_LABEL, description: REVIEW_PAGE_DESCRIPTION, checked, onToggle }}
        worksheet={{ ...worksheetItem(false), onSelect }}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: /export/i }));
    return { onToggle, onSelect };
  }

  it("offers the review page as a switch that is off, and keeps the menu open", () => {
    const { onToggle } = openMenu();
    const item = screen.getByRole("menuitemcheckbox", { name: new RegExp(REVIEW_PAGE_LABEL) });
    expect(item).toHaveAttribute("aria-checked", "false");
    fireEvent.click(item);
    expect(onToggle).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("menu")).toBeInTheDocument();
  });

  it("says when the switch is on", () => {
    openMenu(true);
    expect(screen.getByRole("menuitemcheckbox")).toHaveAttribute("aria-checked", "true");
  });

  it("downloads the worksheet and closes", () => {
    const { onSelect } = openMenu();
    fireEvent.click(screen.getByRole("menuitem", { name: new RegExp(WORKSHEET_LABEL) }));
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("menu")).not.toBeInTheDocument();
  });

  it("keeps both in the arrow-key order", () => {
    openMenu();
    const items = screen.getByRole("menu").querySelectorAll<HTMLElement>("[role^=menuitem]");
    expect(items).toHaveLength(5);
    for (const el of items) {
      expect(el).toHaveFocus();
      fireEvent.keyDown(el, { key: "ArrowDown" });
    }
    expect(items[0]).toHaveFocus();
  });
});
