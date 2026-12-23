/**
 * What a source card says in view and what waits in its note, and the check
 * that keeps it so: a new source's explanation may not be a loose paragraph.
 */
import ts from "typescript";
import { describe, expect, it } from "vitest";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import type { SourceHit } from "../../lib/api";
import { SourceBucketCard } from "./SourceBucketCard";
import archiveMatches from "./OpenAlephArchiveMatches.tsx?raw";
import sourceCard from "./SourceBucketCard.tsx?raw";

const award = {
  ocid: "ocds-h6vhtk-1",
  award_id: "1",
  title: "Catering",
  buyer: "MoD",
  url: "https://www.find-tender.service.gov.uk/Notice/1",
  date: "2026-01-02",
  date_basis: "awarded",
};

function hit(over: Partial<SourceHit> = {}): SourceHit {
  return {
    source_id: "find_tender_uk",
    hit_id: "00051491",
    kind: "entity",
    name: "NESTLE UK LTD.",
    summary: "GB-COH 00051491",
    finding: "2 UK public contract awards from 1 buyer.",
    identifiers: {},
    is_stub: false,
    raw: { records: [award], supplier: { awards: 2 } },
    ...over,
  } as SourceHit;
}

const INFO = { description: "The UK government's notice service.", license: "OGL-3.0", attribution: "Crown copyright." };

function card(hits: SourceHit[], subjectName = "Nestle UK Ltd") {
  return render(
    <SourceBucketCard
      bucket={{ sourceId: hits[0].source_id, sourceName: "Find a Tender (UK public procurement)", hits }}
      riskByHit={{}}
      info={INFO}
      subjectName={subjectName}
    />,
  );
}

describe("SourceBucketCard notes", () => {
  it("shows the finding, the list and the limit, and keeps the rest in the note", async () => {
    card([hit()]);
    expect(screen.getByText(/2 UK public contract awards/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /Catering/ })).toBeInTheDocument();
    expect(screen.getByText("Awards before Feb 2025 are under-counted.")).toBeInTheDocument();
    for (const hidden of [/Procurement Act/, /GB-COH 00051491/, /Crown copyright/]) {
      expect(screen.queryByText(hidden)).toBeNull();
    }

    await userEvent.click(screen.getByRole("button", { name: /About this source/ }));
    const box = screen.getByRole("region");
    expect([...box.querySelectorAll("dt")].map((dt) => dt.textContent)).toEqual([
      "What it is",
      "The record",
      "What is listed",
      "Matched on",
      "What it leaves out",
      "Values",
      "Reuse",
    ]);
    expect(within(box).getByText(/OGL-3.0. Crown copyright/)).toBeInTheDocument();
  });

  it("leaves out the name only when it is the report's own and the card has one row", () => {
    const { unmount } = card([hit()]);
    expect(screen.queryByText("NESTLE UK LTD.")).toBeNull();
    unmount();
    const other = card([hit()], "Nestlé S.A.");
    expect(screen.getByText("NESTLE UK LTD.")).toBeInTheDocument();
    other.unmount();
    card([hit(), hit({ hit_id: "2", summary: "GB-COH 2" })]);
    expect(screen.getAllByText("NESTLE UK LTD.")).toHaveLength(2);
    expect(screen.getByText("GB-COH 2")).toBeInTheDocument();
  });

  it("offers the record at source as a next step, unless the list links its own", () => {
    const { unmount } = card([hit()]);
    expect(screen.queryByRole("link", { name: /^Open at/ })).toBeNull();
    unmount();
    card([hit({ source_id: "wikidata", raw: { qid: "Q1" } })]);
    expect(screen.getByRole("link", { name: /^Open at Find a Tender/ })).toHaveAttribute(
      "href",
      "https://www.wikidata.org/wiki/Q1",
    );
  });
});

/**
 * The guard. Every run of words this long inside a source card's markup has to
 * be in a `NoteRow`; what is open on request (the Data drawer) and a failure
 * are not explanations. `RowList` has no `footnote` prop for the same reason.
 * If this fails: put the text in a `NoteRow`, and a limit the finding needs in
 * `lib/sourceNotes.ts`, in a few words.
 */
const LONGEST_LOOSE_TEXT = 70;
const NOT_NOTES = new Set(["DeepenBlock", "BODSStatementCards"]);

function looseText(source: string): string[] {
  const file = ts.createSourceFile("card.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
  const found: string[] = [];
  const visit = (node: ts.Node) => {
    if (ts.isFunctionDeclaration(node) && node.name && NOT_NOTES.has(node.name.text)) return;
    if (ts.isJsxElement(node)) {
      const tag = node.openingElement.tagName.getText();
      const alert = node.openingElement.attributes.getText().includes('role="alert"');
      if (tag === "NoteRow" || alert) return;
      const words = node.children
        .map((c) =>
          ts.isJsxText(c)
            ? c.text
            : ts.isJsxExpression(c) && c.expression && ts.isStringLiteralLike(c.expression)
              ? c.expression.text
              : "",
        )
        .join("")
        .replace(/\s+/g, " ")
        .trim();
      if (words.length > LONGEST_LOOSE_TEXT) found.push(words);
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return found;
}

describe("no loose explanations on a source card", () => {
  it("finds one when there is one", () => {
    const long = "word ".repeat(20);
    expect(looseText(`const a = <p className="x">${long}</p>;`)).toHaveLength(1);
    expect(looseText(`const a = <NoteRow heading="x">${long}</NoteRow>;`)).toEqual([]);
  });

  it.each([
    ["SourceBucketCard", sourceCard],
    ["OpenAlephArchiveMatches", archiveMatches],
  ])("%s", (_name, source) => {
    expect(looseText(source)).toEqual([]);
  });
});
