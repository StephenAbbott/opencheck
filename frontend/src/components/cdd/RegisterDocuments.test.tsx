/**
 * The register's own documents on a source card: links only, the newest
 * three shown, the rest behind one control, and the PDF the Brreg accounts
 * line used to carry listed once, here.
 */
import { describe, expect, it } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";

import { BrregAccountsFacts, RegisterDocuments } from "./SourceBucketCard";
import type { SourceHit } from "../../lib/api";
import type { RegisterDocument } from "../../lib/registerDocuments";

const BOE = "https://www.boe.es/borme/dias/2024/03/12/pdfs/BORME-A-2024-50-28.pdf";

function doc(i: number): RegisterDocument {
  return {
    title: `BORME act ${1000 + i}: Officers appointed`,
    kind: "gazette_notice",
    date: `2024-03-${String(10 + i).padStart(2, "0")}`,
    url: `${BOE}?n=${i}`,
    access: "open",
    format: "pdf",
  };
}

function hit(documents: RegisterDocument[], total = documents.length, raw: Record<string, unknown> = {}): SourceHit {
  return {
    source_id: "borme",
    hit_id: "M-694405",
    kind: "entity",
    name: "EJEMPLO SL",
    summary: "ES M-694405",
    identifiers: {},
    is_stub: false,
    raw,
    documents,
    documents_total: total,
  } as SourceHit;
}

describe("RegisterDocuments", () => {
  it("lists three, then the rest on request, each opening in a new tab", () => {
    render(<RegisterDocuments hit={hit([doc(5), doc(4), doc(3), doc(2), doc(1)], 12)} />);
    expect(screen.getAllByRole("link")).toHaveLength(3);
    expect(screen.getByText(/15 Mar 2024/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /\+2 more documents/ }));
    const links = screen.getAllByRole("link");
    expect(links).toHaveLength(5);
    expect(links[0].getAttribute("target")).toBe("_blank");
    expect(screen.getByText(/OpenCheck has not read them\. The 5 most recent of 12 documents\./)).toBeTruthy();
  });

  it("renders nothing without documents", () => {
    const { container } = render(<RegisterDocuments hit={hit([])} />);
    expect(container.textContent).toBe("");
  });

  it("takes the Brreg PDF off the accounts line when the list carries it", () => {
    const pdf = "https://data.brreg.no/regnskapsregisteret/regnskap/aarsregnskap/kopi/929403185/2025";
    const brreg = {
      ...hit([{ title: "Annual accounts 2025 (årsregnskap)", kind: "accounts", url: pdf, format: "pdf" }]),
      source_id: "brreg",
      raw: { accounts: { status: "filed", year: 2025, currency: "NOK", pdf_url: pdf } },
    } as SourceHit;
    render(<BrregAccountsFacts hit={brreg} />);
    expect(screen.queryAllByRole("link")).toHaveLength(0);
  });
});
