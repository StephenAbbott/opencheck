/** The owners side by side at the top of a report, and the way to each
 *  source's card and back (the side-by-side ticket). */
import { afterEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";

import type { SourceHit } from "../../lib/api";
import { ANSWER, COMPARISON } from "../../lib/ownershipAnswerFixture";
import { EsgPanel } from "./EsgPanel";
import { OwnershipAnswerTop } from "./OwnershipAnswerTop";

vi.mock("../../lib/viewport", async (original) => ({
  ...(await original<typeof import("../../lib/viewport")>()),
  useIsPhone: vi.fn(() => false),
}));
import { useIsPhone } from "../../lib/viewport";

afterEach(() => vi.mocked(useIsPhone).mockReturnValue(false));

const COMPARED = {
  ...ANSWER,
  comparison: COMPARISON,
  notes: [
    { source_id: "wikidata", text: "Wikidata gives 20%." },
    { source_id: null, text: "A note about the whole answer." },
  ],
};

const top = (over: Partial<Parameters<typeof OwnershipAnswerTop>[0]> = {}) => {
  const onShowSource = vi.fn();
  render(
    <OwnershipAnswerTop
      answer={COMPARED}
      riskSignals={[]}
      riskCodes={[]}
      degraded={[]}
      sourcesAnswered={10}
      sourcesApplicable={10}
      graphShape={null as never}
      onShowSignals={vi.fn()}
      onShowDegraded={vi.fn()}
      onShowSource={onShowSource}
      sourceCards={new Set(["companies_house", "wikidata"])}
      {...over}
    />,
  );
  return onShowSource;
};

describe("the owners side by side", () => {
  it("has a column for each source and a row for each owner", () => {
    top();
    const table = screen.getByRole("table", { name: "What each source says about the owners" });
    expect(within(table).getAllByRole("columnheader")).toHaveLength(3);
    expect(within(table).getByRole("columnheader", { name: /Wikidata.*no date given/ })).toBeInTheDocument();
    const alpha = within(table).getByRole("row", { name: /Alpha Bank/ });
    expect(within(alpha).getByText("50–75%")).toBeInTheDocument();
    expect(within(alpha).getByText("20%")).toBeInTheDocument();
    expect(within(within(table).getByRole("row", { name: /Beta Bank/ })).getByText("not named")).toBeInTheDocument();
  });

  it("does not repeat in a note what the source's column says", () => {
    top();
    expect(screen.queryByText("Wikidata gives 20%.")).toBeNull();
    expect(screen.getByText("A note about the whole answer.")).toBeInTheDocument();
  });

  it("takes a source's name to its card, and is plain text without one", () => {
    const onShowSource = top();
    fireEvent.click(screen.getByRole("link", { name: /^Wikidata/ }));
    expect(onShowSource).toHaveBeenCalledWith("wikidata");
    expect(screen.getByTestId("other-sources")).toHaveTextContent("OpenSanctions: names no owner.");
    expect(screen.queryByRole("link", { name: /OpenSanctions/ })).toBeNull();
  });

  it("opens both records behind figures that differ, and chooses neither", () => {
    top();
    fireEvent.click(screen.getByRole("button", { name: "Compare them" }));
    const panel = screen.getByRole("region", { name: "Alpha Bank: 50–75% and 20%" });
    expect(within(panel).getByText("Alpha Bank owns 50–75% of it.")).toBeInTheDocument();
    expect(within(panel).getByText("Alpha Bank owns 20% of it.")).toBeInTheDocument();
    expect(within(panel).getByText("since 1 Feb 2019")).toBeInTheDocument();
    expect(within(panel).getByRole("link", { name: /example.org/ })).toHaveAttribute("href", "https://www.example.org/report.pdf");
    expect(within(panel).getByText(/does not choose between them\. Matched by name/)).toBeInTheDocument();
    expect(within(panel).getAllByText("BODS statement")).toHaveLength(1);
    fireEvent.click(within(panel).getByRole("button", { name: "Close the records" }));
    expect(screen.queryByRole("region", { name: /Alpha Bank/ })).toBeNull();
  });

  it("folds the owners only another source names", () => {
    top();
    expect(screen.queryByText("Gamma Fund")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "3 more owners named only by Wikidata" }));
    expect(screen.getByText("Gamma Fund")).toBeInTheDocument();
    expect(screen.getByText("1 smaller owner is not listed here.")).toBeInTheDocument();
  });

  it("waits behind one line on a phone", () => {
    vi.mocked(useIsPhone).mockReturnValue(true);
    top();
    expect(screen.queryByRole("table")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /Wikidata differs on one figure\s*Compare/ }));
    expect(screen.getByRole("table")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Show one source/ }));
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("keeps the list when one source names owners, its name still the way to its card", () => {
    const onShowSource = top({
      answer: { ...ANSWER, comparison: { ...COMPARISON, columns: COMPARISON.columns.slice(0, 1), difference: null, summary: null } },
    });
    expect(screen.queryByRole("table")).toBeNull();
    fireEvent.click(screen.getByRole("link", { name: /UK Companies House/ }));
    expect(onShowSource).toHaveBeenCalledWith("companies_house");
  });

  it("opens the card of a source kept on the Climate & ESG tab, with the way back", () => {
    const hit = (source_id: string, hit_id: string) =>
      ({ source_id, hit_id, kind: "entity", name: `${source_id} card`, summary: "", identifiers: {}, is_stub: false, raw: {} }) as unknown as SourceHit;
    const buckets = [
      { sourceId: "climatetrace", sourceName: "Climate TRACE", hits: [hit("climatetrace", "E1")] },
      { sourceId: "wikirate", sourceName: "Wikirate", hits: [hit("wikirate", "1")] },
    ];
    const onBack = vi.fn();
    const { container } = render(<EsgPanel buckets={buckets} arrivedSource={{ id: "climatetrace", visit: 1 }} onBackToOwners={onBack} />);
    const card = container.querySelector<HTMLElement>("#source-climatetrace");
    expect(card).not.toBeNull();
    expect(container.querySelector("#source-wikirate")).toBeNull();
    fireEvent.click(within(card!).getByRole("link", { name: "Back to the owners" }));
    expect(onBack).toHaveBeenCalled();
  });
});
