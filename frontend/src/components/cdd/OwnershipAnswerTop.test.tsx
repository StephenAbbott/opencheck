/**
 * The report's top and the ownership diagram (the ownership-answer ticket).
 */
import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";

import type { RiskSignal } from "../../lib/api";
import { ANSWER } from "../../lib/ownershipAnswerFixture";
import { SignalEvidence } from "../risk/SignalEvidence";
import { evidenceByParty, evidenceForCode } from "../../lib/signalEvidence";
import { OwnershipAnswerTop } from "./OwnershipAnswerTop";
import { OwnershipDiagram } from "./OwnershipDiagram";

const sig = (code: string, evidence: Record<string, unknown> = {}, over: Partial<RiskSignal> = {}): RiskSignal =>
  ({ code, confidence: "high", kind: "risk", summary: `${code} summary.`, source_id: "opensanctions", hit_id: "x", evidence, ...over }) as RiskSignal;

const top = (over: Partial<Parameters<typeof OwnershipAnswerTop>[0]> = {}) => {
  const props = {
    answer: ANSWER,
    riskSignals: [],
    riskCodes: [],
    degraded: [],
    sourcesAnswered: 10,
    sourcesApplicable: 10,
    graphShape: { companies: 4, people: 1, relationships: 5 } as never,
    onOpenNetwork: vi.fn(),
    onShowSignals: vi.fn(),
    onShowDegraded: vi.fn(),
    ...over,
  };
  render(<OwnershipAnswerTop {...props} />);
  return props;
};

describe("OwnershipAnswerTop", () => {
  it("opens with the backend's sentence, its holders and its source", () => {
    top();
    expect(screen.getByRole("heading", { name: "Who owns and controls it?" })).toBeInTheDocument();
    expect(screen.getByText(ANSWER.sentence)).toBeInTheDocument();
    expect(screen.getAllByRole("listitem")).toHaveLength(3);
    expect(screen.getByText("UK Companies House").closest("p")).toHaveTextContent("UK Companies House, record dated 16 May 2016");
    expect(screen.getByText("11 of 11 sources answered")).toBeInTheDocument();
  });

  it("says it is still reading, and claims no result, while there is no answer", () => {
    top({ answer: null, screening: true });
    expect(screen.getByText(/Reading the ownership records/)).toBeInTheDocument();
    expect(screen.queryByText("No risk signals")).toBeNull();
  });

  it("keeps risk to one line that goes to the signals", () => {
    const props = top({ riskCodes: [sig("SANCTIONED"), sig("DEBARMENT"), sig("EXPORT_RISK")] });
    fireEvent.click(screen.getByRole("link", { name: /3 risk signals\s*Sanctioned, Debarred and 1 more/ }));
    expect(props.onShowSignals).toHaveBeenCalled();
  });

  it("counts what is found so far while the screens are still running", () => {
    top({ riskCodes: [sig("SANCTIONED")], screening: true });
    expect(screen.getByRole("link", { name: /^1 risk signal so far\s*Sanctioned/ })).toBeInTheDocument();
  });

  it("does not say there is nothing when name-only matches wait for review", () => {
    top({ leadParties: 2 });
    expect(screen.getByText(/2 related parties with possible name-only matches to review/)).toBeInTheDocument();
  });

  const SWEDEN = {
    code: "SE", name: "Sweden", access: "legitimate_interest", stated_absence: false, review_status: "verified",
    last_verified: "2026-12-09", as_of: "2026-12-23", sentence: "The server's sentence.", sources: [],
    fields: { register: "Register of Real Principals" },
  } as never;
  const chain = { subject: "SE", codes: ["SE", "IR"], statements: [] } as never;

  it("says beside the answer what the country's register publishes, and to whom", () => {
    const props = top({ knowability: SWEDEN, knowabilityChain: chain });
    const band = within(screen.getByTestId("knowability-band"));
    expect(band.getByRole("heading", { name: "What can be known" })).toBeInTheDocument();
    expect(band.getByText(/open only to authorities, obliged entities and people with a legitimate interest/)).toBeInTheDocument();
    fireEvent.click(band.getByRole("button", { name: /What can be known about Sweden/ }));
    expect(band.getByText("The server's sentence.")).toBeInTheDocument();
    expect(band.getAllByText("The ownership path also runs through 1 other country.").length).toBeGreaterThan(0);
    fireEvent.click(band.getAllByRole("button", { name: /in FullCheck/ })[0]);
    expect(props.onOpenNetwork).toHaveBeenCalled();
  });

  it("shows those limits while the answer is still being read, and on FullCheck without the link to it", () => {
    top({ answer: null, screening: true, knowability: SWEDEN, knowabilityChain: chain, onOpenNetwork: undefined });
    expect(screen.getByTestId("knowability-band")).toBeInTheDocument();
    expect(screen.queryByTestId("knowability-chain-pointer")).toBeNull();
  });

  it("offers no way to FullCheck on FullCheck itself", () => {
    top({ onOpenNetwork: undefined });
    expect(screen.queryByText("Follow the chain")).toBeNull();
  });
});

describe("OwnershipDiagram", () => {
  it("is called a diagram, reads as sentences, and tags who is sanctioned", () => {
    const open = vi.fn();
    render(
      <OwnershipDiagram
        diagram={{
          nodes: [
            { id: "subject", name: "Target Ltd", kind: "subject", layer: 0, country: "the United Kingdom", text: null, ids: [] },
            { id: "m", name: "Alpha Bank", kind: "entity", layer: 1, country: "Iran", text: null, ids: ["m"] },
          ],
          edges: [{ owner: "m", owned: "subject", text: "50–75%", minimum: 50 }],
        }}
        signals={[sig("RELATED_SANCTIONED", { subject_statement_id: "m" })]}
        onOpenNetwork={open}
      />,
    );
    expect(screen.getByRole("heading", { name: "Ownership diagram" })).toBeInTheDocument();
    expect(screen.getByRole("listitem")).toHaveTextContent("Alpha Bank holds 50–75% of Target Ltd.");
    expect(within(screen.getByTestId("ownership-diagram-drawing")).getAllByText("Sanctioned")).toHaveLength(1);
    // In the phone's column, an unprefixed flex-1 overrides the height and the
    // drawing collapses over the section below.
    expect(screen.getByTestId("ownership-diagram-drawing").className.split(" ")).not.toContain("flex-1");
    fireEvent.click(screen.getByRole("button", { name: "Open the full network in FullCheck" }));
    expect(open).toHaveBeenCalled();
  });
});

describe("a signal about several parties", () => {
  const party = (name: string, ids: string[], source = "opensanctions") =>
    sig("RELATED_SANCTIONED", { search_name: name, subject_statement_id: ids[0], subject_statement_ids: ids }, { summary: `${name} is listed.`, source_id: source });
  const signals = [
    party("Alpha Bank", ["a1", "a2"]),
    party("Beta Bank", ["b1"]),
    party("Alpha Bank", ["a2"], "openaleph"),
    party("Gamma", ["c1"]),
    party("Delta", ["d1"]),
  ];

  it("is one entry per party, with every source that said it", () => {
    const parties = evidenceByParty(signals, "RELATED_SANCTIONED");
    expect(parties.map((p) => p.sourceIds)).toEqual([["opensanctions", "openaleph"], ["opensanctions"], ["opensanctions"], ["opensanctions"]]);
    expect(evidenceByParty([signals[0], signals[2]], "RELATED_SANCTIONED")).toEqual([]);
  });

  it("names every one of them, the fourth onwards behind a button, and closes", () => {
    const close = vi.fn();
    render(
      <SignalEvidence
        lead={evidenceForCode(signals, "RELATED_SANCTIONED")!}
        parties={evidenceByParty(signals, "RELATED_SANCTIONED")}
        onClose={close}
      />,
    );
    expect(screen.getByText("4 related parties")).toBeInTheDocument();
    expect(screen.queryByText("Delta is listed.")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Show the other 1" }));
    expect(screen.getByText("Delta is listed.")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Close Related sanctioned" }));
    expect(close).toHaveBeenCalled();
  });
});
