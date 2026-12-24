/**
 * Signals on screen before the screens have finished: the section says what is
 * still running, and an empty list is never worded as a result until the end.
 */
import { describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

import type { RiskSignal } from "../../lib/api";
import QuickCheckPanel from "./QuickCheckPanel";

const NOTE = "Still screening 30 connected people and companies against Offshore Leaks.";
const sig = (code: string, kind = "risk"): RiskSignal =>
  ({ code, confidence: "high", kind, summary: `${code} summary.`, source_id: "opensanctions", hit_id: "x", evidence: {} }) as RiskSignal;

function panel(over: Partial<Parameters<typeof QuickCheckPanel>[0]> = {}) {
  const props = {
    lei: "253400JT3MQWNDKMJE44", legalName: "Test JSC", jurisdiction: "RU", streaming: true,
    sourceNames: {}, registryTotal: null, hits: [], riskSignals: [], riskCodes: [], contextCodes: [],
    sourceLiveness: {}, selectedSignalCode: null, onSelectSignal: vi.fn(), subjectProfile: null,
    crossSourceLinks: [], possiblySame: [], identityOpen: false, onIdentityToggle: vi.fn(),
    cddBuckets: [], esgBuckets: [], pendingCddSources: [], answeredNoRecord: [], applicableCount: 0,
    answeredApplicable: 0, settled: { settled: 0, total: 0 } as never, bodsCountMap: {}, bodsBreakdownMap: {},
    oaScreening: [], primaryListing: null, savedReport: null, savedNarrative: null, onExportPayload: vi.fn(),
    retryingSources: new Set<string>(), onPanelError: vi.fn(), onPanelRecovered: vi.fn(), ...over,
  } as Parameters<typeof QuickCheckPanel>[0];
  render(<QueryClientProvider client={new QueryClient()}><QuickCheckPanel {...props} /></QueryClientProvider>);
}

describe("Risk signals while the screens run", () => {
  it("shows a finding beside the line that says who is still being screened", () => {
    panel({ riskCodes: [sig("SANCTIONED")], riskSignals: [sig("SANCTIONED")], screeningNote: NOTE });
    expect(screen.getByRole("button", { name: /Sanctioned/ })).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent(NOTE);
  });

  it("does not say nothing was found until the screens are in", () => {
    panel({ contextCodes: [sig("NON_EU_JURISDICTION", "context")], screeningNote: NOTE });
    expect(screen.queryByText(/Nothing adverse surfaced/)).toBeNull();
  });
});
