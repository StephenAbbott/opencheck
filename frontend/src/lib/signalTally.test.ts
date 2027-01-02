import { describe, expect, it } from "vitest";
import type { RiskSignal } from "./api";
import cases from "./signalTallyCases.json";
import { leadPhrase, tallyAsDict, tallySignals } from "./signalTally";
import { riskFindingCount } from "./signalKind";

describe("signalTally — the one counting rule, shared with the backend", () => {
  for (const c of cases.cases) {
    it(c.name, () => {
      const signals = c.signals as unknown as RiskSignal[];
      expect(tallyAsDict(tallySignals(signals))).toEqual(c.expect);
      // FullCheck's "QuickCheck flagged N" counts the same findings.
      expect(riskFindingCount(signals)).toBe(c.expect.risk);
    });
  }

  it("words the leads as the backend does", () => {
    expect(leadPhrase(1)).toBe("1 related party with a possible name-only match");
    expect(leadPhrase(3)).toBe("3 related parties with possible name-only matches");
    expect(leadPhrase(1, true)).toBe("a possible name-only match on the company itself");
    expect(leadPhrase(2, true)).toBe("the company itself and 1 related party with possible name-only matches");
    expect(leadPhrase(3, true)).toBe("the company itself and 2 related parties with possible name-only matches");
  });
});
