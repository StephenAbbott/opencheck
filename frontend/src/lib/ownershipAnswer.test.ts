import { describe, expect, it } from "vitest";

import type { RiskSignal } from "./api";
import {
  answerRows,
  countryName,
  diagramSentences,
  layoutDiagram,
  riskBox,
  sanctionedIds,
  sourceLine,
  strokeFor,
  type AnswerDiagram,
} from "./ownershipAnswer";
import { ANSWER } from "./ownershipAnswerFixture";

const signal = (evidence: Record<string, unknown>, over: Partial<RiskSignal> = {}): RiskSignal =>
  ({ code: "RELATED_SANCTIONED", confidence: "high", kind: "risk", summary: "", source_id: "opensanctions", hit_id: "x", evidence, ...over }) as RiskSignal;

describe("answerRows", () => {
  it("tags a holder whichever of its records the signal names", () => {
    const rows = answerRows(ANSWER, [signal({ subject_statement_id: "other", subject_statement_ids: ["other", "m2"] })]);
    expect(rows.map((r) => r.sanctioned)).toEqual([true, false, false]);
    expect(rows[0].country).toBe("Iran");
  });

  it("does not tag a name-only match", () => {
    const lead = signal({ subject_statement_id: "m", name_match_only: true }, { confidence: "low" });
    expect(sanctionedIds([lead]).size).toBe(0);
  });

  it("gives a nominee its own colour, and the next holder the first owner colour", () => {
    const nominee = { ...ANSWER, holders: [{ ...ANSWER.holders[0], nominee: "nominee, holds for others" }, ANSWER.holders[1]] };
    const rows = answerRows(nominee, []);
    expect(rows[0].fill).toBe("bg-oo-holding-nominee");
    expect(rows[0].detail).toBe("nominee, holds for others");
    expect(rows[1].fill).toBe("bg-oo-holding-first");
  });

  it("lists the holders without a bar when the source gives no share", () => {
    const rows = answerRows({ ...ANSWER, bar: [], holders: [{ ...ANSWER.holders[0], text: null }] }, []);
    expect(rows).toHaveLength(1);
    expect(rows[0].width).toBe(0);
  });
});

describe("the lines beside the answer", () => {
  it("names the source and its date, and says what an exempt company's is about", () => {
    expect(sourceLine(ANSWER)).toBe("UK Companies House, record dated 16 May 2016");
    expect(sourceLine({ ...ANSWER, case: "exempt" })).toMatch(/^Shares: UK Companies House/);
    expect(sourceLine({ ...ANSWER, source: null })).toBe("");
  });

  it("counts risk signals and names two, in the order given", () => {
    expect(riskBox([])).toEqual({ count: "No risk signals", detail: "in the sources that answered" });
    expect(riskBox(["Offshore leaks"])).toEqual({ count: "1 risk signal", detail: "Offshore leaks" });
    expect(riskBox(["A", "B"]).detail).toBe("A and B");
    expect(riskBox(["A", "B", "C", "D"])).toEqual({ count: "4 risk signals", detail: "A, B and 2 more" });
  });

  it("reads a country, a subdivision and nothing", () => {
    expect(countryName("US-DE")).toBe("United States");
    expect(countryName(null)).toBe("");
  });
});

describe("the ownership diagram", () => {
  const node = (id: string, layer: number, kind: "subject" | "person" | "entity") => ({ id, name: id, layer, kind, country: null, text: null, ids: [] });
  // Two people through three companies: one holds through two of them.
  const diagram: AnswerDiagram = {
    nodes: [node("subject", 0, "subject"), node("A", 1, "entity"), node("B", 1, "entity"), node("C", 1, "entity"), node("P", 2, "person"), node("Q", 2, "person")],
    edges: [
      { owner: "A", owned: "subject", text: "40%", minimum: 40 },
      { owner: "B", owned: "subject", text: "33.33%", minimum: 33.33 },
      { owner: "C", owned: "subject", text: "26.66%", minimum: 26.66 },
      { owner: "P", owned: "A", text: "100%", minimum: 100 },
      { owner: "P", owned: "C", text: "100%", minimum: 100 },
      { owner: "Q", owned: "B", text: null, minimum: null },
    ],
  };

  it("puts owners above what they own, inside the drawing", () => {
    const { nodes, edges, height } = layoutDiagram(diagram);
    const at = new Map(nodes.map((n) => [n.id, n]));
    for (const e of edges) expect(at.get(e.owner)!.y).toBeLessThan(at.get(e.owned)!.y);
    for (const n of nodes) {
      expect(n.x - n.w / 2).toBeGreaterThanOrEqual(0);
      expect(n.x + n.w / 2).toBeLessThanOrEqual(100);
      expect(n.y).toBeLessThan(height);
    }
  });

  it("gives every line into a box its own place on it", () => {
    const into = layoutDiagram(diagram).edges.filter((e) => e.owned === "subject").map((e) => e.x2);
    expect(new Set(into).size).toBe(3);
  });

  it("widens the line with the holding, and says the holdings in words", () => {
    expect([strokeFor(null), strokeFor(5), strokeFor(50), strokeFor(100)]).toEqual([2, 2, 5, 10]);
    expect(diagramSentences(diagram)).toContain("P holds 100% of A.");
    expect(diagramSentences(diagram)).toContain("Q owns part or all of B; the source gives no share.");
  });
});
