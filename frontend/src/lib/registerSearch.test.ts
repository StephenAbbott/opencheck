import { describe, expect, it } from "vitest";
import { BANNED_SYNONYMS } from "./vocab";
import rowOrder from "./registerRowOrderCases.json";
import {
  REGISTER_SECTION_HEADING,
  emptyRegisterSearch,
  mergeRegisterRows,
  noLeiRows,
  noRegisterRowsLine,
  registerProgressLine,
  registerRowLine,
  registerRowSubject,
  type RegisterRow,
} from "./registerSearch";

function row(over: Partial<RegisterRow> & { id: string }): RegisterRow {
  const { id, ...rest } = over;
  return {
    name: `Company ${id}`,
    register: { scheme: "GB-COH", id, source_id: "companies_house", register_name: "UK Companies House" },
    status: "active",
    status_rank: 0,
    jurisdiction: "GB",
    match: "exact",
    match_rank: 0,
    summary: "GB · active",
    lei: null,
    ...rest,
  };
}

describe("register search rows", () => {
  it("orders by match, then status, then an LEI first, then arrival, and folds repeats", () => {
    const merged = mergeRegisterRows(
      [row({ id: "3", match_rank: 2 }), row({ id: "1" })],
      [row({ id: "2", status_rank: 1 }), row({ id: "1" }), row({ id: "4", lei: "X" })],
    );
    expect(merged.map((r) => r.register.id)).toEqual(["4", "1", "2", "3"]);
  });

  // The backend's order_rows runs the same table
  // (backend/tests/test_register_row_order.py).
  for (const c of rowOrder.cases) {
    it(`orders as the backend does: ${c.name}`, () => {
      const merged = c.batches.reduce<RegisterRow[]>(
        (acc, batch) => mergeRegisterRows(acc, batch.map((s) => row(s))),
        [],
      );
      expect(merged.map((r) => r.register.id)).toEqual(c.expected);
    });
  }

  it("keeps only companies with no LEI, filtered by the GLEIF jurisdiction filter", () => {
    const rows = [
      row({ id: "1" }),
      row({ id: "2", lei: "213800LH1BZH3DI6G760" }),
      row({ id: "3", lei_candidates: ["A", "B"] }),
      row({ id: "4", jurisdiction: "US-DC" }),
    ];
    expect(noLeiRows(rows).map((r) => r.register.id)).toEqual(["1", "4"]);
    expect(noLeiRows(rows, "US").map((r) => r.register.id)).toEqual(["4"]);
    expect(noLeiRows(rows, "gb").map((r) => r.register.id)).toEqual(["1"]);
  });

  it("words a row as a next step, and never says 'no LEI' when it was not checked", () => {
    const r = row({ id: "OC346224" });
    expect(registerRowLine(r, true)).toBe("No LEI · UK Companies House GB-COH OC346224 · active");
    expect(registerRowLine({ ...r, status: null }, false)).toBe("LEI not checked · UK Companies House GB-COH OC346224");
    expect(registerRowSubject(r)).toBe("GB-COH:OC346224");
  });

  it("says how far the search has got, and what an empty answer means", () => {
    const s = emptyRegisterSearch("Metastar");
    expect(registerProgressLine(s)).toBe("Asking the national registers…");
    expect(registerProgressLine({ ...s, asked: 3, answered: 1 })).toBe("Asking 3 national registers… 1 answered.");
    expect(registerProgressLine({ ...s, done: true })).toBeNull();
    expect(registerProgressLine({ ...s, done: true, failed: true })).toMatch(/stopped/);
    expect(noRegisterRowsLine("Metastar")).toContain("“Metastar”");
  });

  it("uses none of the banned synonyms", () => {
    const words = [REGISTER_SECTION_HEADING, registerRowLine(row({ id: "1" }), true), noRegisterRowsLine("x")];
    for (const banned of Object.keys(BANNED_SYNONYMS)) {
      for (const w of words) expect(w.toLowerCase()).not.toContain(banned.toLowerCase());
    }
  });
});
