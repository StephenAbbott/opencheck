import { describe, expect, it } from "vitest";

import { EXPORT_FORMATS } from "./api";
import {
  ANALYSE_CARDS,
  ANALYSE_QUESTIONS,
  WHOLE_REGISTER_TOOLS,
  analyseHref,
  analyseIdFromHash,
  cardForFormat,
} from "./analyse";

const ALL_TOOLS = [...ANALYSE_CARDS.flatMap((c) => c.tools), ...WHOLE_REGISTER_TOOLS];

describe("analyse", () => {
  it("gives every export format exactly one card", () => {
    for (const f of EXPORT_FORMATS) {
      expect(ANALYSE_CARDS.filter((c) => c.formats.includes(f))).toHaveLength(1);
      expect(analyseHref(f)).toBe(`/analyse#${cardForFormat(f).id}`);
    }
  });

  it("covers only formats the backend can produce", () => {
    for (const c of ANALYSE_CARDS) for (const f of c.formats) expect(EXPORT_FORMATS).toContain(f);
  });

  it("has unique anchors that the hash reader honours", () => {
    const ids = ANALYSE_CARDS.map((c) => c.id);
    expect(new Set(ids).size).toBe(ids.length);
    for (const id of ids) expect(analyseIdFromHash(`#${id}`)).toBe(id);
    expect(analyseIdFromHash("#nothing")).toBeNull();
  });

  // Each entry here is a test recorded in docs/analysing-opencheck-data.md.
  // Add one only with the test that backs it.
  it("says tested only where a test is recorded", () => {
    const tested = ALL_TOOLS.filter((t) => t.tested).map((t) => t.name).sort();
    expect(tested).toEqual(["FalkorDB", "Kineviz.gl", "Memgraph", "Neo4j 5", "Relate"]);
    for (const t of ALL_TOOLS) expect(Boolean(t.tested && t.untested)).toBe(false);
    for (const t of ALL_TOOLS.filter((x) => x.tested)) expect(t.tested).toMatch(/^Tested/);
  });

  it("names the tools nobody has run yet as untested", () => {
    const untested = ALL_TOOLS.filter((t) => t.untested).map((t) => t.name).sort();
    expect(untested).toEqual(["LadybugDB", "gdotv"]);
  });

  it("points every question at a card that exists", () => {
    for (const q of ANALYSE_QUESTIONS) {
      if (q.card) expect(ANALYSE_CARDS.some((c) => c.id === q.card)).toBe(true);
    }
  });

  it("never hyphenates beneficial ownership", () => {
    const text = JSON.stringify([ANALYSE_CARDS, ANALYSE_QUESTIONS, WHOLE_REGISTER_TOOLS]);
    expect(text).not.toMatch(/beneficial-ownership/i);
  });
});
