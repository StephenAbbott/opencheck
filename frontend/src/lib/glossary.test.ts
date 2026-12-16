import { describe, expect, it } from "vitest";

import { GLOSSARY, definitionParts, glossaryAnchors, glossaryIdFromHash } from "./glossary";

describe("glossary", () => {
  it("gives every anchor once, so a link to a term has one target", () => {
    const anchors = glossaryAnchors();
    expect(new Set(anchors).size).toBe(anchors.length);
    expect(anchors).toContain("integrated-ownership");
    expect(anchors).toContain("signal-codes");
  });

  it("points every see-also at an anchor on the page", () => {
    const anchors = new Set(glossaryAnchors());
    for (const group of GLOSSARY.groups) {
      for (const term of group.terms) {
        for (const ref of term.seeAlso) expect(anchors.has(ref.id)).toBe(true);
      }
    }
  });

  it("reads a fragment as an anchor only when the page has it", () => {
    expect(glossaryIdFromHash("#degraded-source")).toBe("degraded-source");
    expect(glossaryIdFromHash("#no-such-term")).toBeNull();
    expect(glossaryIdFromHash("")).toBeNull();
  });

  it("splits a definition on its code spans", () => {
    expect(definitionParts("A signal with `kind: risk`. Counted.")).toEqual([
      { text: "A signal with ", code: false },
      { text: "kind: risk", code: true },
      { text: ". Counted.", code: false },
    ]);
  });

  it("names a kind for every signal code", () => {
    for (const s of GLOSSARY.signals.codes) expect(["risk", "context"]).toContain(s.kind);
  });
});
