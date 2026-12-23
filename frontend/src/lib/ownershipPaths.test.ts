import { describe, expect, it } from "vitest";
import { endText, linkStyle, pairKey, pathHighlight, pathNodeIds, pathThrough } from "./ownershipPaths";
import { LONG, PATHS, SHORT } from "./ownershipPathsFixture";

describe("joining a path to the graph", () => {
  it("finds each step's circle through the graph's own merged ids", () => {
    const nodes = pathNodeIds(LONG, new Set(["merged-a", "p", "T"]), { a: "merged-a" });
    expect([...nodes]).toEqual([["p", "p"], ["a", "merged-a"], ["subject", "T"]]);
  });

  it("leaves out a party the graph does not draw", () => {
    expect(pathNodeIds(LONG, new Set(["T"]), null).size).toBe(1);
  });

  it("keeps the lines between neighbours, and not one that skips a step", () => {
    const { nodes, pairs } = pathHighlight(LONG, pathNodeIds(LONG, new Set(["p", "a", "T"]), null));
    expect(nodes).toEqual(new Set(["p", "a", "T"]));
    expect(pairs).toEqual(new Set([pairKey("a", "p"), pairKey("T", "a")]));
    expect(pairs.has(pairKey("p", "T"))).toBe(false);
  });
});

describe("the open path", () => {
  it("stays open when the network grows, also when its owner is no longer the last", () => {
    expect(pathThrough(PATHS.paths, ["g"])).toBe(1);
    expect(pathThrough(PATHS.paths, ["a-record"])).toBe(0);
    expect(pathThrough(PATHS.paths, ["gone"])).toBe(0);
    expect(pathThrough([], [])).toBe(0);
  });

  it("says how to look further only where a run is possible", () => {
    expect(endText(SHORT.end, true)).toMatch(/Run FullCheck to look further up\.$/);
    expect(endText(SHORT.end, false)).toBe(SHORT.end.text);
    expect(endText(LONG.end, true)).toBeNull();
  });

  it("draws GLEIF's accounting link in the graph's accounting style, not as ownership", () => {
    expect(linkStyle("accounts")).not.toBe(linkStyle("own"));
    expect(linkStyle("accounts").name).toMatch(/not ownership/);
  });
});
