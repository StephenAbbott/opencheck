/**
 * The phone layout of "Read as text" (Stephen, 6 Dec 2026: a card per party).
 *
 * Below 640px each row under a top-level party says where it sits as a path
 * ("through A → B") and its relationship on a line of its own. Those are extra
 * elements in the one DOM both widths share, so this pins two things: what
 * they say, and that every one is `sm:hidden` — the desktop row must not
 * change. Layout itself is measured in the browser, not here.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import BodsTree, { treePaths } from "./BodsTree";
import { buildTree, bodsToGraph } from "../lib/bodsGraph";

const entity = (id: string, name: string) => ({
  statementId: id,
  recordId: id,
  recordType: "entity",
  recordDetails: { name },
});
const owns = (id: string, holder: string, subject: string) => ({
  statementId: id,
  recordType: "relationship",
  recordDetails: {
    interestedParty: holder,
    subject,
    interests: [{ type: "shareholding", share: { exclusiveMinimum: 75, maximum: 100 }, startDate: "2020-01-01" }],
  },
});

const statements = [
  {
    statementId: "p",
    recordId: "p",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "HOLDER, Sam" }] },
  },
  entity("a", "ALPHA HOLDINGS LIMITED"),
  entity("b", "BETA LIMITED"),
  entity("c", "GAMMA LIMITED"),
  owns("r1", "p", "a"),
  owns("r2", "a", "b"),
  owns("r3", "b", "c"),
];

const rows = () => buildTree(bodsToGraph(statements as never), new Set());

describe("BodsTree on a phone", () => {
  it("names the companies between a row and its card's party", () => {
    const r = rows();
    const byLabel = Object.fromEntries(r.map((row, i) => [row.label, treePaths(r)[i]]));
    expect(byLabel["HOLDER, Sam"]).toEqual([]);
    expect(byLabel["ALPHA HOLDINGS LIMITED"]).toEqual([]);
    expect(byLabel["BETA LIMITED"]).toEqual(["ALPHA HOLDINGS LIMITED"]);
    expect(byLabel["GAMMA LIMITED"]).toEqual(["ALPHA HOLDINGS LIMITED", "BETA LIMITED"]);
  });

  it("starts a new path at each top-level party", () => {
    const flat = [
      { depth: 0, label: "P1" },
      { depth: 1, label: "X" },
      { depth: 2, label: "Y" },
      { depth: 0, label: "P2" },
      { depth: 1, label: "Z" },
    ];
    expect(treePaths(flat as never)).toEqual([[], [], ["X"], [], []]);
  });

  it("adds the path and the relationship only as phone-only elements", () => {
    render(<BodsTree rows={rows()} selectedId={null} onSelect={() => {}} onToggleCollapse={() => {}} />);
    const extras = [...screen.queryAllByTestId("tree-path"), ...screen.queryAllByTestId("tree-relationship")];
    expect(screen.getAllByTestId("tree-path")).toHaveLength(2);
    expect(screen.getAllByTestId("tree-relationship")).toHaveLength(3);
    for (const el of extras) expect(el.className.split(/\s+/)).toContain("sm:hidden");
    expect(screen.getAllByTestId("tree-path")[1].textContent).toMatch(/ALPHA HOLDINGS LIMITED.*BETA LIMITED/);
  });

  it("keeps one treeitem per row, so the keyboard and screen reader tree is unchanged", () => {
    render(<BodsTree rows={rows()} selectedId={null} onSelect={() => {}} onToggleCollapse={() => {}} />);
    expect(screen.getAllByRole("treeitem")).toHaveLength(rows().length);
  });
});
