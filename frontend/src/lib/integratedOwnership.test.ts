import { describe, expect, it } from "vitest";
import table from "./integratedOwnershipCases.json";
import sameOwner from "./sameOwnerCases.json";
import { computeIntegratedOwnership, groupSameOwner, ownershipByNode, routeWords } from "./integratedOwnership";
import { figureText, integratedOwnership, pyRound, shareBounds } from "./ownershipMath";

type Case = {
  name: string;
  as_of: string;
  subject_ids: string[];
  canon?: Record<string, string>;
  statements: Record<string, unknown>[];
  expect: unknown;
};

describe("integrated ownership — the shared case table (Phase 339)", () => {
  for (const c of (table as { cases: Case[] }).cases) {
    it(c.name, () => {
      const got = computeIntegratedOwnership(c.statements, c.subject_ids, c.as_of, c.canon ?? {});
      const proj = got.holders.map((h) => ({
        party: h.party,
        status: h.status,
        kind: h.kind,
        figures: h.figures.map((f) => ({ source_id: f.source_id, text: f.text, route: routeWords(f) })),
      }));
      expect(proj).toEqual(c.expect);
    });
  }
});

describe("ownershipMath — the Phase 338 arithmetic, ported", () => {
  const e = (owner: string, owned: string, pct: number) => ({ owner, owned, low: pct / 100, high: pct / 100 });

  it("counts each share once for a group (GROW: 48%, not 61.5%)", () => {
    const edges = [
      e("S1", "C", 20), e("S2", "C", 20), e("S2", "S1", 60), e("S2", "N1", 50), e("N1", "C", 10),
      e("S3", "N2", 20), e("S4", "N2", 10), e("S3", "S4", 70), e("S4", "S3", 40), e("N2", "C", 10),
    ];
    const r = integratedOwnership(edges, ["S1", "S2", "S3", "S4"], "C");
    expect(r.minimum).toBeCloseTo(48, 6);
    expect(r.maximum).toBeCloseTo(48, 6);
    expect(new Set(r.via)).toEqual(new Set(["N1", "N2"]));
  });

  it("refuses one stake named twice rather than doubling it", () => {
    expect(integratedOwnership([e("Gov", "T", 67), e("Min", "T", 67)], ["Gov", "Min"], "T").reason).toBe(
      "shares_exceed_100",
    );
  });

  it("reads every v0.4 share shape", () => {
    expect(shareBounds({ exact: 67 })).toEqual([0.67, 0.67]);
    expect(shareBounds({ exclusiveMinimum: 75, maximum: 100 })).toEqual([0.75, 1]);
    expect(shareBounds({ minimum: 25, exclusiveMaximum: 50 })).toEqual([0.25, 0.5]);
    expect(shareBounds({ minimum: 10 })).toEqual([0.1, null]);
    expect(shareBounds({})).toBeNull();
    expect(shareBounds(null)).toBeNull();
  });

  it("words a figure as the backend does", () => {
    expect(figureText({ minimum: 67, maximum: 67 })).toBe("67%");
    expect(figureText({ minimum: 50.1, maximum: 67 })).toBe("50.1–67%");
    expect(figureText({ minimum: 24 })).toBe("at least 24%");
    expect(figureText({ minimum: 0, maximum: 10 })).toBe("up to 10%");
    expect(figureText({ minimum: 0 })).toBeNull();
    expect(figureText(null)).toBeNull();
  });

  it("rounds half to even, as Python's round does", () => {
    expect(pyRound(0.125, 2)).toBe(0.12);
    expect(pyRound(0.375, 2)).toBe(0.38);
    expect(pyRound(16.666666, 2)).toBe(16.67);
  });
});

type Owner = {
  id: string; name: string; source: string; share: number; kind?: string;
  country?: string; birth?: string; lei?: string; official?: boolean;
};

function networkOf(owners: Owner[]): Record<string, unknown>[] {
  return [
    { statementId: "subject", recordId: "subject", recordType: "entity", recordDetails: { name: "The company" } },
    ...owners.flatMap((o) => {
      const source = { opencheckSourceId: o.source, description: o.source, type: [o.official ? "officialRegister" : "thirdParty"] };
      const person = o.kind === "person";
      return [
        {
          statementId: o.id, recordId: o.id, recordType: person ? "person" : "entity", source,
          recordDetails: {
            ...(person ? { personType: "knownPerson", names: [{ fullName: o.name }] } : { name: o.name }),
            ...(o.birth ? { birthDate: o.birth } : {}),
            ...(o.country ? { jurisdiction: { code: o.country } } : {}),
            identifiers: o.lei ? [{ scheme: "XI-LEI", id: o.lei }] : [],
          },
        },
        {
          statementId: `r-${o.id}`, recordId: `r-${o.id}`, recordType: "relationship", source,
          recordDetails: { subject: "subject", interestedParty: o.id, interests: [{ type: "shareholding", share: { exact: o.share } }] },
        },
      ];
    }),
  ];
}

describe("one owner, one row — the shared case table (the listed-several-times ticket)", () => {
  const listed = (owners: Owner[], frozen: Parameters<typeof groupSameOwner>[3] = null) => {
    const net = networkOf(owners);
    return groupSameOwner(computeIntegratedOwnership(net, ["subject"], "2026-12-26"), net, {}, frozen);
  };

  for (const c of (sameOwner as unknown as { cases: { name: string; owners: Owner[]; expect: unknown }[] }).cases) {
    it(c.name, () => {
      expect(
        listed(c.owners).holders.map((h) => ({
          party: h.party,
          figures: h.figures.map((f) => [f.source_id, f.text, f.party ?? null]),
          ...(h.other_records ? { other_records: h.other_records } : {}),
        })),
      ).toEqual(c.expect);
    });
  }

  const qatar: Owner[] = [
    { id: "a", name: "Qatar Holding", source: "wikidata", share: 17 },
    { id: "b", name: "Qatar Holding LLC", source: "climatetrace", share: 10.4 },
  ];

  it("takes a pair that differs by its legal form from the lookup's own payload", () => {
    expect(listed(qatar).holders).toHaveLength(2);
    const alone = listed(qatar);
    const frozen = { ...alone, holders: [{ ...alone.holders[0], other_records: ["b"], matched_by: "name" as const }] };
    const [row, ...rest] = listed(qatar, frozen).holders;
    expect(rest).toEqual([]);
    expect(row.sources).toEqual(["wikidata", "climatetrace"]);
  });

  it("gives each of the two records on the graph its own figure", () => {
    const [a, b] = qatar;
    const nodes = ownershipByNode(listed([a, { ...b, name: a.name }]));
    expect(nodes.get("a")).toBe("17% (wikidata, no date given)");
    expect(nodes.get("b")).toBe("10.4% (climatetrace, no date given)");
  });
});
