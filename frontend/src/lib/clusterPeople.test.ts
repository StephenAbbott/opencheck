import { describe, it, expect } from "vitest";
import { clusterConnectedPeople, nameSimilarity, scorePair } from "./clusterPeople";
import type { ClusterablePerson } from "./clusterPeople";

/** Build a ConnectedPerson-like fixture. */
function P(
  name: string,
  birthYear: number | undefined,
  sources: string[],
  opts: { born?: string; nat?: string[]; ids?: string[]; companies?: string[] } = {}
): ClusterablePerson {
  return {
    key: `${name.toLowerCase()}|${birthYear ?? ""}|${sources[0] ?? ""}`,
    name,
    birthYear,
    birthDate: opts.born ?? (birthYear ? String(birthYear) : undefined),
    nationalities: opts.nat ?? [],
    identifiers: opts.ids ?? [],
    roles: (opts.companies ?? []).map((c) => ({ label: "Director", subjectName: c })),
    sources,
    statementIds: [`${name}-${sources[0] ?? ""}`],
  };
}

describe("clusterConnectedPeople", () => {
  it("clusters a name variant (middle name) with matching year + nationality at High", () => {
    const { clusters, singletons } = clusterConnectedPeople([
      P("NELSON PELTZ", 1942, ["OpenCorporates"], { nat: ["American"] }),
      P("Nelson Augustus Peltz", 1942, ["Companies House"], { nat: ["American"] }),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].size).toBe(2);
    expect(clusters[0].confidence).toBe("high");
    expect(clusters[0].pairs[0].evidence).toMatch(/middle name|initial/);
    expect(singletons).toHaveLength(0);
  });

  it("clusters an identical name with a missing birth year at Medium (today's flagged case)", () => {
    const { clusters } = clusterConnectedPeople([
      P("FERNANDO FERNANDEZ", 1966, ["OpenCorporates"]),
      P("Fernando Fernandez", undefined, ["Wikidata"]),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].confidence).toBe("medium");
    expect(clusters[0].pairs[0].evidence).toMatch(/missing on one/);
  });

  it("surfaces a birth-year conflict of one year instead of vetoing it", () => {
    const { clusters } = clusterConnectedPeople([
      P("Jane Smith", 1970, ["OpenCorporates"]),
      P("Jane Smith", 1971, ["OpenAleph"]),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].confidence).toBe("medium");
    expect(clusters[0].pairs[0].evidence).toMatch(/birth years differ/);
  });

  it("lets a shared identifier dominate across a birth-year conflict (High)", () => {
    const { clusters } = clusterConnectedPeople([
      P("N. Peltz", 1942, ["OpenCorporates"], { ids: ["wikidata:q6990685"] }),
      P("Nelson Peltz", 1943, ["Wikidata"], { ids: ["wikidata:q6990685"] }),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].confidence).toBe("high");
    expect(clusters[0].pairs[0].evidence).toMatch(/shared identifier/);
  });

  it("keeps a middle-initial variant of different people at Medium — never High on name alone", () => {
    const { clusters } = clusterConnectedPeople([
      P("Fernando Fernandez", 1966, ["OpenCorporates"], { nat: ["Spanish"] }),
      P("Fernando J. Fernandez", undefined, ["Wikidata"], { nat: ["Argentine"] }),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].confidence).toBe("medium");
  });

  it("does not cluster genuinely different people", () => {
    const { clusters, singletons } = clusterConnectedPeople([
      P("Jane Smith", 1970, ["OpenCorporates"]),
      P("John Doe", 1980, ["OpenCorporates"]),
      P("Zoe Yujnovich", 1975, ["OpenCorporates"]),
    ]);
    expect(clusters).toHaveLength(0);
    expect(singletons).toHaveLength(3);
  });

  it("produces no false clusters on the real single-source Unilever bundle", () => {
    const people = (
      [
        ["SUSAN SALTZBART KILSBY", 1958],
        ["RONG LU", 1971],
        ["ADRIAN HENNAH", 1957],
        ["NELSON PELTZ", 1942],
        ["IAN KEITH MEAKINS", 1956],
        ["FERNANDO FERNANDEZ", 1966],
        ["JUDITH MCKENNA", 1966],
        ["BENOIT THIERRY POTIER", 1957],
        ["ZOE YUJNOVICH", 1975],
        ["SRINIVAS PHATAK", 1971],
        ["PRAKASH KAKKAD", undefined],
      ] as [string, number | undefined][]
    ).map(([n, y]) => P(n, y, ["OpenCorporates"]));
    const { clusters, singletons } = clusterConnectedPeople(people);
    expect(clusters).toHaveLength(0);
    expect(singletons).toHaveLength(11);
  });
});

describe("relatives are not one person (MACPAC LIMITED, 28 Dec 2026)", () => {
  const macpac = { nat: ["British"], companies: ["MACPAC LIMITED"] };
  const sarah = P("Sarah Jane Kershaw", 1964, ["UK Companies House"], { ...macpac, born: "1964-07" });
  const graham = P("Mr Graham Kershaw", 1964, ["UK Companies House"], { ...macpac, born: "1964-02" });
  const joan = P("KERSHAW, Joan Mary", 1940, ["UK Companies House"], { ...macpac, born: "1940-09" });
  const sarahOc = P("SARAH JANE KERSHAW", undefined, ["OpenCorporates"], macpac);
  const names = (r: ReturnType<typeof clusterConnectedPeople>) => r.clusters.map((c) => [...c.keys].sort());

  it("groups only the two records of Sarah Jane, in any order", () => {
    for (const people of [
      [sarahOc, graham, joan, sarah],
      [sarah, graham, joan, sarahOc],
      [joan, sarahOc, sarah, graham],
    ]) {
      const result = clusterConnectedPeople(people);
      expect(names(result)).toEqual([[sarah.key, sarahOc.key].sort()]);
      expect(result.clusters[0].pairs).toHaveLength(1);
      expect([...result.singletons].sort()).toEqual([graham.key, joan.key].sort());
    }
  });

  it("does not take a shared surname, company and birth year for one person", () => {
    const born = { ...macpac, born: "1964" };
    expect(scorePair(P("Graham Kershaw", 1964, ["a"], born), P("Sarah Kershaw", 1964, ["b"], born))).toBeNull();
    expect(scorePair(P("Sarah Jane Kershaw", 1964, ["a"], born), P("Sarah Ann Kershaw", 1964, ["b"], born))).toBeNull();
  });

  it("keeps a parent and child of one name apart, and the undated record with one of them", () => {
    const father = P("John Smith", 1940, ["a"]);
    const son = P("John Smith", 1970, ["b"]);
    expect(scorePair(father, son)).toBeNull();
    const { clusters } = clusterConnectedPeople([father, son, P("John Smith", undefined, ["c"])]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].size).toBe(2);
  });

  it("does not let an initial join two relatives", () => {
    const { clusters, singletons } = clusterConnectedPeople([
      P("Jane Smith", undefined, ["a"]),
      P("J. Smith", undefined, ["b"]),
      P("John Smith", undefined, ["c"]),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].size).toBe(2);
    expect(singletons).toHaveLength(1);
  });

  it("offers a near spelling or a middle name used alone only when the birth dates agree", () => {
    const pairs: [string, string][] = [
      ["Julia Kershaw", "Julie Kershaw"],
      ["Mary Kershaw", "KERSHAW, Joan Mary"],
    ];
    for (const [a, b] of pairs) {
      expect(scorePair(P(a, undefined, ["a"]), P(b, 1940, ["b"]))).toBeNull();
      expect(scorePair(P(a, 1940, ["a"], { born: "1940-02" }), P(b, 1940, ["b"], { born: "1940-09" }))).toBeNull();
      expect(scorePair(P(a, 1940, ["a"]), P(b, 1940, ["b"]))?.confidence).toBe("medium");
    }
  });

  it("says when the birth months differ, and is never High on it", () => {
    const pair = scorePair(
      P("Sarah Kershaw", 1964, ["a"], { ...macpac, born: "1964-07" }),
      P("Sarah Jane Kershaw", 1964, ["b"], { ...macpac, born: "1964-02-11" })
    );
    expect(pair?.confidence).toBe("medium");
    expect(pair?.evidence).toContain("same birth year, different months (July 1964 and Feb 1964)");
  });

  it("still lists two Wikidata items of one name beside the record they may match", () => {
    const { clusters } = clusterConnectedPeople([
      P("FERNANDO FERNANDEZ", 1966, ["UK Companies House"]),
      P("Fernando Fernández", undefined, ["Wikidata"], { ids: ["wikidata:q204277"] }),
      P("Fernando Fernández ", undefined, ["Wikidata"], { ids: ["wikidata:q5444704"] }),
    ]);
    expect(clusters).toHaveLength(1);
    expect(clusters[0].size).toBe(3);
  });
});

describe("nameSimilarity", () => {
  it.each([
    ["Dmitry Ivanov", "Dmitri Ivanov", "agree"],
    ["Jürgen Müller", "Juergen Mueller", "agree"],
    ["Anne-Marie Berg", "Annemarie Berg", "agree"],
    ["N. Peltz", "PELTZ, Nelson Augustus", "agree"],
    ["Thomas Ahrens", "Thomas Åhrén", "close"],
    ["Joan Kershaw", "John Kershaw", "differ"],
    ["Graham Kershaw", "Sarah Kershaw", "differ"],
    ["Jean Dupont", "Jean Durand", "differ"],
  ])("%s / %s: %s", (a, b, agreement) => {
    expect(nameSimilarity(a, b).agreement).toBe(agreement);
    expect(nameSimilarity(b, a).agreement).toBe(agreement);
  });

  it("scores an order swap highly", () => {
    expect(nameSimilarity("Peltz, Nelson", "Nelson Peltz").score).toBeGreaterThanOrEqual(0.95);
  });
  it("scores a middle-name expansion at 0.9", () => {
    expect(nameSimilarity("Nelson Peltz", "Nelson Augustus Peltz").score).toBe(0.9);
  });
  it("scores unrelated names low", () => {
    expect(nameSimilarity("Jane Smith", "John Doe").score).toBeLessThan(0.5);
  });
});

describe("scorePair", () => {
  it("names a shared company once when one person holds two roles in it", () => {
    const a = P("ΝΙΚΟΛΑΟΣ ΤΑΤΑΡΑΚΗΣ", undefined, ["Cyprus DRCOR"], {
      companies: ["PROFELIUM LIMITED", "PROFELIUM LIMITED"],
    });
    const b = P("ΝΙΚΟΛΑΟΣ ΤΑΤΑΡΑΚΗΣ", undefined, ["OpenCorporates"], {
      companies: ["PROFELIUM LIMITED", "Profelium Limited"],
    });
    const pair = scorePair(a, b);
    expect(pair).not.toBeNull();
    expect(pair!.evidence).toContain("shared role in PROFELIUM LIMITED");
    expect(pair!.evidence).not.toContain("PROFELIUM LIMITED, PROFELIUM LIMITED");
  });

  it("returns null for non-candidates", () => {
    expect(
      scorePair(P("Jane Smith", 1970, ["x"]), P("John Doe", 1980, ["y"]))
    ).toBeNull();
  });
});
