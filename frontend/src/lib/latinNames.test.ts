import { describe, expect, it } from "vitest";
import { latinOf } from "../hooks/useLookupStream";
import { annotatedFieldCount, annotationsAt } from "./annotations";
import { extractConnectedPeople } from "./backgroundCheck";
import { bodsToGraph } from "./bodsGraph";
import { routeWords } from "./integratedOwnership";
import { bothNames, latinNameOf, nameReader, needsLatin, type LatinBasis } from "./latinNames";
import { reconcileBods } from "./reconcile";

const FILED = "Поночевна Олена Вікторівна";
const LATIN = "Ponochevna Olena Viktorivna";

const latinNote = (target: string, filed: string, name: string, basis: LatinBasis) => ({
  statementPointerTarget: target,
  motivation: "commenting",
  latinName: { filed, name, basis },
});

const person = {
  statementId: "p1",
  recordId: "p1",
  recordType: "person",
  recordDetails: { personType: "knownPerson", names: [{ type: "legal", fullName: FILED }] },
  annotations: [latinNote("/recordDetails/names/0/fullName", FILED, LATIN, "transliteration")],
};

const company = (id: string, name: string, source: string, latin?: [string, LatinBasis]) => ({
  statementId: id,
  recordId: id,
  recordType: "entity",
  recordDetails: {
    name,
    entityType: { type: "registeredEntity" },
    identifiers: [{ scheme: "XI-LEI", id: "213800UNJSVQFNUYYW03" }],
  },
  source: { type: ["thirdParty"], opencheckSourceId: source, description: source },
  ...(latin ? { annotations: [latinNote("/recordDetails/name", name, ...latin)] } : {}),
});

describe("a name filed in another script", () => {
  it("is told apart by most of its letters", () => {
    expect(needsLatin(FILED)).toBe(true);
    expect(needsLatin("王崇旭")).toBe(true);
    expect(needsLatin("Müller & Søn A/S")).toBe(false);
    expect(needsLatin("ООО Google")).toBe(false);
    expect(needsLatin("12345")).toBe(false);
  });

  it("is followed by its Latin form and never replaced", () => {
    expect(bothNames(FILED, LATIN)).toBe(`${FILED} (${LATIN})`);
    expect(bothNames("Shell plc", undefined)).toBe("Shell plc");
    expect(bodsToGraph([person]).nodes[0].label).toBe(`${FILED} (${LATIN})`);
  });

  it("keeps a Latin form only for the name it was made from", () => {
    expect(latinNameOf(person)?.name).toBe(LATIN);
    expect(latinNameOf(person, "Інша Особа")).toBeUndefined();
  });

  it("does not count as a field the register worded differently", () => {
    expect(annotatedFieldCount([person])).toBe(0);
    expect(annotationsAt(person, "recordDetails", "names", 0, "fullName")).toEqual([]);
  });

  it("leaves the name a person is screened under as filed", () => {
    const [found] = extractConnectedPeople([person]);
    expect(found.name).toBe(FILED);
    expect(found.latin?.name).toBe(LATIN);
  });
});

describe("a company several sources describe", () => {
  const taqa = "شركة أبوظبى الوطنية للطاقة";
  const label = (...stmts: object[]) =>
    bodsToGraph(reconcileBods(stmts as Record<string, unknown>[]).statements).nodes[0].label;

  it("keeps GLEIF's Latin name when it is merged", () => {
    expect(label(company("a", taqa, "gleif", ["TAQA PJSC", "gleif_name"]))).toBe(`${taqa} (TAQA PJSC)`);
  });

  it("takes the name another source files in Latin letters over a transliteration", () => {
    const ukrainian = company("a", "ПРИВАТБАНК", "edr_ukraine", ["PRYVATBANK", "transliteration"]);
    expect(label(ukrainian, company("b", "PrivatBank JSC", "wikidata"))).toBe("ПРИВАТБАНК (PrivatBank JSC)");
  });

  it("adds nothing when the name shown is already in Latin letters", () => {
    const registered = { ...company("a", "Rosneft PJSC", "wikidata") };
    expect(label(registered, company("b", "РОСНЕФТЬ", "opensanctions", ["ROSNEFT", "transliteration"]))).toBe("Rosneft PJSC");
  });
});

describe("a name in a table that has no statement beside it", () => {
  it("is read from the network's statements, routes too", () => {
    const read = nameReader([person]);
    expect(read(FILED)).toBe(`${FILED} (${LATIN})`);
    expect(read("Shell plc")).toBe("Shell plc");
    expect(routeWords({ direct: true, via_names: [FILED] }, read)).toBe(`directly and through ${FILED} (${LATIN})`);
  });

  it("gets no Latin form when two parties of that name read differently", () => {
    const other = { ...person, statementId: "p2", annotations: [latinNote("/recordDetails/names/0/fullName", FILED, "Other", "source_name")] };
    expect(nameReader([person, other])(FILED)).toBe(FILED);
  });
});

it("reads the legal name's Latin form, and nothing from a run recorded without one", () => {
  const event = { lei: "x", legal_name: FILED, jurisdiction: "UA", derived_identifiers: {} };
  expect(latinOf(event)).toBeNull();
  expect(latinOf({ ...event, legal_name_latin: LATIN, legal_name_latin_basis: "transliteration" })?.name).toBe(LATIN);
});
