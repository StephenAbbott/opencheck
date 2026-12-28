import { describe, expect, it } from "vitest";
import {
  birthYearOf,
  describeRoleInterest,
  extractConnectedPeople,
  isCurrentConnection,
  isNoEndDateConnection,
} from "./backgroundCheck";

const entity = (id: string, name: string) => ({
  statementId: id,
  recordType: "entity",
  recordDetails: { name },
  source: { description: "UK Companies House" },
});

const person = (
  id: string,
  fullName: string,
  extra: Record<string, unknown> = {},
  source = "UK Companies House"
) => ({
  statementId: id,
  recordType: "person",
  recordDetails: {
    personType: "knownPerson",
    names: [{ type: "individual", fullName }],
    ...extra,
  },
  source: { description: source },
});

const rel = (
  id: string,
  subject: string,
  party: string,
  interests: Record<string, unknown>[],
  source = "UK Companies House"
) => ({
  statementId: id,
  recordType: "relationship",
  recordDetails: { subject, interestedParty: party, interests },
  source: { description: source },
});

describe("extractConnectedPeople", () => {
  it("extracts a person with roles, subject names and sources", () => {
    const bundle = [
      entity("e1", "Acme Ltd"),
      person("p1", "Jane Example", {
        birthDate: "1980-06",
        nationalities: [{ name: "British" }],
      }),
      rel("r1", "e1", "p1", [
        { type: "seniorManagingOfficial", details: "Director" },
      ]),
    ];
    const people = extractConnectedPeople(bundle);
    expect(people).toHaveLength(1);
    const jane = people[0];
    expect(jane.name).toBe("Jane Example");
    expect(jane.birthYear).toBe(1980);
    expect(jane.nationalities).toEqual(["British"]);
    expect(jane.roles).toEqual([
      {
        label: "Director",
        subjectName: "Acme Ltd",
        source: "UK Companies House",
        startDate: undefined,
        endDate: undefined,
      },
    ]);
  });

  it("merges the same person across sources by name + birth year", () => {
    const bundle = [
      entity("e1", "Acme Ltd"),
      person("p1", "Jane Example", { birthDate: "1980-06" }),
      person("p2", "JANE EXAMPLE", { birthDate: "1980" }, "UK PSC bulk"),
      rel("r1", "e1", "p1", [{ details: "Director" }]),
      rel("r2", "e1", "p2", [{ details: "Ownership of shares — 25-50%" }], "UK PSC bulk"),
    ];
    const people = extractConnectedPeople(bundle);
    expect(people).toHaveLength(1);
    expect(people[0].statementIds).toEqual(["p1", "p2"]);
    expect(people[0].sources).toEqual(["UK Companies House", "UK PSC bulk"]);
    expect(people[0].roles.map((r) => r.label)).toEqual([
      "Director",
      "Ownership of shares — 25-50%",
    ]);
  });

  it("keeps same-name people with different birth years separate", () => {
    const bundle = [
      person("p1", "Jane Example", { birthDate: "1980" }),
      person("p2", "Jane Example", { birthDate: "1955" }),
    ];
    expect(extractConnectedPeople(bundle)).toHaveLength(2);
  });

  it("skips anonymous and unknown persons", () => {
    const bundle = [
      person("p1", "Withheld", { personType: "anonymousPerson" }),
    ];
    // personType overrides in extra don't apply because person() sets it
    // first — build explicitly:
    bundle[0].recordDetails.personType = "anonymousPerson";
    expect(extractConnectedPeople(bundle)).toHaveLength(0);
  });

  it("ignores entity-to-entity relationships", () => {
    const bundle = [
      entity("e1", "Acme Ltd"),
      entity("e2", "Holding BV"),
      rel("r1", "e1", "e2", [{ details: "Ownership of shares" }]),
    ];
    expect(extractConnectedPeople(bundle)).toHaveLength(0);
  });

  it("handles v0.4-style statementType field names", () => {
    const bundle = [
      {
        statementId: "p1",
        statementType: "personStatement",
        recordDetails: {
          personType: "knownPerson",
          names: [{ fullName: "Ola Nordmann" }],
        },
      },
    ];
    const people = extractConnectedPeople(bundle);
    expect(people).toHaveLength(1);
    expect(people[0].name).toBe("Ola Nordmann");
  });
});

describe("describeRoleInterest", () => {
  it("prefers details", () => {
    expect(describeRoleInterest({ type: "shareholding", details: "Director" })).toBe(
      "Director"
    );
  });
  it("falls back to humanised type with share bands", () => {
    expect(
      describeRoleInterest({
        type: "shareholding",
        share: { minimum: 25, maximum: 50 },
      })
    ).toBe("Shareholding — 25–50%");
  });
  it("handles exact shares", () => {
    expect(
      describeRoleInterest({ type: "shareholding", share: { exact: 100 } })
    ).toBe("Shareholding — 100%");
  });
  it("words a one-sided band and a bare type without a code's casing", () => {
    expect(
      describeRoleInterest({ type: "shareholding", share: { exclusiveMinimum: 25 } })
    ).toBe("Shareholding — over 25%");
    expect(describeRoleInterest({ type: "votingRights", share: { maximum: 10 } })).toBe(
      "Voting rights — up to 10%"
    );
    expect(describeRoleInterest({ type: "seniorManagingOfficial" })).toBe(
      "Senior managing official"
    );
  });
});

describe("birthYearOf", () => {
  it("parses YYYY and YYYY-MM", () => {
    expect(birthYearOf("1980")).toBe(1980);
    expect(birthYearOf("1980-06")).toBe(1980);
    expect(birthYearOf(undefined)).toBeUndefined();
  });
});

describe("extractPersonSubgraph", () => {
  it("returns entities, person and relationships in reference order", async () => {
    const { extractPersonSubgraph } = await import("./backgroundCheck");
    const bundle = [
      entity("e1", "Acme Ltd"),
      entity("e2", "Unrelated BV"),
      person("p1", "Jane Example"),
      person("p2", "Someone Else"),
      rel("r1", "e1", "p1", [{ details: "Director" }]),
      rel("r2", "e2", "p2", [{ details: "Director" }]),
    ];
    const sub = extractPersonSubgraph(bundle, ["p1"]);
    expect(sub.map((s) => s.statementId)).toEqual(["e1", "p1", "r1"]);
  });

  it("includes all statements for a cross-source-merged person", async () => {
    const { extractPersonSubgraph } = await import("./backgroundCheck");
    const bundle = [
      entity("e1", "Acme Ltd"),
      person("p1", "Jane Example"),
      person("p2", "JANE EXAMPLE", {}, "UK PSC bulk"),
      rel("r1", "e1", "p1", [{ details: "Director" }]),
      rel("r2", "e1", "p2", [{ details: "PSC" }], "UK PSC bulk"),
    ];
    const sub = extractPersonSubgraph(bundle, ["p1", "p2"]);
    expect(sub.map((s) => s.statementId)).toEqual(["e1", "p1", "p2", "r1", "r2"]);
  });
});

describe("extractConnectedPeople — Companies House identity verification (Phase 203)", () => {
  const verified = (route: string, extra: Record<string, unknown> = {}) => [
    {
      statementPointerTarget: "/recordDetails",
      motivation: "commenting",
      identityVerification: { status: "verified", route, ...extra },
    },
  ];

  it("carries the verification onto the person row", () => {
    const people = extractConnectedPeople([
      { ...person("p1", "SMITH, Jane", { birthDate: "1975-03" }), annotations: verified("companiesHouse") },
    ]);
    expect(people[0].identityVerification?.route).toBe("companiesHouse");
  });

  it("leaves it absent for a person with no such annotation", () => {
    const people = extractConnectedPeople([person("p1", "SMITH, Jane")]);
    expect(people[0]).not.toHaveProperty("identityVerification");
    expect(people[0]).not.toHaveProperty("identityVerificationOverdue");
  });

  it("carries an overdue statement onto the person row, beside a verification", () => {
    const overdue = {
      statementPointerTarget: "/recordDetails",
      motivation: "commenting",
      identityVerification: {
        status: "overdue",
        overdueRoles: 2,
        earliestVerificationStatementDueOn: "2026-01-14",
      },
    };
    const people = extractConnectedPeople([
      {
        ...person("p1", "SMITH, Jane", { birthDate: "1975-03" }),
        annotations: [...verified("companiesHouse"), overdue],
      },
    ]);
    expect(people[0].identityVerification?.route).toBe("companiesHouse");
    expect(people[0].identityVerificationOverdue).toEqual({
      overdueRoles: 2,
      earliestDueOn: "2026-01-14",
    });
  });

  it("keeps the record that says more when a merged row holds two", () => {
    const people = extractConnectedPeople([
      { ...person("p1", "SMITH, Jane", { birthDate: "1975-03" }), annotations: verified("companiesHouse") },
      {
        ...person("p2", "Jane Smith", { birthDate: "1975-03" }),
        annotations: verified("authorisedCorporateServiceProvider", {
          verifiedBy: { name: "X ACSP" },
          identityVerifiedOn: "2025-07-28",
        }),
      },
    ]);
    expect(people).toHaveLength(1);
    expect(people[0].identityVerification).toMatchObject({
      route: "authorisedCorporateServiceProvider",
      verifierName: "X ACSP",
    });
  });

  it("marks a merged row verified when only one of its statements is", () => {
    const people = extractConnectedPeople([
      person("p1", "SMITH, Jane", { birthDate: "1975-03" }, "OpenCorporates"),
      { ...person("p2", "Jane Smith", { birthDate: "1975-03" }), annotations: verified("companiesHouse") },
    ]);
    expect(people).toHaveLength(1);
    expect(people[0].identityVerification?.route).toBe("companiesHouse");
  });
});

describe("Phase 255: person identifiers published as annotations", () => {
  it("reads a Wikidata Q-id from its identifying annotation, on the old key", () => {
    const withNote = person("p1", "Vladimir Putin", {}, "Wikidata");
    (withNote as Record<string, unknown>).annotations = [
      {
        statementPointerTarget: "/recordDetails",
        motivation: "identifying",
        description:
          "Wikidata Q identifier Q7747 (scheme WIKIDATA). BODS keeps a person's identifiers for identity documents, so this one is published here: it says which record the statement was matched on, not who the person is.",
        url: "https://www.wikidata.org/wiki/Q7747",
      },
    ];
    const bundle = [
      entity("e1", "ROSNEFT"),
      withNote,
      rel("r1", "e1", "p1", [{ type: "seniorManagingOfficial" }], "Wikidata"),
    ];
    const [p] = extractConnectedPeople(bundle);
    expect(p.identifiers).toContain("wikidata:q7747");
  });
});

describe("nzRoleHolder — the New Zealand register's anchor for a person", () => {
  const nzSource = {
    description: "New Zealand Companies Register (NZBN)",
    opencheckSourceId: "nz_companies",
  };
  const nzCompany = {
    statementId: "nz-co",
    recordType: "entity",
    recordDetails: {
      name: "MERIDIAN ENERGY LIMITED",
      identifiers: [
        { id: "9429037696863", scheme: "NZ-NZBN" },
        { id: "1166320", scheme: "NZ-COH" },
      ],
    },
    source: nzSource,
  };
  const nzPerson = {
    statementId: "nz-p",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "Mark Julian Verbiest" }] },
    source: nzSource,
  };
  const nzRel = {
    statementId: "nz-r",
    recordType: "relationship",
    recordDetails: {
      subject: "nz-co",
      interestedParty: "nz-p",
      interests: [{ type: "seniorManagingOfficial", details: "Director" }],
    },
    source: nzSource,
  };

  it("carries the company number and the name as the NZ filing gives it", () => {
    // The same register naming the person twice, spelt differently, merges
    // first (same source, no birth year on either); the anchor keeps the
    // spelling of the statement the role is filed against.
    const other = { ...nzPerson, statementId: "nz-p2", recordDetails: { ...nzPerson.recordDetails, names: [{ fullName: "Mark Julian VERBIEST" }] } };
    const people = extractConnectedPeople([nzCompany, other, nzPerson, nzRel]);
    expect(people).toHaveLength(1);
    expect(people[0].name).toBe("Mark Julian VERBIEST");
    expect(people[0].nzRoleHolder).toEqual({ companyNumber: "1166320", name: "Mark Julian Verbiest" });
  });

  it("keeps a same-name record from another source with no birth year on its own card", () => {
    const other = person("w-p", "Mark Julian VERBIEST", {}, "Wikidata");
    const people = extractConnectedPeople([nzCompany, other, nzPerson, nzRel]);
    expect(people).toHaveLength(2);
    const nz = people.find((p) => p.statementIds.includes("nz-p"));
    const wd = people.find((p) => p.statementIds.includes("w-p"));
    expect(nz?.nzRoleHolder).toEqual({ companyNumber: "1166320", name: "Mark Julian Verbiest" });
    expect(wd?.nzRoleHolder).toBeUndefined();
    expect(nz?.key).not.toBe(wd?.key);
  });

  it("falls back to the NZBN when the filing has no company number", () => {
    const co = {
      ...nzCompany,
      recordDetails: { ...nzCompany.recordDetails, identifiers: [{ id: "9429037696863", scheme: "NZ-NZBN" }] },
    };
    const [p] = extractConnectedPeople([co, nzPerson, nzRel]);
    expect(p.nzRoleHolder?.companyNumber).toBe("9429037696863");
  });

  it("is absent for a role another register records", () => {
    const people = extractConnectedPeople([
      entity("e1", "ACME LTD"),
      person("p1", "Jane Smith"),
      rel("r1", "e1", "p1", [{ type: "seniorManagingOfficial" }]),
    ]);
    expect(people[0].nzRoleHolder).toBeUndefined();
  });
});

/** A role the company's register has ended, or does not confirm (`register_roles.py`). */
describe("a role read against the company's register", () => {
  const board = { type: "seniorManagingOfficial", details: "board member" };
  const unconfirmed = {
    statementPointerTarget: "/recordDetails/interests/0",
    motivation: "commenting",
    description:
      "Not confirmed as current by the register: Wikidata gives no end date for this role, and the list of officers at UK Companies House does not name this person.",
  };
  const people = (relationship: Record<string, unknown>) =>
    extractConnectedPeople([
      entity("e1", "ACME PLC"),
      person("p1", "Jane Smith", {}, "Wikidata"),
      relationship,
    ]);

  it("does not list an unconfirmed board member as current", () => {
    const [p] = people({ ...rel("r1", "e1", "p1", [board], "Wikidata"), annotations: [unconfirmed] });
    expect(p.roles[0].unconfirmed).toBe(true);
    expect(isCurrentConnection(p)).toBe(false);
  });

  it("keeps the person current for another role the note is not about", () => {
    const [p] = people({
      ...rel("r1", "e1", "p1", [board, { type: "shareholding" }], "Wikidata"),
      annotations: [unconfirmed],
    });
    expect(p.roles.map((r) => r.unconfirmed)).toEqual([true, undefined]);
    expect(isCurrentConnection(p)).toBe(true);
  });

  it("lists a role closed on the register's date as a former one", () => {
    const [p] = people(rel("r1", "e1", "p1", [{ ...board, endDate: "2024-04-15" }], "Wikidata"));
    expect(isCurrentConnection(p)).toBe(false);
  });

  it("lists a role only Wikidata gives, with no end date, as neither current nor former", () => {
    const noEndDate = { ...unconfirmed, description: "Wikidata records no end date for this role, and OpenCheck did not find this person." };
    const [p] = people({ ...rel("r1", "e1", "p1", [board], "Wikidata"), annotations: [noEndDate] });
    expect(p.roles[0].noEndDate).toBe(true);
    expect(isCurrentConnection(p)).toBe(false);
    expect(isNoEndDateConnection(p)).toBe(true);
  });

  it("keeps that person current for a role another source gives", () => {
    const noEndDate = { ...unconfirmed, description: "Wikidata records no end date for this role." };
    const [p] = people({
      ...rel("r1", "e1", "p1", [board, { type: "shareholding" }], "Wikidata"),
      annotations: [noEndDate],
    });
    expect(isCurrentConnection(p)).toBe(true);
    expect(isNoEndDateConnection(p)).toBe(false);
  });
});
