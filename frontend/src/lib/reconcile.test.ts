import { describe, it, expect } from "vitest";
import { reconcileBods, remapSignals, possiblySameAs, matchValue, givesNoMergeKey } from "./reconcile";
import matchCases from "./identifierMatchCases.json";
import { bodsToGraph } from "./bodsGraph";
import type { RiskSignal } from "./api";

type Stmt = Record<string, unknown>;

const LEI = "529900T8BM49AURSDO55";
const OWNER_LEI = "529900OWNER00ACME001"; // valid LEI shape (18 alnum + 2 digits)

// The same company asserted by two sources (different statementIds, same LEI),
// each with one owner, plus a person owner on the GLEIF copy.
function twoSourceBundle(): Stmt[] {
  return [
    {
      statementId: "gleif-acme",
      recordType: "entity",
      recordDetails: { name: "Acme Ltd", identifiers: [{ scheme: "XI-LEI", id: LEI }] },
      source: { description: "GLEIF" },
    },
    {
      statementId: "ch-acme",
      recordType: "entity",
      recordDetails: {
        name: "ACME LIMITED",
        identifiers: [
          { scheme: "GB-COH", id: "00102498" },
          { scheme: "XI-LEI", id: LEI },
        ],
      },
      source: { description: "Companies House" },
    },
    {
      statementId: "gleif-owner",
      recordType: "entity",
      recordDetails: { name: "Acme Holdings", identifiers: [{ scheme: "XI-LEI", id: OWNER_LEI }] },
      source: { description: "GLEIF" },
    },
    {
      statementId: "rel-gleif",
      recordType: "relationship",
      recordDetails: {
        subject: "gleif-acme",
        interestedParty: "gleif-owner",
        interests: [{ type: "shareholding" }],
      },
      source: { description: "GLEIF" },
    },
    // Companies House asserts the SAME ownership (owner→acme) — should dedupe.
    {
      statementId: "rel-ch",
      recordType: "relationship",
      recordDetails: {
        subject: "ch-acme",
        interestedParty: "gleif-owner",
        interests: [{ type: "shareholding" }],
      },
      source: { description: "Companies House" },
    },
  ];
}

describe("reconcileBods", () => {
  it("merges entity statements sharing an LEI into one canonical node", () => {
    const { statements, remap } = reconcileBods(twoSourceBundle());
    const entities = statements.filter((s) => s.recordType === "entity");
    // Acme's two copies collapse to one; the owner stays distinct → 2 entities.
    expect(entities).toHaveLength(2);
    const canonical = `recon:LEI:${LEI}`;
    expect(remap["gleif-acme"]).toBe(canonical);
    expect(remap["ch-acme"]).toBe(canonical);
    const merged = entities.find((e) => e.statementId === canonical)!;
    expect(merged).toBeDefined();
    // Identifiers from both copies are unioned (LEI + company number).
    const ids = (merged.recordDetails as Stmt).identifiers as Stmt[];
    expect(ids.map((i) => i.id)).toEqual(expect.arrayContaining([LEI, "00102498"]));
    // Provenance: both sources stamped.
    expect(merged._sources).toEqual(expect.arrayContaining(["GLEIF", "Companies House"]));
  });

  it("remaps relationship endpoints to the canonical id and dedupes the edge", () => {
    const { statements } = reconcileBods(twoSourceBundle());
    const rels = statements.filter((s) => s.recordType === "relationship");
    // The two identical ownership statements (one per source) collapse to one.
    expect(rels).toHaveLength(1);
    const rel = rels[0];
    const rd = rel.recordDetails as Stmt;
    expect(rd.subject).toBe(`recon:LEI:${LEI}`);
    // The owner is a singleton entity but still gets its own canonical id.
    expect(rd.interestedParty).toBe(`recon:LEI:${OWNER_LEI}`);
    // Both contributing sources are pooled on the surviving edge.
    expect(rel._sources).toEqual(expect.arrayContaining(["GLEIF", "Companies House"]));
  });

  it("names the network's subject on every statement by its canonical id (the declaration-subject phase)", () => {
    // Each source's statements name that source's own subject record; once
    // the two subject records merge, every party names the merged node.
    const bundle = twoSourceBundle().map((s) => ({
      ...s,
      declarationSubject: (s.source as Stmt).description === "GLEIF" ? "gleif-acme" : "ch-acme",
    }));
    const { statements } = reconcileBods(bundle);
    const canonical = `recon:LEI:${LEI}`;
    for (const s of statements) expect(s.declarationSubject).toBe(canonical);
  });

  it("merges a REG-<country> register number with the named register's number in that country", () => {
    // Ørsted, 24 Oct 2026: OpenAleph's three PSC-derived records carried
    // `REG-DK 36213728` and never joined GLEIF's `DK-CVR 36213728`, so the
    // canvas drew four Ørsteds. The REG- fallback is a register number in
    // that country (the backend test pins the country guard on the key).
    const bundle: Stmt[] = [
      {
        statementId: "gleif-orsted",
        recordType: "entity",
        recordDetails: {
          name: "Ørsted A/S",
          jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "XI-LEI", id: LEI }, { scheme: "DK-CVR", id: "36213728" }],
        },
        source: { description: "GLEIF" },
      },
      {
        statementId: "oa-orsted-1",
        recordType: "entity",
        recordDetails: {
          name: "Ørsted A/S",
          jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "REG-DK", id: "36213728" }],
        },
        source: { description: "OpenAleph" },
      },
      {
        statementId: "oa-orsted-2",
        recordType: "entity",
        recordDetails: { name: "Ørsted A/S", identifiers: [{ scheme: "REG-DK", id: "36213728" }] },
        source: { description: "OpenAleph" },
      },
    ];
    const { statements, remap } = reconcileBods(bundle);
    const entities = statements.filter((s) => s.recordType === "entity");
    expect(entities).toHaveLength(1);
    expect(remap["oa-orsted-1"]).toBe(remap["gleif-orsted"]);
    expect(remap["oa-orsted-2"]).toBe(remap["gleif-orsted"]);
  });

  it("joins a bare FtM REG number in a country the record itself lists", () => {
    // Bank Saderat PLC, 23 Nov 2026: OpenAleph's sanctions-list records file
    // `01126618` with Iran and the UK, so the number stays bare `REG`. It
    // joins the UK register's number because the record names the UK in an
    // address; a Companies House bare REG is never read from an address.
    const bundle: Stmt[] = [
      {
        statementId: "ch-saderat",
        recordType: "entity",
        recordDetails: {
          name: "BANK SADERAT PLC",
          jurisdiction: { code: "GB" },
          identifiers: [{ scheme: "GB-COH", id: "01126618" }],
        },
        source: { description: "UK Companies House", opencheckSourceId: "companies_house" },
      },
      {
        statementId: "oa-ofac",
        recordType: "entity",
        recordDetails: {
          name: "BANK SADERAT PLC",
          jurisdiction: { code: "IR" },
          addresses: [
            { type: "alternative", address: "Tehran", country: { code: "IR" } },
            { type: "alternative", address: "5 Lothbury, London", country: { code: "GB" } },
          ],
          identifiers: [{ scheme: "REG", id: "01126618" }],
        },
        source: { description: "OpenAleph", opencheckSourceId: "openaleph" },
      },
      {
        statementId: "ch-officer",
        recordType: "entity",
        recordDetails: {
          name: "SOME HOLDINGS SA",
          jurisdiction: { code: "GB" },
          identifiers: [{ scheme: "REG", id: "01126618" }],
        },
        source: { description: "UK Companies House", opencheckSourceId: "companies_house" },
      },
    ];
    const { remap } = reconcileBods(bundle.slice(0, 2));
    expect(remap["oa-ofac"]).toBe(remap["ch-saderat"]);
    const officerOnly = reconcileBods([bundle[0], bundle[2]]);
    expect(officerOnly.remap["ch-officer"]).not.toBe(officerOnly.remap["ch-saderat"]);
  });

  it("names a merged company as the official register does, whatever the order", () => {
    const party = (statementId: string, name: string, type: string): Stmt => ({
      statementId,
      recordType: "entity",
      recordDetails: { name, identifiers: [{ scheme: "REG-IR", id: "38077" }] },
      source: { type: [type], description: statementId },
    });
    const os = party("os", "בנק מלת", "thirdParty");
    const ch = party("ch", "Bank Mellat", "officialRegister");
    for (const bundle of [[os, ch], [ch, os]]) {
      const [merged] = reconcileBods(bundle).statements;
      expect((merged.recordDetails as Stmt).name).toBe("Bank Mellat");
    }
  });

  it("produces a graph where the merged node carries both sources", () => {
    const { statements } = reconcileBods(twoSourceBundle());
    const model = bodsToGraph(statements);
    const acme = model.nodes.find((n) => n.id === `recon:LEI:${LEI}`)!;
    expect(acme).toBeDefined();
    expect(acme.sources.sort()).toEqual(["Companies House", "GLEIF"]);
    // One ownership edge, pooling both sources.
    const ownEdges = model.edges.filter((e) => e.target === acme.id);
    expect(ownEdges).toHaveLength(1);
    expect(ownEdges[0].sources.sort()).toEqual(["Companies House", "GLEIF"]);
  });

  it("does not merge entities with different identifiers", () => {
    const { statements } = reconcileBods([
      {
        statementId: "a",
        recordType: "entity",
        recordDetails: { name: "A", identifiers: [{ scheme: "GB-COH", id: "111" }] },
        source: { description: "S1" },
      },
      {
        statementId: "b",
        recordType: "entity",
        recordDetails: { name: "B", identifiers: [{ scheme: "GB-COH", id: "222" }] },
        source: { description: "S2" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("merges a national reg. number tagged with different schemes by jurisdiction", () => {
    // Real Novo Nordisk case: DK company no. 24256790 arrives as scheme ""
    // (GLEIF), DK-COA (OpenCorporates) and DK-CVR (CVR) — no shared LEI on the
    // CVR copy, so only a jurisdiction+value key collapses them.
    const { statements } = reconcileBods([
      {
        statementId: "gleif",
        recordType: "entity",
        recordDetails: {
          name: "NOVO NORDISK A/S",
          jurisdiction: { code: "DK" },
          identifiers: [
            { id: "549300DAQ1CVT6CXN342", scheme: "XI-LEI" },
            { id: "24256790", scheme: "" },
          ],
        },
        source: { description: "GLEIF" },
      },
      {
        statementId: "cvr",
        recordType: "entity",
        recordDetails: {
          name: "NOVO NORDISK A/S",
          jurisdiction: { code: "DK" },
          identifiers: [{ id: "24256790", scheme: "DK-CVR" }],
        },
        source: { description: "CVR" },
      },
    ]);
    const entities = statements.filter((s) => s.recordType === "entity");
    expect(entities).toHaveLength(1);
    expect(entities[0]._sources).toEqual(expect.arrayContaining(["GLEIF", "CVR"]));
  });

  it("does not merge on a shared VAT number alone, which keeps its place in the identifiers", () => {
    // A VAT group files one number for every member (the VAT-group ticket,
    // 3 Dec 2026): a shared VAT number is no evidence of one company.
    const { statements } = reconcileBods([
      {
        statementId: "g", recordType: "entity",
        recordDetails: { name: "Müller GmbH", jurisdiction: { code: "DE" },
          identifiers: [{ scheme: "XI-VAT", id: "DE123456789" }] },
        source: { description: "GLEIF" },
      },
      {
        statementId: "o", recordType: "entity",
        recordDetails: { name: "MULLER GMBH", jurisdiction: { code: "DE" },
          identifiers: [{ scheme: "XI-VAT", id: "DE123456789" }] },
        source: { description: "OpenCorporates" },
      },
    ]);
    const entities = statements.filter((s) => s.recordType === "entity");
    expect(entities).toHaveLength(2);
    for (const e of entities) {
      const ids = (e.recordDetails as { identifiers: { scheme: string }[] }).identifiers;
      expect(ids.map((i) => i.scheme)).toContain("XI-VAT");
    }
  });

  it("keeps the members of an Estonian VAT group apart (one KMKR number, three companies)", () => {
    const member = (sid: string, name: string, code: string) => ({
      statementId: sid, recordType: "entity",
      recordDetails: { name, jurisdiction: { code: "EE" },
        identifiers: [
          { scheme: "EE-ARIREGISTER", id: code },
          { scheme: "EE-KMKR", id: "EE100530247" },
        ] },
      source: { description: "Estonian e-Business Register" },
    });
    const { statements } = reconcileBods([
      member("pank", "AS LHV Pank", "10539549"),
      member("finance", "AS LHV Finance", "12280528"),
      member("group", "AS LHV Group", "11098261"),
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(3);
  });

  it("still merges two records of one company that also share a VAT number", () => {
    const { statements } = reconcileBods([
      {
        statementId: "a", recordType: "entity",
        recordDetails: { name: "AS LHV Pank", jurisdiction: { code: "EE" },
          identifiers: [{ scheme: "EE-ARIREGISTER", id: "10539549" },
            { scheme: "EE-KMKR", id: "EE100530247" }] },
        source: { description: "Estonian e-Business Register" },
      },
      {
        statementId: "b", recordType: "entity",
        recordDetails: { name: "AS LHV Pank", jurisdiction: { code: "EE" },
          identifiers: [{ scheme: "RA000181", id: "10539549" }] },
        source: { description: "GLEIF" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("gives no merge key to tax, VAT or industry schemes, but does to register keys", () => {
    for (const s of ["EE-KMKR", "XI-VAT", "AT-UID", "PL-NIP", "US-EIN", "FI-TOL", "NACE2"]) {
      expect(givesNoMergeKey(s)).toBe(true);
    }
    for (const s of ["PE-RUC", "CL-RUT", "RU-INN", "US-SEC-CIK", "NZ-NZBN", "BN-ROC", ""]) {
      expect(givesNoMergeKey(s)).toBe(false);
    }
  });

  it("does not merge a VAT number that collides with a company number (same jurisdiction)", () => {
    // Coincidental bare-value collision across identifier TYPES must not merge.
    const { statements } = reconcileBods([
      {
        statementId: "a", recordType: "entity",
        recordDetails: { name: "Alpha A/S", jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "DK-CVR", id: "12345678" }] },
        source: { description: "CVR" },
      },
      {
        statementId: "b", recordType: "entity",
        recordDetails: { name: "Beta A/S", jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "DK-VAT", id: "12345678" }] },
        source: { description: "GLEIF" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  // ── Identifier-TYPE collision guards (issue #25, item 1) ─────────────────
  // The jurisdiction bridge is whitelist-gated to national-register schemes:
  // a tax / VAT / CIK number that coincidentally equals a different entity's
  // company number in the same jurisdiction must never merge them.

  it("does not merge a Polish tax id (PL-NIP) with a same-digits register number (PL-KRS)", () => {
    // NIP and KRS are both 10 bare digits — the canonical cross-type collision.
    const { statements } = reconcileBods([
      {
        statementId: "krs", recordType: "entity",
        recordDetails: { name: "Spółka Jedna", jurisdiction: { code: "PL" },
          identifiers: [{ scheme: "PL-KRS", id: "0000123456" }] },
        source: { description: "KRS" },
      },
      {
        statementId: "nip", recordType: "entity",
        recordDetails: { name: "Spółka Druga", jurisdiction: { code: "PL" },
          identifiers: [{ scheme: "PL-NIP", id: "0000123456" }] },
        source: { description: "OpenCorporates" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("does not merge a US SEC CIK with a same-digits state registration number", () => {
    const { statements } = reconcileBods([
      {
        statementId: "cik", recordType: "entity",
        recordDetails: { name: "Listed Corp", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "US-SEC-CIK", id: "313807" }] },
        source: { description: "SEC EDGAR" },
      },
      {
        statementId: "state", recordType: "entity",
        // Unschemed number from GLEIF registeredAs — a state registry number.
        recordDetails: { name: "Unrelated LLC", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "", id: "313807" }] },
        source: { description: "GLEIF" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("does not bridge AT-UID (a VAT scheme that doesn't contain the string 'VAT')", () => {
    const { statements } = reconcileBods([
      {
        statementId: "fb", recordType: "entity",
        recordDetails: { name: "Alpen GmbH", jurisdiction: { code: "AT" },
          identifiers: [{ scheme: "AT-FB", id: "123456" }] },
        source: { description: "Firmenbuch" },
      },
      {
        statementId: "uid", recordType: "entity",
        recordDetails: { name: "Anders GmbH", jurisdiction: { code: "AT" },
          identifiers: [{ scheme: "AT-UID", id: "123456" }] },
        source: { description: "OpenCorporates" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("bridges the same register number under different register labels (CA-CORP ↔ CA-CC)", () => {
    // Verified live on Canada Basketball: Corporations Canada emitted CA-CORP
    // and OpenCorporates passes through CA-CC — same number, same entity.
    // Since Phase 257 both write CA-CC, but a saved report or an older export
    // still carries CA-CORP, so the two labels must keep bridging. The
    // non-register denylist must not break this (a whitelist would have).
    const { statements } = reconcileBods([
      {
        statementId: "cc-corp", recordType: "entity",
        recordDetails: { name: "CANADA BASKETBALL", jurisdiction: { code: "CA" },
          identifiers: [{ scheme: "CA-CORP", id: "0343587" }] },
        source: { description: "Corporations Canada" },
      },
      {
        statementId: "oc", recordType: "entity",
        recordDetails: { name: "CANADA BASKETBALL", jurisdiction: { code: "CA" },
          identifiers: [{ scheme: "CA-CC", id: "0343587" }] },
        source: { description: "OpenCorporates" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("does not bridge CA-BN (tax) but keeps NZ-NZBN (register) — segment matching, not substring", () => {
    const { statements } = reconcileBods([
      // CA-BN vs CA-CC same digits → must NOT merge ("BN" segment is tax).
      {
        statementId: "ca-corp", recordType: "entity",
        recordDetails: { name: "Maple Corp", jurisdiction: { code: "CA" },
          identifiers: [{ scheme: "CA-CC", id: "1067752" }] },
        source: { description: "Corporations Canada" },
      },
      {
        statementId: "ca-bn", recordType: "entity",
        recordDetails: { name: "Other Corp", jurisdiction: { code: "CA" },
          identifiers: [{ scheme: "CA-BN", id: "1067752" }] },
        source: { description: "OpenCorporates" },
      },
      // NZ-NZBN vs unschemed same digits → MUST merge (NZBN is the register
      // number; the "BN" rule must not substring-match it).
      {
        statementId: "nz-reg", recordType: "entity",
        recordDetails: { name: "Kiwi Ltd", jurisdiction: { code: "NZ" },
          identifiers: [{ scheme: "NZ-NZBN", id: "9429000000000" }] },
        source: { description: "NZ Companies" },
      },
      {
        statementId: "nz-gleif", recordType: "entity",
        recordDetails: { name: "KIWI LIMITED", jurisdiction: { code: "NZ" },
          identifiers: [{ scheme: "", id: "9429000000000" }] },
        source: { description: "GLEIF" },
      },
    ]);
    const ents = statements.filter((s) => s.recordType === "entity");
    // 4 raw → 3: the NZ pair merges, the CA pair stays apart.
    expect(ents).toHaveLength(3);
  });

  it("still bridges an unschemed registeredAs number to its register scheme", () => {
    // The whitelist must not break the bridge's purpose: "" (GLEIF) ↔ DK-CVR.
    const { statements } = reconcileBods([
      {
        statementId: "gleif", recordType: "entity",
        recordDetails: { name: "Novo Nordisk A/S", jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "", id: "24256790" }] },
        source: { description: "GLEIF" },
      },
      {
        statementId: "cvr", recordType: "entity",
        recordDetails: { name: "NOVO NORDISK A/S", jurisdiction: { code: "DK" },
          identifiers: [{ scheme: "DK-CVR", id: "24256790" }] },
        source: { description: "CVR" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("bridges a GLEIF RA-code scheme exactly as it bridged the blank one (Phase 239)", () => {
    // The GLEIF mapper now names an unmapped authority by its RA code rather
    // than leaving the scheme blank; the same number must still meet the
    // register's own record.
    const { statements } = reconcileBods([
      {
        statementId: "gleif", recordType: "entity",
        recordDetails: { name: "Equinor ASA", jurisdiction: { code: "NO" },
          identifiers: [{ scheme: "RA000473", id: "923609016" }] },
        source: { description: "GLEIF" },
      },
      {
        statementId: "brreg", recordType: "entity",
        recordDetails: { name: "EQUINOR ASA", jurisdiction: { code: "NO" },
          identifiers: [{ scheme: "NO-BRC", id: "923609016" }] },
        source: { description: "Brønnøysund Register Centre" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("identical scheme+value still merges even for non-register schemes", () => {
    // Scheme-scoped merging is untouched by the bridge whitelist: two sources
    // asserting the SAME US-SEC-CIK are the same entity.
    const { statements } = reconcileBods([
      {
        statementId: "a", recordType: "entity",
        recordDetails: { name: "Listed Corp", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "US-SEC-CIK", id: "313807" }] },
        source: { description: "SEC EDGAR" },
      },
      {
        statementId: "b", recordType: "entity",
        recordDetails: { name: "Listed Corp.", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "US-SEC-CIK", id: "313807" }] },
        source: { description: "Wikirate" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("merges a zero-padded SEC CIK with the unpadded one (MCP testing, 7 Nov 2026)", () => {
    // Eli Lilly: Wikirate files CIK 0000059478 with the LEI; SEC EDGAR's own
    // record of the issuer files 59478 and no LEI. One company.
    const { statements } = reconcileBods([
      {
        statementId: "wikirate", recordType: "entity",
        recordDetails: { name: "Eli Lilly & Co", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "XI-LEI", id: "FRDRIPF3EKNDJ2CQJL29" }, { scheme: "US-SEC-CIK", id: "0000059478" }] },
        source: { description: "Wikirate" },
      },
      {
        statementId: "sec", recordType: "entity",
        recordDetails: { name: "ELI LILLY AND COMPANY", jurisdiction: { code: "US" },
          identifiers: [{ scheme: "US-SEC-CIK", id: "59478" }, { scheme: "CUSIP", id: "532457108" }] },
        source: { description: "SEC EDGAR" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(1);
  });

  it("keeps a Companies House number's leading zeros significant", () => {
    const { statements } = reconcileBods([
      {
        statementId: "a", recordType: "entity",
        recordDetails: { name: "A Ltd", jurisdiction: { code: "GB" }, identifiers: [{ scheme: "GB-COH", id: "00102498" }] },
        source: { description: "S1" },
      },
      {
        statementId: "b", recordType: "entity",
        recordDetails: { name: "B Ltd", jurisdiction: { code: "GB" }, identifiers: [{ scheme: "GB-COH", id: "102498" }] },
        source: { description: "S2" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it.each(matchCases.cases)("matchValue($scheme, $value) is $match", ({ scheme, value, match }) => {
    expect(matchValue(scheme, value)).toBe(match);
  });

  it("does not cross-merge same-value ids in different jurisdictions", () => {
    const { statements } = reconcileBods([
      {
        statementId: "dk",
        recordType: "entity",
        recordDetails: { name: "DK Co", jurisdiction: { code: "DK" }, identifiers: [{ id: "100", scheme: "DK-CVR" }] },
        source: { description: "S1" },
      },
      {
        statementId: "no",
        recordType: "entity",
        recordDetails: { name: "NO Co", jurisdiction: { code: "NO" }, identifiers: [{ id: "100", scheme: "NO-BRC" }] },
        source: { description: "S2" },
      },
    ]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("leaves persons and identifier-less entities untouched", () => {
    const { statements, remap } = reconcileBods([
      { statementId: "p1", recordType: "person", recordDetails: { name: "Jane" }, source: { description: "S1" } },
      { statementId: "e-noid", recordType: "entity", recordDetails: { name: "Mystery" }, source: { description: "S1" } },
    ]);
    expect(remap["p1"]).toBeUndefined();
    // identifier-less entity gets its own group (canonical = recon:<root>).
    const person = statements.find((s) => s.statementId === "p1");
    expect(person).toBeDefined();
    expect(person!._sources).toEqual(["S1"]);
  });
});

describe("remapSignals", () => {
  it("rewrites evidence statement ids onto the merged node", () => {
    const remap = { "gleif-acme": "recon:LEI:X", "ch-acme": "recon:LEI:X" };
    const signals = [
      { code: "SANCTIONED", evidence: { statement_id: "ch-acme" } },
    ] as unknown as RiskSignal[];
    const out = remapSignals(signals, remap);
    expect((out[0] as unknown as { evidence: { statement_id: string } }).evidence.statement_id).toBe(
      "recon:LEI:X"
    );
  });

  it("is a no-op when there is nothing to remap", () => {
    const signals = [{ code: "PEP", evidence: {} }] as unknown as RiskSignal[];
    expect(remapSignals(signals, {})).toBe(signals);
  });
});

describe("possiblySameAs", () => {
  const ent = (id: string, name: string, jur: string, date?: string): Stmt => ({
    statementId: id,
    recordType: "entity",
    recordDetails: {
      name,
      jurisdiction: { code: jur },
      ...(date ? { foundingDate: date } : {}),
      identifiers: [],
    },
  });

  it("flags same normalised name + jurisdiction (no shared id)", () => {
    const c = possiblySameAs([ent("a", "Acme Ltd", "GB", "1990-01-01"), ent("b", "ACME LTD.", "GB", "1990-06-02")]);
    expect(c).toHaveLength(1);
    expect([c[0].a, c[0].b].sort()).toEqual(["a", "b"]);
  });

  it("does not flag the same name in different jurisdictions", () => {
    expect(possiblySameAs([ent("a", "Acme Ltd", "GB"), ent("b", "Acme Ltd", "US")])).toHaveLength(0);
  });

  it("does not flag distinct same-name entities incorporated in different years (tiebreaker)", () => {
    expect(possiblySameAs([ent("a", "Acme Ltd", "GB", "1990-01-01"), ent("b", "Acme Ltd", "GB", "2005-01-01")])).toHaveLength(0);
  });

  it("treats a missing founding date as compatible", () => {
    expect(possiblySameAs([ent("a", "Acme Ltd", "GB", "1990"), ent("b", "Acme Ltd", "GB")])).toHaveLength(1);
  });

  it("does not flag genuinely different names (Alpha vs Beta)", () => {
    expect(possiblySameAs([
      ent("a", "BP Exploration (Alpha) Limited", "GB", "1990"),
      ent("b", "BP Exploration (Beta) Limited", "GB", "1990"),
    ])).toHaveLength(0);
  });

  it("flags two same-name entities that reconcileBods kept separate (different LEIs)", () => {
    const lei1 = "529900T8BM49AURSDO55";
    const lei2 = "213800LH1BZH3DI6G760";
    const { statements } = reconcileBods([
      {
        statementId: "x", recordType: "entity",
        recordDetails: { name: "Globex Holdings", jurisdiction: { code: "FR" }, foundingDate: "2001",
          identifiers: [{ scheme: "XI-LEI", id: lei1 }] },
        source: { description: "GLEIF" },
      },
      {
        statementId: "y", recordType: "entity",
        recordDetails: { name: "GLOBEX HOLDINGS", jurisdiction: { code: "FR" }, foundingDate: "2001",
          identifiers: [{ scheme: "XI-LEI", id: lei2 }] },
        source: { description: "OpenCorporates" },
      },
    ]);
    // different LEIs -> two canonical nodes; same name+jurisdiction+year -> a candidate
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
    expect(possiblySameAs(statements)).toHaveLength(1);
  });
});

// ---------------------------------------------------------------------------
// People — merged on name AND date of birth, never either alone (Phase 195)
//
// OpenCorporates mirrors Companies House, so when its officers started
// arriving every UK board came through twice. Measured on Lloyds Bank PLC's 16
// serving officers: name tokens alone matched 16 of 16, date of birth alone 15
// of 16, both together 16 of 16. The two registers write the same person
// differently — "BENNETT, Kelly Brian" and "KELLY BRIAN BENNETT" — which is
// why the key compares token sets rather than strings.
// ---------------------------------------------------------------------------

function person(
  id: string,
  fullName: string,
  birthDate: string | undefined,
  source: string,
  extra: Record<string, unknown> = {},
): Stmt {
  return {
    statementId: id,
    recordType: "person",
    recordDetails: {
      personType: "knownPerson",
      names: [{ type: "legal", fullName }],
      ...(birthDate ? { birthDate } : {}),
      ...extra,
    },
    source: { description: source },
  };
}

describe("reconcileBods — people", () => {
  it("merges the same person written two ways by two registers", () => {
    const { statements, remap } = reconcileBods([
      person("ch-p", "BENNETT, Kelly Brian", "1968-04", "Companies House"),
      person("oc-p", "KELLY BRIAN BENNETT", "1968-04", "OpenCorporates"),
    ]);

    const people = statements.filter((s) => s.recordType === "person");
    expect(people).toHaveLength(1);
    expect(remap["ch-p"]).toBe(remap["oc-p"]);
    // Provenance becomes corroboration, exactly as it does for entities.
    expect((people[0]._sources as string[]).sort()).toEqual([
      "Companies House",
      "OpenCorporates",
    ]);
  });

  it("keeps both names, and every source's annotations", () => {
    const { statements } = reconcileBods([
      {
        ...person("ch-p", "BENNETT, Kelly Brian", "1968-04", "Companies House"),
        annotations: [{ motivation: "identifying", description: "Grouped on officer id abc123" }],
      },
      person("oc-p", "KELLY BRIAN BENNETT", "1968-04", "OpenCorporates"),
    ]);

    const p = statements.find((s) => s.recordType === "person")!;
    const names = (p.recordDetails as Stmt).names as Stmt[];
    expect(names.map((n) => n.fullName)).toEqual([
      "BENNETT, Kelly Brian",
      "KELLY BRIAN BENNETT",
    ]);
    expect((p.annotations as Stmt[])[0].description).toContain("abc123");
  });

  it("refuses a name-only match — the merge this file has always refused", () => {
    const { statements } = reconcileBods([
      person("a", "JOHN SMITH", undefined, "Companies House"),
      person("b", "JOHN SMITH", undefined, "OpenCorporates"),
    ]);
    expect(statements.filter((s) => s.recordType === "person")).toHaveLength(2);
  });

  it("refuses a date-of-birth-only match", () => {
    const { statements } = reconcileBods([
      person("a", "JOHN SMITH", "1968-04", "Companies House"),
      person("b", "JANE JONES", "1968-04", "OpenCorporates"),
    ]);
    expect(statements.filter((s) => s.recordType === "person")).toHaveLength(2);
  });

  it("refuses to merge on a year alone, which BODS legitimately publishes", () => {
    const { statements } = reconcileBods([
      person("a", "JOHN SMITH", "1968", "Companies House"),
      person("b", "SMITH, John", "1968", "OpenCorporates"),
    ]);
    expect(statements.filter((s) => s.recordType === "person")).toHaveLength(2);
  });

  it("does not merge two people who share a name and differ by a month", () => {
    const { statements } = reconcileBods([
      person("a", "JOHN SMITH", "1968-04", "Companies House"),
      person("b", "JOHN SMITH", "1968-05", "OpenCorporates"),
    ]);
    expect(statements.filter((s) => s.recordType === "person")).toHaveLength(2);
  });

  it("ignores a title the register printed in front of the name", () => {
    const { statements } = reconcileBods([
      person("a", "Mr Kelly Brian Bennett", "1968-04", "Companies House"),
      person("b", "BENNETT, Kelly Brian", "1968-04", "OpenCorporates"),
    ]);
    expect(statements.filter((s) => s.recordType === "person")).toHaveLength(1);
  });

  it("leaves a person nobody else describes with their own statementId", () => {
    const { statements, remap } = reconcileBods([
      person("officer-abc123", "BENNETT, Kelly Brian", "1968-04", "Companies House"),
    ]);
    expect(statements[0].statementId).toBe("officer-abc123");
    expect(remap["officer-abc123"]).toBeUndefined();
  });

  it("points both registers' appointments at the one person", () => {
    const { statements } = reconcileBods([
      { statementId: "co", recordType: "entity", recordDetails: { name: "Acme", identifiers: [{ scheme: "GB-COH", id: "00102498" }] }, source: { description: "Companies House" } },
      person("ch-p", "BENNETT, Kelly Brian", "1968-04", "Companies House"),
      person("oc-p", "KELLY BRIAN BENNETT", "1968-04", "OpenCorporates"),
      { statementId: "r1", recordType: "relationship", recordDetails: { subject: "co", interestedParty: "ch-p", interests: [{ type: "seniorManagingOfficial" }] }, source: { description: "Companies House" } },
      { statementId: "r2", recordType: "relationship", recordDetails: { subject: "co", interestedParty: "oc-p", interests: [{ type: "seniorManagingOfficial" }] }, source: { description: "OpenCorporates" } },
    ]);

    const people = statements.filter((s) => s.recordType === "person");
    const rels = statements.filter((s) => s.recordType === "relationship");
    expect(people).toHaveLength(1);
    // Same subject, same party, same interest type: one edge, two sources.
    expect(rels).toHaveLength(1);
    expect((rels[0]._sources as string[]).sort()).toEqual([
      "Companies House",
      "OpenCorporates",
    ]);
  });

  it("carries a risk signal on either source's person onto the merged node", () => {
    const { remap } = reconcileBods([
      person("ch-p", "BENNETT, Kelly Brian", "1968-04", "Companies House"),
      person("oc-p", "KELLY BRIAN BENNETT", "1968-04", "OpenCorporates"),
    ]);
    const signals = [
      { code: "PEP", evidence: { statement_id: "oc-p" } } as unknown as RiskSignal,
    ];
    const out = remapSignals(signals, remap);
    expect((out[0].evidence as Record<string, unknown>).statement_id).toBe(remap["oc-p"]);
  });
});

describe("reconcileBods — a shorter name inside a fuller one (Phase 250)", () => {
  // Shell PLC's FullCheck, 25 Sept 2026: Wikidata's "Andrew Mackenzie" and
  // "Wael Sawan" drew beside Companies House's "MACKENZIE, Andrew Stewart"
  // and "SAWAN, Wael (W.)". Wikidata now publishes P569; the birth months
  // below are what Wikidata and Companies House hold for them.
  const people = (stmts: Stmt[]) => reconcileBods(stmts).statements.filter((s) => s.recordType === "person");

  it("folds Wikidata's short name into the register's fuller one", () => {
    const out = people([
      person("ch-am", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("oc-am", "ANDREW STEWART MACKENZIE", "1956-12", "OpenCorporates"),
      person("wd-am", "Andrew Mackenzie", "1956-12-20", "Wikidata"),
      person("ch-ws", "SAWAN, Wael (W.)", "1974-07", "UK Companies House"),
      person("wd-ws", "Wael Sawan", "1974-07", "Wikidata"),
    ]);
    expect(out).toHaveLength(2);
    const am = out.find((p) => (p._sources as string[]).includes("OpenCorporates"))!;
    expect((am._sources as string[]).sort()).toEqual(["OpenCorporates", "UK Companies House", "Wikidata"]);
  });

  it("still needs the birth month on both sides", () => {
    expect(people([
      person("ch", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("wd", "Andrew Mackenzie", undefined, "Wikidata"),
    ])).toHaveLength(2);
    expect(people([
      person("ch", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("wd", "Andrew Mackenzie", "1956", "Wikidata"),
    ])).toHaveLength(2);
    expect(people([
      person("ch", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("wd", "Andrew Mackenzie", "1956-11-02", "Wikidata"),
    ])).toHaveLength(2);
  });

  it("joins neither when the short name fits two fuller ones", () => {
    expect(people([
      person("a", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("b", "MACKENZIE, Andrew James", "1956-12", "UK Companies House"),
      person("wd", "Andrew Mackenzie", "1956-12-20", "Wikidata"),
    ])).toHaveLength(3);
  });

  it("does not fold a one-token name", () => {
    expect(people([
      person("ch", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("wd", "Mackenzie", "1956-12", "Wikidata"),
    ])).toHaveLength(2);
  });

  it("does not fold names that only overlap", () => {
    expect(people([
      person("ch", "MACKENZIE, Andrew Stewart", "1956-12", "UK Companies House"),
      person("wd", "Andrew Mackenzie Smith", "1956-12", "Wikidata"),
    ])).toHaveLength(2);
  });
});

describe("reconcileBods — a match OpenCheck made, not an identifier (EITI)", () => {
  // PT Pertamina (Persero), 2026-09-10: the EITI Company Assessment statement
  // asserts no identifier and no jurisdiction, so it floated as a second node.
  const PERTAMINA = "254900NDAKGNZ2IBBL45";
  const eiti = (lei = PERTAMINA, identifiers: Stmt[] = []): Stmt => ({
    statementId: "eiti-pertamina",
    recordType: "entity",
    recordDetails: { name: "PT Pertamina (Persero)", identifiers },
    annotations: [
      {
        statementPointerTarget: "/recordDetails",
        motivation: "identifying",
        description: `OpenCheck links this EITI record to LEI ${lei}.`,
        url: `https://search.gleif.org/#/record/${lei}`,
      },
    ],
    source: { description: "EITI Company Assessment" },
  });
  const gleif: Stmt = {
    statementId: "gleif-pertamina",
    recordType: "entity",
    recordDetails: {
      name: "Pt Pertamina (Persero)",
      entityType: { type: "registeredEntity" },
      jurisdiction: { name: "Indonesia", code: "ID" },
      identifiers: [{ scheme: "XI-LEI", id: PERTAMINA }],
    },
    source: { description: "GLEIF" },
  };
  const gem: Stmt = {
    statementId: "gem-pertamina",
    recordType: "entity",
    recordDetails: {
      name: "PT Pertamina (Persero) PT",
      identifiers: [
        { scheme: "GEM-ENTITY", id: "E100000000538" },
        { scheme: "XI-LEI", id: PERTAMINA },
      ],
    },
    source: { description: "Global Energy Monitor / Climate TRACE" },
  };

  it("joins the node that asserts the LEI — one Pertamina, not two", () => {
    const { statements, remap } = reconcileBods([gleif, eiti(), gem]);
    const entities = statements.filter((s) => s.recordType === "entity");
    expect(entities).toHaveLength(1);
    expect(remap["eiti-pertamina"]).toBe(`recon:LEI:${PERTAMINA}`);
  });

  it("records EITI as a matched source, apart from the sources that assert the LEI", () => {
    const [node] = reconcileBods([eiti(), gleif, gem]).statements;
    expect(node._sources).toEqual(["GLEIF", "Global Energy Monitor / Climate TRACE"]);
    expect(node._matchedSources).toEqual(["EITI Company Assessment"]);
  });

  it("never lets the matched statement name, type or locate the node, even listed first", () => {
    const [node] = reconcileBods([eiti(), gleif]).statements;
    const d = node.recordDetails as Stmt;
    expect(d.name).toBe("Pt Pertamina (Persero)");
    expect(d.jurisdiction).toEqual({ name: "Indonesia", code: "ID" });
    expect(node.source).toEqual({ description: "GLEIF" });
  });

  it("the graph shows the match as provenance but does not count it as corroboration", () => {
    const model = bodsToGraph(reconcileBods([gleif, eiti()]).statements as never);
    const [node] = model.nodes;
    expect(model.nodes).toHaveLength(1);
    expect(node.sources).toEqual(["GLEIF"]);
    expect(node.matchedSources).toEqual(["EITI Company Assessment"]);
  });

  it("stays its own node when nothing in the network asserts that LEI", () => {
    const other: Stmt = {
      ...gleif,
      statementId: "gleif-other",
      recordDetails: { name: "Other", identifiers: [{ scheme: "XI-LEI", id: LEI }] },
    };
    const { statements, remap } = reconcileBods([other, eiti()]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
    expect(remap["eiti-pertamina"]).not.toBe(`recon:LEI:${LEI}`);
    expect(statements.some((s) => s._matchedSources)).toBe(false);
  });

  it("is ignored on a statement that carries identifiers of its own", () => {
    // Its identifiers decide; an annotation never overrides them.
    const withOwn = eiti(PERTAMINA, [{ scheme: "XX-REG", id: "123" }]);
    const { statements } = reconcileBods([gleif, withOwn]);
    expect(statements.filter((s) => s.recordType === "entity")).toHaveLength(2);
  });

  it("reads only an identifying annotation with a GLEIF record URL", () => {
    const commenting = eiti();
    (commenting.annotations as Stmt[])[0].motivation = "commenting";
    const otherUrl = eiti();
    (otherUrl.annotations as Stmt[])[0].url = `https://example.org/record/${PERTAMINA}`;
    for (const s of [commenting, otherUrl]) {
      expect(reconcileBods([gleif, s]).statements.filter((x) => x.recordType === "entity")).toHaveLength(2);
    }
  });
});
