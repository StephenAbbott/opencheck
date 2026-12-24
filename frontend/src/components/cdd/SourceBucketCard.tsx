import { Suspense, useEffect, useId, useMemo, useState, useSyncExternalStore } from "react";
import { lazyWithRetry } from "../../lib/chunkLoad";
import { PanelBoundary } from "../ui/PanelBoundary";
import { deepen } from "../../lib/api";
import { estonianPersonHashOf } from "../../lib/estonianPerson";
import { NZ_PEOPLE_NOTE } from "../../lib/nzPerson";
import { CCEW_DIRECTORS_NOTE, ccewDirectorsNoteApplies } from "../../lib/charityCard";
import { EstonianPersonCompanies } from "./EstonianPersonCompanies";
import { EstonianLegalPersonRelations } from "./EstonianLegalPersonRelations";
import { estonianRegistryCodeOf } from "../../lib/legalPersonRelations";
import { chipEntries, entryDetails, type SourceDisclosure } from "../../lib/disclosureStatus";
import { DisclosureChips } from "./DisclosureChips";
import { groupHitsForDisplay, siblingNote } from "../../lib/hitGroups";
import { rowFinding } from "../../lib/sourceFinding";
import { readableDate, readableDatesIn } from "../../lib/readableDate";
import { latinNameOf, shownNameOf } from "../../lib/latinNames";
import {
  coverageNotes as findTenderNotes,
  dateLabel as findTenderDate,
  lotsLabel as findTenderLots,
  statusLabel as findTenderStatus,
  valueLabel as findTenderValue,
  type FindTenderRecord,
} from "../../lib/findTender";
import {
  ACCOUNTS_HEADING,
  ACCOUNTS_SOURCE_NOTE,
  brregAccountsFacts,
  brregAccountsOf,
  brregAccountsPdf,
} from "../../lib/brregAccounts";
import { readRegisterStatus, registerStatusLabel } from "../../lib/liveness";
import { chainSourceCaption, graphPartiesLabel } from "../../lib/vocab";
import { ActionChip, ActionLink, Chip, DataTile, RowList } from "../ui";
import { NoteBox, NoteButton, NoteRow, NoteSlot, useNote } from "../ui/Note";
import type {
  BodsBreakdown,
  BoAccessNotice,
  DeepenResponse,
  RiskSignal,
  SourceHit,
  SourceInfo,
} from "../../lib/api";
import { LISTS_OWN_LINKS, SOURCE_NOTES, rowLimits, sameName, shortSourceName } from "../../lib/sourceNotes";
import { RiskChip } from "../risk/RiskChip";
import { LivenessBadge, livenessTitle, type SourceLiveness } from "./LivenessBadge";
import {
  annotatedFieldCount,
  annotationsAt,
  asFiledText,
  asFiledToggleLabel,
  getAsFiled,
  setAsFiled,
  subscribeAsFiled,
} from "../../lib/annotations";
import { mergeSignals } from "../../lib/expand";
import { scopeCrossSourceSignals } from "../../lib/signalScope";
import { isRiskFinding } from "../../lib/signalKind";
import { useSavedReport } from "./savedReportContext";
import { NOT_DEEPENED_IN_SAVED, RAW_NOT_SAVED } from "../../lib/savedReport";
import { hitRegisterUrl, registerRecordUrl } from "../../lib/registerLinks";
import { declaredLine, filingOf, type DeclaredLine } from "../../lib/filingProvenance";
import {
  DOCUMENTS_NOTE,
  DOCUMENTS_SHOWN,
  documentLabel,
  documentMeta,
  documentsOf,
} from "../../lib/registerDocuments";
import { actionWords, dop, type DgcpAction } from "../../lib/dgcp";
import { BO_ACCESS_HEADING, boAccessLinkText, boAccessSentence } from "../../lib/boAccess";

// BodsGraphExplorer pulls in Cytoscape + cytoscape-dagre (~the bulk of the
// bundle) but only renders when a user clicks "Visualise". Code-split it so
// the initial page load never ships the graph engine.
const BodsGraphExplorer = lazyWithRetry(() => import("../BodsGraphExplorer"));

export interface SourceBucket {
  sourceId: string;
  sourceName: string;
  hits: SourceHit[];
  error?: string;
  /** EU/EEA beneficial ownership access notice for this register, if any. */
  boAccess?: BoAccessNotice | null;
}

// ---------------------------------------------------------------------
// BoAccessNote: the card's note says when a national register's beneficial
// ownership data is (or will soon be) open to certain groups only. The
// register it describes can be a different one (Ireland's RBO beside the CRO
// card), so the row names it. "What can be known", at the top of the report,
// says the same thing in view.
// ---------------------------------------------------------------------

function NoteLink({ href, children }: { href: string; children: React.ReactNode }) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className="text-oo-blue underline hover:text-oo-burst"
    >
      {children}
      <span className="sr-only"> (opens in new tab)</span>
    </a>
  );
}

function BoAccessNote({ notice }: { notice: BoAccessNotice }) {
  const { access_url, register_name, register_url } = notice;
  return (
    <NoteRow heading={BO_ACCESS_HEADING}>
      {register_name && register_url && (
        <>
          <NoteLink href={register_url}>{register_name}</NoteLink>.{" "}
        </>
      )}
      {boAccessSentence(notice)}
      {access_url && (
        <>
          {" "}
          <NoteLink href={access_url}>{boAccessLinkText(notice)}</NoteLink>
        </>
      )}
    </NoteRow>
  );
}

// ---------------------------------------------------------------------
// LicenseChip — small inline license badge
// ---------------------------------------------------------------------

function LicenseChip({ license }: { license: string }) {
  const nc = license.toLowerCase().includes("nc");
  const classes = nc
    ? "bg-amber-50 text-amber-800 border-amber-200"
    : "bg-emerald-50 text-emerald-700 border-emerald-200";
  return (
    <span
      className={`text-[11px] border rounded px-1.5 py-0.5 font-mono ${classes}`}
    >
      {license}
    </span>
  );
}

// ---------------------------------------------------------------------
// sourceEntityUrl — resolve the public URL for a source hit
// ---------------------------------------------------------------------

function sourceEntityUrl(sourceId: string, hit: SourceHit): string | null {
  // Phase 296: a national register's own page comes from the one register-link
  // table (lib/registerLinks.ts, mirrored from backend/opencheck/register_links.py)
  // and wins over an adapter's raw.link — several of those pointed at pages
  // that no longer show the company (ARES's or.justice.cz, the old Latvian
  // portal). A register the table has no per-company address for gets no
  // link here rather than a search page that renders empty.
  const registerUrl = hitRegisterUrl(sourceId, hit);
  if (registerUrl) return registerUrl;

  const raw = hit.raw;

  // Many adapters set raw.link directly
  if (typeof raw.link === "string" && raw.link) return raw.link;
  // cvr_denmark, sec_edgar use source_url
  if (typeof raw.source_url === "string" && raw.source_url) return raw.source_url;
  // opencorporates
  if (typeof raw.opencorporates_url === "string" && raw.opencorporates_url)
    return raw.opencorporates_url;
  // openaleph: raw.links.ui
  const rawLinks = raw.links as Record<string, unknown> | undefined;
  if (rawLinks && typeof rawLinks.ui === "string" && rawLinks.ui) return rawLinks.ui;

  // Source-specific construction from hit_id
  const id = hit.hit_id;
  switch (sourceId) {
    case "gleif":
    case "bods_gleif":
      return `https://search.gleif.org/#/record/${id}`;
    case "bods_uk_psc":
      return registerRecordUrl("companies_house", id);
    case "wikidata":
      return `https://www.wikidata.org/wiki/${(raw.qid as string) || id}`;
    case "opensanctions":
    case "everypolitician":
      return `https://www.opensanctions.org/entities/${id}`;
    case "sec_edgar": {
      const cik = (raw.cik as string) || id;
      return `https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=${cik}`;
    }
    case "ted_eu": {
      const notices = raw.notices as { url?: string }[] | undefined;
      return notices?.[0]?.url || "https://ted.europa.eu/";
    }
    case "chilecompra": {
      const records = raw.records as { url?: string }[] | undefined;
      return records?.[0]?.url || "https://www.mercadopublico.cl/";
    }
    case "find_tender_uk": {
      const records = raw.records as { url?: string }[] | undefined;
      return records?.find((r) => r.url)?.url || "https://www.find-tender.service.gov.uk/Search";
    }
    case "austender": {
      const contracts = raw.contracts as { url?: string }[] | undefined;
      return contracts?.[0]?.url || "https://www.tenders.gov.au/";
    }
    case "mtender_moldova": {
      const awards = raw.awards as { url?: string }[] | undefined;
      return awards?.[0]?.url || "https://mtender.gov.md/";
    }
    case "prozorro_ukraine": {
      const contracts = raw.contracts as { url?: string }[] | undefined;
      return contracts?.[0]?.url || "https://prozorro.gov.ua/";
    }
    case "kimdis_greece": {
      const contracts = raw.contracts as { url?: string }[] | undefined;
      return contracts?.[0]?.url || "https://cerpp.eprocurement.gov.gr/khmdhs-opendata/help";
    }
    case "dgcp_dominican": {
      const contracts = raw.contracts as { url?: string }[] | undefined;
      return (
        contracts?.[0]?.url ||
        (raw.link as string | undefined) ||
        "https://comunidad.comprasdominicana.gob.do/"
      );
    }
    case "bg_ppa": {
      const contracts = raw.contracts as { url?: string }[] | undefined;
      return (
        contracts?.[0]?.url ||
        (raw.link as string | undefined) ||
        "https://app.eop.bg/today/reporting/open-data"
      );
    }
    case "compras_gov_br":
      // No per-award page has a confirmed address (decision G): the portal.
      return (raw.link as string | undefined) || "https://www.gov.br/compras/pt-br";
    case "seao_quebec": {
      const awards = raw.awards as { url?: string }[] | undefined;
      return (
        awards?.find((a) => a.url)?.url ||
        (raw.link as string | undefined) ||
        "https://seao.gouv.qc.ca/"
      );
    }
    default:
      return null;
  }
}

// ---------------------------------------------------------------------
// BODS statement cards
// ---------------------------------------------------------------------

type BODSStmt = Record<string, unknown>;

function stmtStr(obj: unknown, ...keys: string[]): string {
  let cur: unknown = obj;
  for (const k of keys) {
    if (cur == null || typeof cur !== "object") return "";
    cur = (cur as Record<string, unknown>)[k];
  }
  return typeof cur === "string" ? cur : "";
}

function stmtArr(obj: unknown, key: string): unknown[] {
  if (obj == null || typeof obj !== "object") return [];
  const v = (obj as Record<string, unknown>)[key];
  return Array.isArray(v) ? v : [];
}

function IdentifierPill({ id }: { id: unknown }) {
  const scheme = stmtStr(id, "schemeName") || stmtStr(id, "scheme");
  const value = stmtStr(id, "id");
  if (!value) return null;
  return (
    <span className="inline-flex items-center gap-1 font-mono text-[10px] bg-white border border-oo-rule rounded px-1.5 py-0.5">
      {scheme && <span className="text-oo-muted">{scheme}:</span>}
      <span className="text-oo-ink">{value}</span>
    </span>
  );
}

/** Subscribes to the shared "as filed" setting (see lib/annotations). */
function useAsFiled(): boolean {
  return useSyncExternalStore(subscribeAsFiled, getAsFiled, getAsFiled);
}

/**
 * A field value that has something the register said behind it.
 *
 * When "as filed" is off this is exactly the previous rendering plus a dotted
 * underline, so the affordance is discoverable without being noisy. When on,
 * the register's words lead and OpenCheck's value follows in muted text —
 * never the other way round, because the whole point is to show whose
 * vocabulary you are reading.
 */
function AnnotatedValue({
  value,
  annotations,
}: {
  value: React.ReactNode;
  annotations: { description?: string }[];
}) {
  const asFiled = useAsFiled();
  const filed = asFiledText(annotations);
  if (!filed) return <>{value}</>;
  if (!asFiled) {
    return (
      <span className="underline decoration-dotted decoration-oo-muted/60 underline-offset-2">
        {value}
        <span className="sr-only"> — as filed: {filed}</span>
      </span>
    );
  }
  return (
    <span className="block">
      <span className="text-oo-ink">{filed}</span>
      <span className="block text-[10px] text-oo-muted mt-0.5">
        OpenCheck reads this as {value}
      </span>
    </span>
  );
}

function FieldRow({
  label,
  value,
  mono,
}: {
  label: string;
  value: React.ReactNode;
  mono?: boolean;
}) {
  if (!value && value !== 0) return null;
  return (
    <div className="flex gap-2 items-baseline min-w-0">
      <span className="text-[10px] text-oo-muted font-semibold uppercase tracking-wide whitespace-nowrap w-28 shrink-0">
        {label}
      </span>
      <span
        className={`text-[11px] text-oo-ink break-words min-w-0 ${mono ? "font-mono" : ""}`}
      >
        {value}
      </span>
    </div>
  );
}

/** The name in Latin letters, when the statement's own is in another script. */
function LatinNameRow({ stmt }: { stmt: BODSStmt }) {
  const latin = latinNameOf(stmt);
  if (!latin) return null;
  return (
    <FieldRow
      label="Latin letters"
      value={latin.basis === "transliteration" ? `${latin.name} (transliteration)` : latin.name}
    />
  );
}

function EntityStatementCard({ stmt }: { stmt: BODSStmt }) {
  const rd = (stmt.recordDetails ?? {}) as Record<string, unknown>;
  const name = stmtStr(rd, "name");
  const entityType = stmtStr(rd, "entityType", "type");
  // BODS v0.4 ``jurisdiction`` first. This read only v0.3's
  // ``incorporatedInJurisdiction`` until Phase 239, so every mapper writing
  // v0.4 drew an entity card with no jurisdiction row; the legacy key stays
  // for a saved report written before then.
  const jurisdiction =
    stmtStr(rd, "jurisdiction", "name") || stmtStr(rd, "incorporatedInJurisdiction", "name");
  const jurisdictionCode =
    stmtStr(rd, "jurisdiction", "code") || stmtStr(rd, "incorporatedInJurisdiction", "code");
  const foundingDate = stmtStr(rd, "foundingDate");
  // Register status (Phase 151): shown only when the register says the entity
  // has ended or is ending — "active" on every card would be noise, and the
  // absence of a terminal status is not a finding.
  const registerStatus = readRegisterStatus(stmt);
  const statusLabel = registerStatus ? registerStatusLabel(registerStatus) : null;
  const identifiers = stmtArr(rd, "identifiers");
  const addresses = stmtArr(rd, "addresses");
  const sourceDesc = stmtStr(stmt, "source", "description");
  const statementId = stmtStr(stmt, "statementId");
  // An Estonian legal person: every company the register records it in.
  const eeRegistryCode = estonianRegistryCodeOf(stmt);

  return (
    <div className="rounded-oo border border-blue-200 bg-blue-50/40 overflow-hidden">
      <div className="flex items-center justify-between gap-2 px-3 py-2 bg-blue-100/60 border-b border-blue-200">
        <span className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-blue-700">
          Entity
        </span>
        {entityType && (
          <span className="text-[10px] font-mono text-blue-600">{entityType}</span>
        )}
      </div>
      <div className="px-3 py-2.5 space-y-1.5">
        <FieldRow label="Name" value={name || <span className="text-oo-muted italic">unknown</span>} />
        <LatinNameRow stmt={stmt} />
        {(jurisdiction || jurisdictionCode) && (
          <FieldRow
            label="Jurisdiction"
            value={[jurisdiction, jurisdictionCode].filter(Boolean).join(" · ")}
          />
        )}
        {foundingDate && <FieldRow label="Founded" value={readableDate(foundingDate)} mono />}
        {statusLabel && (
          <FieldRow
            label="Register status"
            value={
              <span className={registerStatus?.liveness === "terminal" ? "text-red-700 font-semibold" : "text-oo-warn font-semibold"}>
                {statusLabel}
              </span>
            }
          />
        )}
        {identifiers.length > 0 && (
          <FieldRow
            label="Identifiers"
            value={
              <span className="flex flex-wrap gap-1">
                {identifiers.map((id, i) => (
                  <IdentifierPill key={i} id={id} />
                ))}
              </span>
            }
          />
        )}
        {addresses.map((addr, i) => {
          const addrStr = stmtStr(addr, "address");
          const addrType = stmtStr(addr, "type");
          const addrCountry = stmtStr(addr, "country", "name");
          const full = [addrStr, addrCountry].filter(Boolean).join(", ");
          if (!full) return null;
          return (
            <FieldRow
              key={i}
              label={`Address${addrType ? ` (${addrType})` : ""}`}
              value={full}
            />
          );
        })}
        {sourceDesc && <FieldRow label="Source" value={sourceDesc} />}
        {eeRegistryCode && <EstonianLegalPersonRelations code={eeRegistryCode} name={name || undefined} />}
        <details className="mt-1">
          <summary className="text-[10px] text-oo-muted cursor-pointer">
            Raw statement JSON —{" "}
            <span className="font-mono">
              {statementId ? statementId.slice(0, 28) + "…" : "Statement ID"}
            </span>
          </summary>
          <pre className="mt-1 text-[9px] font-mono bg-white border border-oo-rule rounded p-2 overflow-auto max-h-48">
            {JSON.stringify(stmt, null, 2)}
          </pre>
        </details>
      </div>
    </div>
  );
}

function PersonStatementCard({ stmt }: { stmt: BODSStmt }) {
  const rd = (stmt.recordDetails ?? {}) as Record<string, unknown>;
  const names = stmtArr(rd, "names");
  const fullName =
    names.length > 0 ? stmtStr(names[0], "fullName") : "";
  const personType = stmtStr(rd, "personType");
  const birthDate = stmtStr(rd, "birthDate");
  const nationalities = stmtArr(rd, "nationalities");
  const identifiers = stmtArr(rd, "identifiers");
  const sourceDesc = stmtStr(stmt, "source", "description");
  const statementId = stmtStr(stmt, "statementId");
  // The Estonian register's person key, from the Phase 255 annotation.
  const eePersonHash = estonianPersonHashOf(stmt);

  return (
    <div className="rounded-oo border border-violet-200 bg-violet-50/40 overflow-hidden">
      <div className="flex items-center justify-between gap-2 px-3 py-2 bg-violet-100/60 border-b border-violet-200">
        <span className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-violet-700">
          Person
        </span>
        {personType && (
          <span className="text-[10px] font-mono text-violet-600">{personType}</span>
        )}
      </div>
      <div className="px-3 py-2.5 space-y-1.5">
        <FieldRow label="Name" value={fullName || <span className="text-oo-muted italic">unknown</span>} />
        <LatinNameRow stmt={stmt} />
        {birthDate && (
          <FieldRow
            label="Born"
            value={
              <AnnotatedValue
                value={readableDate(birthDate)}
                annotations={annotationsAt(stmt, "recordDetails", "birthDate")}
              />
            }
            mono
          />
        )}
        {nationalities.length > 0 && (
          <FieldRow
            label="Nationality"
            value={nationalities
              .map((n) => stmtStr(n, "name") || stmtStr(n, "code"))
              .filter(Boolean)
              .join(", ")}
          />
        )}
        {identifiers.length > 0 && (
          <FieldRow
            label="Identifiers"
            value={
              <span className="flex flex-wrap gap-1">
                {identifiers.map((id, i) => (
                  <IdentifierPill key={i} id={id} />
                ))}
              </span>
            }
          />
        )}
        {sourceDesc && <FieldRow label="Source" value={sourceDesc} />}
        {eePersonHash && <EstonianPersonCompanies personHash={eePersonHash} name={fullName || undefined} />}
        <details className="mt-1">
          <summary className="text-[10px] text-oo-muted cursor-pointer">
            Raw statement JSON —{" "}
            <span className="font-mono">
              {statementId ? statementId.slice(0, 28) + "…" : "Statement ID"}
            </span>
          </summary>
          <pre className="mt-1 text-[9px] font-mono bg-white border border-oo-rule rounded p-2 overflow-auto max-h-48">
            {JSON.stringify(stmt, null, 2)}
          </pre>
        </details>
      </div>
    </div>
  );
}

function describeInterest(interest: unknown): string {
  const type = stmtStr(interest, "type");
  const doi = stmtStr(interest, "directOrIndirect");
  const share = (interest as Record<string, unknown>)?.share as
    | Record<string, unknown>
    | undefined;
  let parts: string[] = [];
  if (type) parts.push(type);
  if (doi) parts.push(doi);
  if (share) {
    const exact = share.exact;
    const min = share.minimum;
    const max = share.maximum;
    if (exact != null) parts.push(`${exact}%`);
    else if (min != null && max != null) parts.push(`${min}–${max}%`);
    else if (min != null) parts.push(`≥${min}%`);
  }
  return parts.join(" · ");
}

function stmtLabel(
  id: string,
  lookup: Map<string, BODSStmt>
): string {
  const s = lookup.get(id);
  if (!s) return id.slice(0, 16) + "…";
  const rd = (s.recordDetails ?? {}) as Record<string, unknown>;
  if (s.recordType === "entity") return shownNameOf(s, stmtStr(rd, "name")) || id.slice(0, 16) + "…";
  if (s.recordType === "person") {
    const names = stmtArr(rd, "names");
    return (names.length > 0 ? shownNameOf(s, stmtStr(names[0], "fullName")) : "") || id.slice(0, 16) + "…";
  }
  return id.slice(0, 16) + "…";
}

/** Which register filing declared (or ceased) the relationship, when the
 * source says — today Companies House PSCs (`lib/filingProvenance.ts`). */
function DeclaredRow({ label, line }: { label: string; line: DeclaredLine | null }) {
  if (!line) return null;
  return (
    <FieldRow
      label={label}
      value={
        <span>
          {line.text}
          {line.url && (
            <>
              {" ("}
              <a
                href={line.url}
                target="_blank"
                rel="noopener noreferrer"
                className="underline decoration-dotted underline-offset-2"
              >
                {line.linkText}
                <span className="sr-only"> (opens in new tab)</span>
              </a>
              {")"}
            </>
          )}
        </span>
      }
    />
  );
}

function RelationshipStatementCard({
  stmt,
  lookup,
}: {
  stmt: BODSStmt;
  lookup: Map<string, BODSStmt>;
}) {
  const rd = (stmt.recordDetails ?? {}) as Record<string, unknown>;
  const subjectId = stmtStr(rd, "subject");
  const interestedPartyId = stmtStr(rd, "interestedParty");
  const interests = stmtArr(rd, "interests");
  const statementDate = stmtStr(stmt, "statementDate");
  const sourceDesc = stmtStr(stmt, "source", "description");
  const statementId = stmtStr(stmt, "statementId");

  return (
    <div className="rounded-oo border border-teal-200 bg-teal-50/40 overflow-hidden">
      <div className="flex items-center justify-between gap-2 px-3 py-2 bg-teal-100/60 border-b border-teal-200">
        <span className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-teal-700">
          Ownership / Control
        </span>
        {statementDate && (
          <span className="text-[10px] font-mono text-teal-600">{readableDate(statementDate)}</span>
        )}
      </div>
      <div className="px-3 py-2.5 space-y-1.5">
        {subjectId && (
          <FieldRow
            label="Subject"
            value={stmtLabel(subjectId, lookup)}
          />
        )}
        {interestedPartyId && (
          <FieldRow
            label="Interested party"
            value={stmtLabel(interestedPartyId, lookup)}
          />
        )}
        {interests.length > 0 && (
          <FieldRow
            label="Interests"
            value={
              <span className="space-y-0.5 block">
                {interests.map((int, i) => {
                  const desc = describeInterest(int);
                  const details = readableDatesIn(stmtStr(int, "details"));
                  // The register's own nature-of-control code hangs off the
                  // interest's `type`, and a note on the figure (GEM's
                  // "imputed value") off its `share` — describeInterest
                  // renders both.
                  const anns = [
                    ...annotationsAt(stmt, "recordDetails", "interests", i, "type"),
                    ...annotationsAt(stmt, "recordDetails", "interests", i, "share"),
                  ];
                  return (
                    <span key={i} className="block">
                      <AnnotatedValue value={desc} annotations={anns} />
                      {details && (
                        <span className="text-oo-muted ml-1">({details})</span>
                      )}
                    </span>
                  );
                })}
              </span>
            }
          />
        )}
        <DeclaredRow label="Declared" line={declaredLine(filingOf(stmt))} />
        <DeclaredRow label="Ceased" line={declaredLine(filingOf(stmt, "cessation"))} />
        {sourceDesc && <FieldRow label="Source" value={sourceDesc} />}
        <details className="mt-1">
          <summary className="text-[10px] text-oo-muted cursor-pointer">
            Raw statement JSON —{" "}
            <span className="font-mono">
              {statementId ? statementId.slice(0, 28) + "…" : "Statement ID"}
            </span>
          </summary>
          <pre className="mt-1 text-[9px] font-mono bg-white border border-oo-rule rounded p-2 overflow-auto max-h-48">
            {JSON.stringify(stmt, null, 2)}
          </pre>
        </details>
      </div>
    </div>
  );
}

function BODSStatementCards({ statements }: { statements: BODSStmt[] }) {
  // Keyed by statementId and recordId: a v0.4 relationship names its parties
  // by recordId, and a publisher's own statements (MEIP) do not share the two.
  const lookup = new Map<string, BODSStmt>();
  for (const s of statements) {
    const sid = stmtStr(s, "statementId");
    if (sid) lookup.set(sid, s);
  }
  for (const s of statements) {
    const rid = stmtStr(s, "recordId");
    if (rid && !lookup.has(rid)) lookup.set(rid, s);
  }
  const asFiled = useAsFiled();
  // Only offer the toggle where there is something to toggle. Most sources
  // annotate nothing — a control that changes nothing is worse than none.
  const annotated = annotatedFieldCount(statements);

  return (
    <div className="space-y-2 mt-2">
      {annotated > 0 && (
        <div className="flex items-center justify-between gap-2 text-[10px]">
          <span className="text-oo-muted">
            {asFiled
              ? "Showing the register's own words"
              : "Dotted underline marks a value OpenCheck transformed"}
          </span>
          <button
            type="button"
            className="hover:text-oo-blue text-oo-muted underline underline-offset-2 shrink-0"
            aria-pressed={asFiled}
            onClick={() => setAsFiled(!asFiled)}
          >
            {asFiledToggleLabel(asFiled, annotated)}
          </button>
        </div>
      )}
      {statements.map((stmt, i) => {
        const type = stmtStr(stmt, "recordType");
        if (type === "entity")
          return <EntityStatementCard key={i} stmt={stmt} />;
        if (type === "person")
          return <PersonStatementCard key={i} stmt={stmt} />;
        if (type === "relationship")
          return (
            <RelationshipStatementCard key={i} stmt={stmt} lookup={lookup} />
          );
        return (
          <details key={i} className="text-[11px]">
            <summary className="text-oo-muted cursor-pointer">
              Raw statement JSON —{" "}
              <span className="font-mono">{type || "unknown"} statement</span>
            </summary>
            <pre className="mt-1 text-[9px] font-mono bg-white border border-oo-rule rounded p-2 overflow-auto max-h-48">
              {JSON.stringify(stmt, null, 2)}
            </pre>
          </details>
        );
      })}
    </div>
  );
}

// ---------------------------------------------------------------------
// DeepenBlock — shows BODS graph + statements + raw JSON
// showDiagram / showStatements / showJson control which sections render.
// ---------------------------------------------------------------------

export function DeepenBlock({
  detail,
  entityName,
  showDiagram = true,
  showStatements = true,
  showJson = true,
  subjectSignals = [],
}: {
  detail: DeepenResponse;
  entityName?: string;
  showDiagram?: boolean;
  showStatements?: boolean;
  showJson?: boolean;
  /** The lookup's top-level risk signals. Only the cross-source (`RELATED_*`)
   *  ones that land on a statement in THIS bundle are passed to the graph —
   *  see lib/signalScope.ts. Defaults to none, so a call site that has no
   *  subject-level list (EsgPanel) behaves exactly as before. */
  subjectSignals?: RiskSignal[];
}) {
  const anyVisible = showDiagram || showStatements || showJson;
  // Phase 217: a saved report keeps the mapped records, not the raw response.
  const savedReport = useSavedReport();

  // Cross-source signals are computed against the MERGED bundle and ride on
  // the top-level risk_signals event, so they never reach a /deepen response.
  // Without this, a node the risk panel calls sanctions-linked renders here
  // with no badge at all — which reads as "checked and clean" (Phase 109).
  const crossSourceSignals = useMemo(
    () => scopeCrossSourceSignals(subjectSignals, detail.bods),
    [subjectSignals, detail.bods],
  );
  const graphSignals = useMemo(
    () =>
      crossSourceSignals.length
        ? mergeSignals(detail.risk_signals, crossSourceSignals)
        : detail.risk_signals,
    [detail.risk_signals, crossSourceSignals],
  );
  // Phase 188: how the Companies House corporate-PSC chain was found. Null
  // for every other source, and for a chain walked live — the hop-by-hop
  // walk is the long-standing behaviour and needs no caption.
  const chainCaption = useMemo(
    () => chainSourceCaption(detail.raw.chain_source as Parameters<typeof chainSourceCaption>[0]),
    [detail.raw.chain_source],
  );

  if (!anyVisible) return null;

  return (
    <div className="space-y-4">
      {detail.license_notice && (
        <div className="bg-amber-50 border border-amber-200 text-amber-900 rounded-oo p-3">
          <div className="flex items-baseline justify-between gap-2">
            <span className="font-head font-bold text-oo-small">License notice</span>
            <LicenseChip license={detail.license} />
          </div>
          <p className="mt-1 leading-[1.6]">{detail.license_notice}</p>
        </div>
      )}

      {detail.bods.length === 0 && (detail.raw.coverage_note as string | undefined) && (
        <div className="bg-sky-50 border border-sky-200 text-sky-900 rounded-oo p-3">
          <p className="text-oo-small leading-[1.6]">{readableDatesIn(detail.raw.coverage_note as string)}</p>
        </div>
      )}

      {/* Phase 188: a UK chain the local PSC graph proposed says so, with the
          graph's own dates and any company it did not know. Nothing was
          refused and every record here is the register's own, so this is a
          provenance line and must not read as a degradation. */}
      {chainCaption && (
        <p className="text-oo-meta text-oo-muted leading-[1.5]" data-testid="chain-source-caption">
          {chainCaption}
        </p>
      )}

      {showDiagram && detail.bods.length > 0 && (
        <section>
          <h4 className="text-[11px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-2">
            Ownership diagram — {detail.bods.length} record{detail.bods.length === 1 ? "" : "s"} mapped
          </h4>
          {detail.bods_issues.length > 0 && (
            <p className="text-amber-800 mb-2">
              {detail.bods_issues.length} validation issue{detail.bods_issues.length === 1 ? "" : "s"}
            </p>
          )}
          {/* Say where the extra badges came from. A cross-source badge
              appearing on a single source's graph is otherwise unexplained,
              which invites the mirror image of the confusion being fixed. */}
          {crossSourceSignals.length > 0 && (
            <p className="text-[11px] text-oo-muted mb-2 leading-[1.5]">
              Includes {crossSourceSignals.length} related-party signal
              {crossSourceSignals.length === 1 ? "" : "s"} from the risk panel above — found by
              screening this network against other sources, not reported by this source.
            </p>
          )}
          {/* Phase 331: a graph chunk that fails to load says so here, in
              place of the diagram, instead of taking the whole tab with it. */}
          <PanelBoundary label="ownership diagram" kind="part" compact>
            <Suspense
              fallback={
                <div
                  className="h-48 rounded-oo border border-oo-rule bg-oo-bg/40 motion-safe:animate-pulse flex items-center justify-center text-oo-meta text-oo-muted"
                  role="status"
                >
                  Loading graph…
                </div>
              }
            >
              <BodsGraphExplorer statements={detail.bods} signals={graphSignals} entityName={entityName} />
            </Suspense>
          </PanelBoundary>
        </section>
      )}

      {showStatements && detail.bods.length > 0 && (
        <section>
          <h4 className="text-[11px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-2">
            What this source published
          </h4>
          <BODSStatementCards statements={detail.bods as BODSStmt[]} />
        </section>
      )}

      {showJson && (
        <section className="space-y-3">
          {detail.bods.length > 0 && (
            <div>
              <h4 className="text-[11px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1.5">
                Mapped records (BODS v0.4)
              </h4>
              <pre className="max-h-80 overflow-auto bg-white border border-oo-rule rounded-oo p-3 text-[10px]">
                {JSON.stringify(detail.bods, null, 2)}
              </pre>
            </div>
          )}
          <div>
            <h4 className="text-[11px] font-semibold tracking-oo-eyebrow uppercase text-oo-muted mb-1.5">
              The source's original response
            </h4>
            {savedReport ? (
              <p className="text-oo-muted">{RAW_NOT_SAVED}</p>
            ) : (
              <pre className="max-h-80 overflow-auto bg-white border border-oo-rule rounded-oo p-3 text-[10px]">
                {JSON.stringify(detail.raw, null, 2)}
              </pre>
            )}
          </div>
        </section>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------
// HitRow — single result row with three independent drill-down pills
// ---------------------------------------------------------------------

/**
 * MentionsBreakdown — which archives mention this entity, and how often.
 *
 * OpenAleph 5.3 `/mentions` reports a total alongside only a page of sample
 * documents, so the counts here come from the `collection_id` **facet** —
 * exact across every mention, not extrapolated from the sample (issue #23).
 * A category breakdown was the original idea, but the flagship's category
 * facet is empty and per-document categories are near-uniformly "library";
 * collection names ("Epstein Estate documents…") are exact *and* meaningful.
 *
 * Strictly informational: mentions are name-derived, never identifier
 * corroboration, so nothing here feeds a risk signal.
 */
function MentionsBreakdown({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  const mentions = (hit.raw as Record<string, unknown> | undefined)
    ?.openaleph_mentions as
    | {
        total?: number;
        collections?: { label: string; count: number }[];
        documents?: { title: string; collection: string; url: string }[];
      }
    | undefined;
  const collections = mentions?.collections ?? [];
  const total = mentions?.total ?? 0;
  if (!total || collections.length === 0) return null;

  const preview = expanded ? collections : collections.slice(0, 3);

  // A list, not a row of chips. Which archives a name appears in, and how
  // often, is the finding for this source — a chip strip compresses it into
  // decoration and truncates the collection names that carry the meaning
  // ("Panama Papers" and "Paradise Papers (Appleby)" are not interchangeable).
  return (
    <RowList
      controls={listId}
      total={collections.length}
      expanded={expanded}
      onToggle={() => setExpanded((v) => !v)}
      moreLabel="archive"
      items={preview.map((c) => ({
        key: c.label,
        title: <span className="text-oo-ink">{c.label}</span>,
        meta: (
          <>
            {c.count} of {total}
            <span className="sr-only"> mentions are in “{c.label}”</span>
          </>
        ),
      }))}
    />
  );
}

/**
 * TedAwardsList — EU procurement award notices from TED (ted_eu source).
 *
 * Shows the notices where the entity appears as a tenderer/winner, with the
 * per-notice role resolved from the eForms XML winner chain, or from TED's
 * own `winner-identifier` search field when the XML is unavailable ("won" /
 * "tendered"; "unknown" when neither resolved it). Two coverage
 * disclosures are mandatory: TED identifier search only covers the eForms
 * era (≈2024 onwards), and awards won via subsidiaries sit under the
 * subsidiary's own identifier — absence is not evidence of no contracts.
 */
function TedAwardsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "ted_eu") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const notices = (raw?.notices ?? []) as {
    publication_number: string;
    publication_date?: string;
    title?: string;
    buyer_name?: string;
    buyer_country?: string;
    total_value?: number | string | null;
    currency?: string;
    role?: string;
    url?: string;
  }[];
  const total = (raw?.total_notice_count as number) ?? notices.length;
  if (!notices.length) return null;

  const shown = expanded ? notices : notices.slice(0, 5);
  // `ui/Chip` rather than three hand-rolled spans in raw palette classes. The
  // tones say what the row asserts: `ok` for a confirmed win, `neutral` for a
  // bid, `warn` for a winner chain that could not be resolved — which is
  // "we do not know", not "they lost".
  const roleBadge = (role?: string) =>
    role === "won" ? (
      <Chip tone="ok" size="sm">won</Chip>
    ) : role === "tendered" ? (
      <Chip tone="neutral" size="sm">tendered</Chip>
    ) : (
      <Chip tone="warn" size="sm">unconfirmed</Chip>
    );

  return (
    <>
      <RowList
        controls={listId}
        total={notices.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="notice"
        items={shown.map((n) => ({
          key: n.publication_number,
          title: (
            <a
              href={n.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {n.title || `Notice ${n.publication_number}`}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            // Wrapping, and gap-y so a wrapped status chip does not collide
            // with the line above it. Buyer + value + date + chip is a long
            // string; on a phone it has to be allowed to take two lines.
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                n.buyer_name &&
                  `${n.buyer_name}${n.buyer_country ? ` (${n.buyer_country})` : ""}`,
                n.total_value &&
                  `${Number(n.total_value).toLocaleString()} ${n.currency || ""}`.trim(),
                readableDate(n.publication_date),
              ]
                .filter(Boolean)
                .join(" · ")}
              {roleBadge(n.role)}
            </span>
          ),
        }))}
      />
      <NoteRow heading="What it leaves out">
        {total > notices.length && (
          <>
            {total} notices in total; the latest {notices.length} are here.{" "}
          </>
        )}
        Notices from about 2024 onwards only: earlier awards are not searchable
        by identifier. Awards won through a subsidiary appear under the
        subsidiary&apos;s identifier.
      </NoteRow>
    </>
  );
}

/**
 * ChileCompraRecordsList — Chilean public procurement from Mercado Público
 * (chilecompra source), the TED card's counterpart (Phase 281).
 *
 * Lists the supplier's latest tenders — won, or bid and not won — and its
 * latest purchase orders, newest first, each linked to its Mercado Público
 * page. A won tender shows the amount awarded to this supplier in the
 * offer's currency; an order shows its total in pesos and how it came about
 * (a direct award keeps ChileCompra's own reason). Two disclosures: the
 * twelve-month window, and that orders won through a subsidiary sit under
 * the subsidiary's RUT.
 */
export function ChileCompraRecordsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "chilecompra") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const records = (raw?.records ?? []) as {
    kind: string;
    code: string;
    date?: string | null;
    buyer?: string;
    title?: string;
    procedure?: string;
    status?: string;
    role?: string;
    value?: number | null;
    currency?: string;
    url?: string;
  }[];
  if (!records.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    orders?: number;
    tenders_bid?: number;
  };
  const window = (raw?.window as string) || "the last twelve months";
  const shown = expanded ? records : records.slice(0, 5);
  // Tones by what the chip asserts: `ok` for an award, `neutral` for a bid
  // that was not selected (which may still be open), `accent` for an order
  // the buyer actually issued.
  const roleChip = (role?: string) =>
    role === "won" ? (
      <Chip tone="ok" size="sm">won</Chip>
    ) : role === "tendered" ? (
      <Chip tone="neutral" size="sm">bid</Chip>
    ) : (
      <Chip tone="accent" size="sm">purchase order</Chip>
    );
  const money = (value?: number | null, currency?: string) =>
    value ? `${Number(value).toLocaleString()} ${currency || ""}`.trim() : "";

  return (
    <>
      <RowList
        controls={listId}
        total={records.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="record"
        items={shown.map((r) => ({
          key: `${r.kind}-${r.code}`,
          title: (
            <a
              href={r.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {r.title || (r.kind === "order" ? `Purchase order ${r.code}` : `Tender ${r.code}`)}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                r.buyer,
                money(r.value, r.currency),
                readableDate(r.date),
                r.procedure,
                r.kind === "tender" && r.role !== "won" && r.status ? r.status : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              {roleChip(r.role)}
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest tenders and purchase orders on Mercado Público, {window}
        {supplier.orders || supplier.tenders_bid ? (
          <>
            , of {(supplier.orders ?? 0).toLocaleString()} purchase orders and{" "}
            {(supplier.tenders_bid ?? 0).toLocaleString()} tenders bid in that
            window
          </>
        ) : null}
        .
      </NoteRow>
      <NoteRow heading="What it leaves out">
        Contracts won through a subsidiary sit under the subsidiary&apos;s RUT;
        public companies such as Codelco buy outside Mercado Público.
      </NoteRow>
    </>
  );
}

/**
 * FindTenderAwardsList — UK public contracts awarded to the company, from
 * Find a Tender (find_tender_uk source), the TED / ChileCompra counterpart.
 *
 * The newest procurements first (one row each, however many lots the company
 * won), then the largest contracts awarded to it alone. Each row links to its
 * notice where the feed names one. A value is the contract's, shown beside
 * the number of suppliers it was awarded to and never summed.
 */
export function FindTenderAwardsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "find_tender_uk") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const records = (raw?.records ?? []) as FindTenderRecord[];
  if (!records.length) return null;
  const supplier = (raw?.supplier ?? {}) as { awards?: number };
  const shown = expanded ? records : records.slice(0, 5);
  return (
    <>
      <RowList
        controls={listId}
        total={records.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="award"
        items={shown.map((r) => {
          const title = r.title || `Award ${r.award_id}`;
          const status = findTenderStatus(r);
          return {
            key: `${r.ocid}-${r.award_id}-${r.kept_as}`,
            title: r.url ? (
              <a
                href={r.url}
                target="_blank"
                rel="noopener noreferrer"
                className="text-oo-blue hover:underline underline-offset-2"
              >
                {title}
                <span className="sr-only"> (opens in new tab)</span>
              </a>
            ) : (
              title
            ),
            meta: (
              <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
                {[r.buyer, findTenderValue(r), findTenderLots(r), findTenderDate(r)]
                  .filter(Boolean)
                  .join(" · ")}
                {r.kept_as === "largest" && (
                  <Chip tone="neutral" size="sm">largest</Chip>
                )}
                {status && (
                  <Chip tone="context" size="sm">{status}</Chip>
                )}
              </span>
            ),
          };
        })}
      />
      {supplier.awards ? (
        <NoteRow heading="What is listed">
          {(supplier.awards ?? 0).toLocaleString()} award
          {supplier.awards === 1 ? "" : "s"} in all, the latest and largest here.
        </NoteRow>
      ) : null}
      {findTenderNotes(Number(raw?.via_ppon ?? 0)).map((n) => (
        <NoteRow key={n.heading} heading={n.heading}>
          {n.text}
        </NoteRow>
      ))}
    </>
  );
}

/**
 * AusTenderContractsList — Australian Government contract notices
 * (austender source), the ChileCompra card's counterpart.
 *
 * Lists the supplier's latest and largest contract notices, newest first,
 * each linked to its AusTender page, with agency, published value, period,
 * procedure and amendments. No contract status is shown: the published data
 * overwrites a contract's status with a cancelled amendment's, so a notice
 * marked cancelled says what the mark can mean instead. The footnote states
 * the totals the list is drawn from and how the match was made.
 */
export function AusTenderContractsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "austender") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const contracts = (raw?.contracts ?? []) as {
    cn: string;
    published?: string | null;
    buyer?: string;
    title?: string;
    value_aud?: number | null;
    start_date?: string | null;
    end_date?: string | null;
    procedure?: string;
    limited_tender_reason?: string;
    amendments?: number;
    marked_cancelled?: boolean;
    other_suppliers?: number;
    url?: string;
  }[];
  if (!contracts.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    contracts?: number;
    value_aud?: number;
    buyers?: number;
    first_date?: string | null;
  };
  const viaAcn = raw?.matched_via === "acn";
  const shown = expanded ? contracts : contracts.slice(0, 5);
  const period = (start?: string | null, end?: string | null) =>
    start && end
      ? start === end
        ? readableDate(start)
        : `${readableDate(start)} to ${readableDate(end)}`
      : readableDate(start || end || "");

  return (
    <>
      <RowList
        controls={listId}
        total={contracts.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="contract"
        items={shown.map((c) => ({
          key: c.cn,
          title: (
            <a
              href={c.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {c.title || `Contract notice ${c.cn}`}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                c.buyer,
                c.value_aud ? `AUD ${Number(c.value_aud).toLocaleString()}` : "",
                c.published ? `published ${readableDate(c.published)}` : "",
                period(c.start_date, c.end_date),
                c.limited_tender_reason
                  ? `${c.procedure}: ${c.limited_tender_reason}`
                  : c.procedure,
                c.amendments
                  ? `amended ${c.amendments} time${c.amendments === 1 ? "" : "s"}`
                  : "",
                c.other_suppliers ? "names another supplier ABN too" : "",
                c.cn,
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">contract</Chip>
              {c.marked_cancelled && (
                <Chip tone="neutral" size="sm">
                  marked cancelled in the data
                </Chip>
              )}
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest contract notices on AusTender
        {supplier.contracts ? (
          <>
            , of {supplier.contracts.toLocaleString()} notices since{" "}
            {(supplier.first_date || "").slice(0, 4) || "2013"}, with published
            values totalling AUD {(supplier.value_aud ?? 0).toLocaleString()}{" "}
            (OpenCheck&apos;s sum)
          </>
        ) : null}
        .
      </NoteRow>
      {viaAcn && (
        <NoteRow heading="Matched on">The ABN that the company&apos;s ACN implies.</NoteRow>
      )}
      <NoteRow heading="How to read it">
        A contract marked cancelled may only have had an amendment cancelled:
        the published data overwrites a contract&apos;s status, value and period
        with a cancelled amendment&apos;s.
      </NoteRow>
      <NoteRow heading="What it leaves out">
        Contracts won through a subsidiary sit under the subsidiary&apos;s ABN.
      </NoteRow>
    </>
  );
}

/**
 * KimdisContractsList — Greek public contracts (kimdis_greece source), the
 * AusTender card's counterpart.
 *
 * Lists the supplier's latest and largest contracts on ΚΗΜΔΗΣ, newest first,
 * each linked to the contract document ΚΗΜΔΗΣ holds, with authority, value
 * without VAT, period and procedure. A contract that amends an earlier
 * version says so (it is counted once). The footnote states the totals the
 * list is drawn from, the span read, any period ΚΗΜΔΗΣ did not answer for,
 * and that the ΑΦΜ came from ΓΕΜΗ.
 */
export function KimdisContractsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "kimdis_greece") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const contracts = (raw?.contracts ?? []) as {
    adam: string;
    published?: string | null;
    buyer?: string;
    title?: string;
    value_eur?: number | null;
    start_date?: string | null;
    end_date?: string | null;
    procedure?: string;
    contract_type?: string;
    bids?: number | null;
    amends_earlier?: boolean;
    marked_cancelled?: boolean;
    other_contractors?: number;
    url?: string;
  }[];
  if (!contracts.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    contracts?: number;
    value_eur?: number;
  };
  const readFrom = readableDate(raw?.read_from as string | null | undefined);
  const truncated = Boolean(raw?.truncated);
  const shown = expanded ? contracts : contracts.slice(0, 5);
  const period = (start?: string | null, end?: string | null) =>
    start && end
      ? start === end
        ? readableDate(start)
        : `${readableDate(start)} to ${readableDate(end)}`
      : readableDate(start || end || "");

  return (
    <>
      <RowList
        controls={listId}
        total={contracts.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="contract"
        items={shown.map((c) => ({
          key: c.adam,
          title: (
            <a
              href={c.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {c.title || `Contract ${c.adam}`}
              <span className="sr-only"> (contract document, opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                c.buyer,
                c.value_eur ? `EUR ${Number(c.value_eur).toLocaleString()} without VAT` : "",
                c.published ? `posted ${readableDate(c.published)}` : "",
                period(c.start_date, c.end_date),
                c.procedure,
                c.bids ? `${c.bids} bid${c.bids === 1 ? "" : "s"}` : "",
                c.amends_earlier ? "amends an earlier version" : "",
                c.other_contractors ? "names another contractor too" : "",
                c.adam,
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">contract</Chip>
              {c.marked_cancelled && (
                <Chip tone="neutral" size="sm">
                  marked cancelled in the data
                </Chip>
              )}
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest contracts on ΚΗΜΔΗΣ
        {supplier.contracts ? (
          <>
            , of {supplier.contracts.toLocaleString()} contracts posted since{" "}
            {(truncated && readFrom) || "2017"}, with values without VAT
            totalling EUR {(supplier.value_eur ?? 0).toLocaleString()}{" "}
            (OpenCheck&apos;s sum, each contract at its latest version)
          </>
        ) : null}
        . Shown beside TED, never added to it.
      </NoteRow>
      <NoteRow heading="Matched on">
        The tax number (ΑΦΜ) the company&apos;s ΓΕΜΗ record publishes.
      </NoteRow>
      {truncated && readFrom && (
        <NoteRow heading="What it leaves out">
          OpenCheck reads at most 60 pages a lookup, so contracts posted before{" "}
          {readFrom} were not read.
        </NoteRow>
      )}
      <NoteRow heading="Values">
        As the authorities posted them, so one entered wrongly is summed as
        posted.
      </NoteRow>
    </>
  );
}

/**
 * DgcpContractsList — Dominican public contracts (dgcp_dominican source).
 *
 * Lists the supplier's latest and largest contracts on the DGCP's open-data
 * API, newest first, each linked to its contract page, with buying unit,
 * value and award day. A cancelled contract says so and is left out of the
 * sum. The supplier register's actions (suspensions, debarments,
 * cancellations) are listed under the contracts, a current debarment marked
 * as such. The footnote states OpenCheck's sum and how the company was
 * matched.
 */
export function DgcpContractsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "dgcp_dominican") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const contracts = (raw?.contracts ?? []) as {
    code: string;
    status?: string;
    awarded?: string | null;
    currency?: string;
    value?: number | null;
    description?: string;
    buyer?: string;
    url?: string;
  }[];
  const actions = (raw?.actions ?? []) as DgcpAction[];
  if (!contracts.length && !actions.length) return null;
  const totals = (raw?.totals ?? null) as {
    contracts?: number;
    value_dop?: number;
    cancelled?: number;
    other_currency?: number;
    buyers?: number;
    first_date?: string | null;
    last_date?: string | null;
  } | null;
  const matchedVia = (raw?.matched_via as string | undefined) || "rnc";
  const rnc = (raw?.rnc_display as string | undefined) || "";
  const actionsRead = Boolean(raw?.actions_read);
  const truncated = Boolean(raw?.truncated);
  const shown = expanded ? contracts : contracts.slice(0, 5);
  const isCancelled = (status?: string) =>
    (status || "").toLowerCase().normalize("NFKD").replace(/[\u0300-\u036f]/g, "") === "cancelado";

  return (
    <>
      {contracts.length > 0 && (
        <RowList
          controls={listId}
          total={contracts.length}
          expanded={expanded}
          onToggle={() => setExpanded((v) => !v)}
          moreLabel="contract"
          items={shown.map((c) => ({
            key: c.code,
            title: c.url ? (
              <a
                href={c.url}
                target="_blank"
                rel="noopener noreferrer"
                className="text-oo-blue hover:underline underline-offset-2"
              >
                {c.description || `Contract ${c.code}`}
                <span className="sr-only"> (contract page, opens in new tab)</span>
              </a>
            ) : (
              c.description || `Contract ${c.code}`
            ),
            meta: (
              <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
                {[
                  c.buyer,
                  c.value != null
                    ? c.currency && c.currency !== "DOP"
                      ? `${c.currency} ${Number(c.value).toLocaleString("en-GB")}`
                      : dop(c.value)
                    : "",
                  c.awarded ? `awarded ${readableDate(c.awarded)}` : "",
                  c.code,
                ]
                  .filter(Boolean)
                  .join(" · ")}
                {isCancelled(c.status) ? (
                  <Chip tone="neutral" size="sm">cancelled</Chip>
                ) : (
                  <Chip tone="ok" size="sm">contract</Chip>
                )}
              </span>
            ),
          }))}
        />
      )}
      {contracts.length > 0 && (
        <>
          <NoteRow heading="What is listed">
            The latest and largest contracts on the DGCP&apos;s open data
            {totals?.contracts ? (
              <>
                , of {totals.contracts.toLocaleString("en-GB")} contracts
                {totals.first_date && totals.last_date
                  ? ` awarded ${readableDate(totals.first_date)} to ${readableDate(totals.last_date)}`
                  : ""}
                , with values in Dominican pesos totalling{" "}
                {dop(totals.value_dop)} (OpenCheck&apos;s sum
                {totals.cancelled ? `, leaving out ${totals.cancelled} cancelled` : ""}
                {totals.other_currency
                  ? `; ${totals.other_currency} in another currency counted, not converted`
                  : ""}
                )
              </>
            ) : null}
            .
          </NoteRow>
          <NoteRow heading="Matched on">
            {matchedVia === "rnc"
              ? `Matched on the RNC${rnc ? ` ${rnc}` : ""} GLEIF files, with the name checked.`
              : "Matched on the register number GLEIF files, through the DGCP supplier file, with the name checked."}
          </NoteRow>
          {truncated && (
            <NoteRow heading="What it leaves out">
              OpenCheck reads a capped number of pages a lookup, so older
              contracts may not be counted.
            </NoteRow>
          )}
          <NoteRow heading="Values">As the buying units published them.</NoteRow>
        </>
      )}
      {(actions.length > 0 || !actionsRead) && (
        <div className="mt-3">
          <p className="text-oo-meta font-semibold text-oo-navy">
            Supplier register actions
          </p>
          {actions.length > 0 ? (
            <ul className="mt-1 space-y-1 text-oo-small text-oo-muted">
              {actions.map((a, i) => (
                <li key={`${a.kind}-${a.recorded ?? ""}-${i}`} className="flex flex-wrap items-baseline gap-x-2">
                  <span>
                    {actionWords(a)}
                    {a.start ? ` · from ${readableDate(a.start)}` : ""}
                    {a.until ? ` · until ${readableDate(a.until)}` : ""}
                  </span>
                  {a.current && <Chip tone="risk" size="sm">current debarment</Chip>}
                </li>
              ))}
            </ul>
          ) : (
            <p className="mt-1 text-oo-small text-oo-muted">
              The supplier suspensions and debarments were not read this time.
            </p>
          )}
        </div>
      )}
    </>
  );
}

/**
 * MTenderAwardsList — Moldovan public procurement awards (mtender_moldova
 * source), the AusTender card's counterpart.
 *
 * Lists the supplier's latest and largest awards, newest first, each linked
 * to its procurement on MTender, with buyer, value, procedure and lots.
 * MTender publishes awards, not contracts, so a row says "awarded" and never
 * "contract". The footnote states the totals the list is drawn from and the
 * period the copy OpenCheck reads covers.
 */
export function MTenderAwardsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "mtender_moldova") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const awards = (raw?.awards ?? []) as {
    ocid: string;
    awarded?: string | null;
    buyer?: string;
    title?: string;
    value?: number | null;
    currency?: string;
    procedure?: string;
    lots?: number;
    url?: string;
  }[];
  if (!awards.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    awards?: number;
    value_mdl?: number;
    other_currency?: number;
    first_date?: string | null;
    last_date?: string | null;
  };
  const dataTo = readableDate(raw?.data_to as string | null | undefined);
  const shown = expanded ? awards : awards.slice(0, 5);

  return (
    <>
      <RowList
        controls={listId}
        total={awards.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="award"
        items={shown.map((a) => ({
          key: a.ocid,
          title: (
            <a
              href={a.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {a.title || `Procurement ${a.ocid}`}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                a.buyer,
                a.value ? `${a.currency || "MDL"} ${Number(a.value).toLocaleString()}` : "",
                a.awarded ? `awarded ${readableDate(a.awarded)}` : "",
                a.procedure,
                a.lots && a.lots > 1 ? `${a.lots} lots` : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">awarded</Chip>
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest awards on MTender
        {supplier.awards ? (
          <>
            , of {supplier.awards.toLocaleString()} procurements awarded
            {supplier.first_date && supplier.last_date
              ? ` from ${readableDate(supplier.first_date)} to ${readableDate(supplier.last_date)}`
              : ""}
            , with MDL values totalling MDL{" "}
            {(supplier.value_mdl ?? 0).toLocaleString()} (OpenCheck&apos;s sum
            {supplier.other_currency
              ? `; ${supplier.other_currency} in another currency not added`
              : ""}
            )
          </>
        ) : null}
        .{dataTo ? ` The copy OpenCheck reads holds awards up to ${dataTo}.` : ""}
      </NoteRow>
      <NoteRow heading="How to read it">
        MTender publishes awards, not contracts; most are reported low-value
        purchases rather than competitive procedures.
      </NoteRow>
    </>
  );
}

/**
 * ProzorroContractsList — Ukrainian public contracts (prozorro_ukraine
 * source), the MTender card's counterpart.
 *
 * Lists the supplier's latest and largest contracts, newest first, each
 * linked to its page on Prozorro, with buyer, value, signing day and
 * procedure. A contract Prozorro marks terminated is labelled "ended": the
 * status is given when a contract ends, carried out or broken off. The
 * footnote states the totals
 * the list is drawn from and the period OpenCheck's harvest covers: contracts
 * changed on Prozorro since the harvest began, not every contract ever.
 */
export function ProzorroContractsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "prozorro_ukraine") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const contracts = (raw?.contracts ?? []) as {
    id: string;
    ref?: string;
    signed?: string | null;
    buyer?: string;
    title?: string;
    value?: number | null;
    currency?: string;
    procedure?: string;
    status?: string;
    url?: string;
  }[];
  if (!contracts.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    contracts?: number;
    terminated?: number;
    value_uah?: number;
    other_currency?: number;
    first_date?: string | null;
    last_date?: string | null;
  };
  const since = (raw?.harvest_started_from as string | null | undefined) || "";
  const shown = expanded ? contracts : contracts.slice(0, 5);

  return (
    <>
      <RowList
        controls={listId}
        total={contracts.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="contract"
        items={shown.map((c) => ({
          key: c.id,
          title: (
            <a
              href={c.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {c.title || `Contract ${c.ref || c.id}`}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                c.buyer,
                c.value ? `${c.currency || "UAH"} ${Number(c.value).toLocaleString()}` : "",
                c.signed ? `signed ${readableDate(c.signed)}` : "",
                c.procedure,
              ]
                .filter(Boolean)
                .join(" · ")}
              {c.status === "terminated" ? (
                <Chip tone="neutral" size="sm">ended</Chip>
              ) : null}
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest contracts on Prozorro
        {supplier.contracts ? (
          <>
            , of {supplier.contracts.toLocaleString()} contracts signed
            {supplier.first_date && supplier.last_date
              ? ` from ${readableDate(supplier.first_date)} to ${readableDate(supplier.last_date)}`
              : ""}
            {supplier.terminated
              ? ` (${supplier.terminated.toLocaleString()} since ended)`
              : ""}
            , with UAH values totalling UAH{" "}
            {(supplier.value_uah ?? 0).toLocaleString()} (OpenCheck&apos;s sum
            {supplier.other_currency
              ? `; ${supplier.other_currency} in another currency not added`
              : ""}
            )
          </>
        ) : null}
        .
      </NoteRow>
      <NoteRow heading="What it leaves out">
        Pending and cancelled contracts are not counted.
        {since
          ? ` OpenCheck reads the contracts changed on Prozorro since ${readableDate(since)}, so an older contract not amended since is not here.`
          : ""}
      </NoteRow>
      <NoteRow heading="How to read it">
        Prozorro marks a contract ended (&ldquo;terminated&rdquo;) when it is
        carried out or broken off; OpenCheck does not tell the two apart.
      </NoteRow>
    </>
  );
}

/**
 * ComprasGovBrAwardsList — Brazilian public procurement awards
 * (compras_gov_br source), the AusTender card's counterpart.
 *
 * Lists the company's latest and largest awards, newest first, with buyer,
 * sphere of government, published value, procedure and legal basis. Awards
 * are read across every establishment of the company (its CNPJ root), so a
 * branch's award says which CNPJ won it. No award links: Compras.gov.br's
 * process page has no confirmed address, so the footnote links the portal.
 * Values are award values, never money paid — the publication has no
 * contract stage — and the totals are OpenCheck's sum.
 */
export function ComprasGovBrAwardsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "compras_gov_br") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const awards = (raw?.awards ?? []) as {
    key: string;
    awarded?: string | null;
    buyer?: string;
    buyer_sphere?: string;
    buyer_uasg?: string;
    object?: string;
    value_brl?: number | null;
    procedure?: string;
    legal_basis?: string;
    establishment?: string;
    other_suppliers?: number;
  }[];
  if (!awards.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    awards?: number;
    value_brl?: number;
    buyers?: number;
    first_date?: string | null;
    zero_value?: number;
  };
  const headOffice = String(raw?.cnpj_display ?? "");
  const link = String(raw?.link || "https://www.gov.br/compras/pt-br");
  const shown = expanded ? awards : awards.slice(0, 5);

  return (
    <>
      <RowList
        controls={listId}
        total={awards.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="award"
        items={shown.map((a) => ({
          key: a.key,
          title: <span>{a.object || `Process ${a.key}`}</span>,
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                a.buyer
                  ? `${a.buyer}${a.buyer_sphere ? ` (${a.buyer_sphere.toLowerCase()})` : ""}`
                  : "",
                a.value_brl != null ? `BRL ${Number(a.value_brl).toLocaleString()}` : "",
                a.awarded ? `awarded ${readableDate(a.awarded)}` : "",
                a.procedure,
                a.legal_basis,
                a.establishment && a.establishment !== headOffice
                  ? `won by establishment ${a.establishment}`
                  : "",
                a.other_suppliers ? "shared with another company" : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">award</Chip>
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest awards on{" "}
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          className="text-oo-blue hover:underline underline-offset-2"
        >
          Compras.gov.br
          <span className="sr-only"> (opens in new tab)</span>
        </a>
        , across every establishment of the company
        {supplier.awards ? (
          <>
            , of {supplier.awards.toLocaleString()} awards since{" "}
            {(supplier.first_date || "").slice(0, 4) || "2021"}, with published
            values totalling BRL {(supplier.value_brl ?? 0).toLocaleString()}{" "}
            (OpenCheck&apos;s sum)
          </>
        ) : null}
        . Federal, state and municipal bodies all buy through the system.
      </NoteRow>
      <NoteRow heading="Values">
        These are award values, not money paid: the data has no contract stage.
        {supplier.zero_value
          ? ` ${supplier.zero_value.toLocaleString()} award${supplier.zero_value === 1 ? " was" : "s were"} published with a value of zero.`
          : ""}
      </NoteRow>
    </>
  );
}

/**
 * BgPpaContractsList — Bulgarian public contracts (bg_ppa source), the
 * Compras.gov.br card's counterpart.
 *
 * Lists the company's latest and largest contracts on CAIS EOP, newest
 * first, with buyer, value in the currency published, procedure and signing
 * day; each links the procurement's page on CAIS EOP. Values are said per
 * currency (BGN until 2025, EUR from 2026) and never added together, and a
 * shared contract says the value is the whole contract's.
 */
export function BgPpaContractsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "bg_ppa") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const contracts = (raw?.contracts ?? []) as {
    key: string;
    signed?: string | null;
    buyer?: string;
    title?: string;
    value?: number | null;
    currency?: string;
    procedure?: string;
    url?: string;
    ted?: boolean;
    eu_funded?: boolean;
    other_suppliers?: number;
    framework?: boolean;
  }[];
  if (!contracts.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    contracts?: number;
    value_bgn?: number;
    value_eur?: number;
    first_date?: string | null;
    no_value?: number;
    shared?: number;
    framework?: number;
  };
  const link = String(raw?.link || "https://app.eop.bg/today/reporting/open-data");
  const shown = expanded ? contracts : contracts.slice(0, 5);
  const totals = [
    supplier.value_bgn ? `BGN ${supplier.value_bgn.toLocaleString()}` : "",
    supplier.value_eur ? `EUR ${supplier.value_eur.toLocaleString()}` : "",
  ].filter(Boolean);

  return (
    <>
      <RowList
        controls={listId}
        total={contracts.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="contract"
        items={shown.map((c) => ({
          key: c.key,
          title: c.url ? (
            <a
              href={c.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {c.title || `Contract ${c.key}`}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ) : (
            <span>{c.title || `Contract ${c.key}`}</span>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                c.buyer || "",
                c.value != null && c.currency
                  ? `${c.currency} ${Number(c.value).toLocaleString()}`
                  : "",
                c.signed ? `signed ${readableDate(c.signed)}` : "",
                c.procedure || "",
                c.eu_funded ? "EU-funded" : "",
                c.framework
                  ? "framework agreement (the agreement's value, not in the totals)"
                  : "",
                c.other_suppliers && !c.framework
                  ? `shared with ${c.other_suppliers} other supplier${c.other_suppliers === 1 ? "" : "s"} (whole contract value)`
                  : "",
                c.other_suppliers && c.framework
                  ? `with ${c.other_suppliers} other supplier${c.other_suppliers === 1 ? "" : "s"}`
                  : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">contract</Chip>
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest contracts on{" "}
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          className="text-oo-blue hover:underline underline-offset-2"
        >
          CAIS EOP
          <span className="sr-only"> (opens in new tab)</span>
        </a>
        , the Bulgarian Public Procurement Agency&apos;s open data
        {supplier.contracts ? (
          <>
            , of {supplier.contracts.toLocaleString()} contracts since{" "}
            {(supplier.first_date || "").slice(0, 4) || "2020"}
            {totals.length ? (
              <>
                , with published values totalling {totals.join(" and ")}{" "}
                (OpenCheck&apos;s sums, one per currency)
              </>
            ) : null}
          </>
        ) : null}
        .
      </NoteRow>
      <NoteRow heading="Values">
        As published: in leva until 2025 and in euros from 2026, never added
        together. These are contract values, not money paid.
        {supplier.no_value
          ? ` ${supplier.no_value.toLocaleString()} contract${supplier.no_value === 1 ? " was" : "s were"} published with no value.`
          : ""}
        {supplier.framework
          ? ` ${supplier.framework.toLocaleString()} framework agreement${supplier.framework === 1 ? " is" : "s are"} counted but not summed: the value is the agreement's, shared by its parties.`
          : ""}
      </NoteRow>
    </>
  );
}

/**
 * SeaoQuebecAwardsList — Québec public contracts (seao_quebec source), the
 * Compras.gov.br card's counterpart.
 *
 * Lists the company's latest and largest awards, newest first, each linked
 * to its SEAO notice, with buyer (municipal or provincial), published value,
 * procurement method and any contract amendments. Values are award values,
 * never money paid, and the totals are OpenCheck's sum. Amendments are
 * counted, never valued: the data gives no amount for them.
 */
export function SeaoQuebecAwardsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "seao_quebec") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  const awards = (raw?.awards ?? []) as {
    key: string;
    url?: string;
    awarded?: string | null;
    buyer?: string;
    buyer_kind?: string;
    title?: string;
    value_cad?: number | null;
    method?: string;
    category?: string;
    amendments?: number;
    other_suppliers?: number;
  }[];
  if (!awards.length) return null;
  const supplier = (raw?.supplier ?? {}) as {
    awards?: number;
    value_cad?: number;
    first_date?: string | null;
    no_value?: number;
    amended?: number;
  };
  const link = String(
    raw?.link ||
      "https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao",
  );
  const shown = expanded ? awards : awards.slice(0, 5);

  return (
    <>
      <RowList
        controls={listId}
        total={awards.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="award"
        items={shown.map((a) => ({
          key: a.key,
          title: a.url ? (
            <a
              href={a.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {a.title || "SEAO notice"}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ) : (
            <span>{a.title || "SEAO notice"}</span>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                a.buyer
                  ? `${a.buyer}${a.buyer_kind ? ` (${a.buyer_kind.toLowerCase()})` : ""}`
                  : "",
                a.value_cad != null ? `CAD ${Number(a.value_cad).toLocaleString()}` : "no value published",
                a.awarded ? `awarded ${readableDate(a.awarded)}` : "",
                a.method,
                a.category,
                a.amendments
                  ? `${a.amendments} amendment${a.amendments === 1 ? "" : "s"}`
                  : "",
                a.other_suppliers ? "shared with another company" : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">award</Chip>
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest awards in the{" "}
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          className="text-oo-blue hover:underline underline-offset-2"
        >
          SEAO open data
          <span className="sr-only"> (opens in new tab)</span>
        </a>
        {supplier.awards ? (
          <>
            , of {supplier.awards.toLocaleString()} awards since{" "}
            {(supplier.first_date || "").slice(0, 4) || "2004"}, with published
            values totalling CAD {(supplier.value_cad ?? 0).toLocaleString()}{" "}
            (OpenCheck&apos;s sum)
          </>
        ) : null}
        . Cancelled awards are left out. Buyers include departments, agencies,
        the education and health networks and municipalities.
      </NoteRow>
      <NoteRow heading="Values">
        These are award values, not money paid.
        {supplier.amended
          ? ` ${supplier.amended.toLocaleString()} contract${supplier.amended === 1 ? " was" : "s were"} amended (supplementary spending, published with no amount).`
          : ""}
        {supplier.no_value
          ? ` ${supplier.no_value.toLocaleString()} award${supplier.no_value === 1 ? " was" : "s were"} published with no value.`
          : ""}
      </NoteRow>
    </>
  );
}

/**
 * GrantsCanadaAgreementsList — Canada's federal grants and contributions
 * (grants_canada source), the SEAO card's counterpart.
 *
 * Lists the company's latest and largest agreements, newest first, each
 * linked to its record on open.canada.ca, with department, published value,
 * program, dates and whether it is a grant or a contribution. The Business
 * Number a department entered is the only link, so when none of the names
 * entered with it agrees with the company's, the footnote gives them.
 */
export function GrantsCanadaAgreementsList({ hit }: { hit: SourceHit }) {
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (hit.source_id !== "grants_canada") return null;
  const raw = hit.raw as Record<string, unknown> | undefined;
  // A report saved before the list existed holds the count here, not a list.
  const agreements = (Array.isArray(raw?.agreements) ? raw.agreements : []) as {
    key: string;
    url: string;
    title?: string;
    program?: string;
    department?: string;
    type?: string;
    value_cad?: number | null;
    start?: string | null;
    end?: string | null;
    amendments?: number;
  }[];
  if (!agreements.length) return null;
  const recipient = (raw?.recipient ?? {}) as {
    agreements?: number;
    value_cad?: number;
    first_start?: string | null;
    no_value?: number;
    names?: string[];
  };
  const link = String(
    raw?.link || "https://open.canada.ca/data/en/dataset/432527ab-7aac-45b5-81d6-7597107a7013",
  );
  const otherNames = raw?.names_agree === false ? (recipient.names ?? []) : [];
  const shown = expanded ? agreements : agreements.slice(0, 5);
  const dates = (start?: string | null, end?: string | null) =>
    start && end && start !== end
      ? `${readableDate(start)} to ${readableDate(end)}`
      : start
        ? `from ${readableDate(start)}`
        : "";

  return (
    <>
      <RowList
        controls={listId}
        total={agreements.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="agreement"
        items={shown.map((a) => ({
          key: a.key,
          title: (
            <a
              href={a.url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-oo-blue hover:underline underline-offset-2"
            >
              {a.title || "Funding agreement"}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: (
            <span className="inline-flex flex-wrap items-baseline gap-x-2 gap-y-1">
              {[
                a.department,
                a.value_cad != null ? `CAD ${Number(a.value_cad).toLocaleString()}` : "no value published",
                a.program,
                dates(a.start, a.end),
                a.amendments
                  ? `${a.amendments} amendment${a.amendments === 1 ? "" : "s"}`
                  : "",
              ]
                .filter(Boolean)
                .join(" · ")}
              <Chip tone="ok" size="sm">{(a.type || "agreement").toLowerCase()}</Chip>
            </span>
          ),
        }))}
      />
      <NoteRow heading="What is listed">
        The latest and largest agreements in the{" "}
        <a
          href={link}
          target="_blank"
          rel="noopener noreferrer"
          className="text-oo-blue hover:underline underline-offset-2"
        >
          Government of Canada&apos;s grants and contributions disclosure
          <span className="sr-only"> (opens in new tab)</span>
        </a>
        {recipient.agreements ? (
          <>
            , of {recipient.agreements.toLocaleString()} agreement
            {recipient.agreements === 1 ? "" : "s"}
            {recipient.first_start ? ` since ${recipient.first_start.slice(0, 4)}` : ""}, with
            published values totalling CAD {(recipient.value_cad ?? 0).toLocaleString()}{" "}
            (OpenCheck&apos;s sum)
          </>
        ) : null}
        .
      </NoteRow>
      <NoteRow heading="Matched on">
        The Business Number the department entered.
        {otherNames.length > 0
          ? ` The names entered with this number differ from the company's: ${otherNames.join("; ")}. That may be a former or other-language name, or a department may have entered the wrong number.`
          : ""}
      </NoteRow>
      <NoteRow heading="What it leaves out">
        About half of the file&apos;s rows leave the Business Number blank, so
        other agreements may be missing.
      </NoteRow>
      <NoteRow heading="Values">
        These are agreement values, not money paid.
        {recipient.no_value
          ? ` ${recipient.no_value.toLocaleString()} agreement${recipient.no_value === 1 ? " was" : "s were"} published with no value.`
          : ""}
      </NoteRow>
    </>
  );
}

/**
 * The finding line. Lives here rather than inline so the fallback chain is
 * testable — see `lib/sourceFinding.ts`, which is where the reasoning is.
 */
function HitFinding({ hit, single }: { hit: SourceHit; single: boolean }) {
  const finding = rowFinding(hit);
  if (!finding) return null;
  return (
    <>
      <p
        className={`text-oo-small mt-1 leading-[1.6] ${
          finding.sub ? "text-oo-ink" : "text-oo-muted"
        }`}
      >
        {finding.lead}
      </p>
      {/* The record's identifiers and status. On a card with several rows they
          tell the rows apart, so they stay; on the usual one-row card they
          repeat the report's own top, so they are in the note. */}
      {finding.sub &&
        (single ? (
          <NoteRow heading="The record">{finding.sub}</NoteRow>
        ) : (
          <p className="text-oo-meta text-oo-muted mt-0.5 leading-[1.5]">{finding.sub}</p>
        ))}
    </>
  );
}

/**
 * Brreg's latest filed annual accounts: the details a reader checks against
 * the filing, and a link to the register's PDF copy. The row's sentence says
 * what was filed; this never shows a figure (lib/brregAccounts.ts).
 */
export function BrregAccountsFacts({ hit }: { hit: SourceHit }) {
  const accounts = brregAccountsOf(hit);
  const facts = brregAccountsFacts(accounts);
  // The PDF is listed with the register's documents (RegisterDocuments);
  // a hit recorded before that list keeps its link here.
  const pdf = documentsOf(hit).length ? null : brregAccountsPdf(accounts);
  if (!facts.length && !pdf) return null;
  return (
    <div className="mt-1.5 text-oo-meta text-oo-muted leading-[1.5]">
      <p>
        <span className="font-semibold text-oo-ink">{ACCOUNTS_HEADING}:</span>{" "}
        {facts.join(" · ")}
        {pdf && (
          <>
            {facts.length ? " · " : ""}
            <a
              href={pdf.url}
              target="_blank"
              rel="noopener noreferrer"
              className="underline decoration-dotted underline-offset-2"
            >
              {pdf.label}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          </>
        )}
      </p>
      <NoteRow heading="Accounts">{ACCOUNTS_SOURCE_NOTE}</NoteRow>
    </div>
  );
}

/**
 * The register's own documents about the subject: links only, never fetched
 * (lib/registerDocuments.ts). The newest few show; the rest open on request.
 */
export function RegisterDocuments({ hit }: { hit: SourceHit }) {
  const docs = documentsOf(hit);
  const [expanded, setExpanded] = useState(false);
  const listId = useId();
  if (!docs.length) return null;
  const shown = expanded ? docs : docs.slice(0, DOCUMENTS_SHOWN);
  return (
    <>
      <RowList
        controls={listId}
        total={docs.length}
        expanded={expanded}
        onToggle={() => setExpanded((v) => !v)}
        moreLabel="document"
        items={shown.map((doc) => ({
          key: doc.url,
          title: (
            <a
              href={doc.url}
              target="_blank"
              rel="noopener noreferrer"
              className="underline decoration-dotted underline-offset-2"
            >
              {documentLabel(doc)}
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          ),
          meta: documentMeta(doc),
        }))}
      />
      <NoteRow heading="Documents">{DOCUMENTS_NOTE}</NoteRow>
    </>
  );
}

function HitRow({
  hit,
  siblingCount = 1,
  riskSignals,
  subjectSignals = [],
  preloadedStmtCount,
  preloadedBreakdown,
  titleAccessory,
  single,
  subjectName,
  sourceName,
}: {
  hit: SourceHit;
  /** The only row on its card. */
  single: boolean;
  /** The name at the top of the report: a row that repeats it leaves it out. */
  subjectName?: string | null;
  /** The source's short name, for "Open at …". */
  sourceName: string;
  /** How many records render identically to this one, including it. */
  siblingCount?: number;
  riskSignals: RiskSignal[];
  /** The lookup's full top-level signal list — scoped per bundle in
   *  DeepenBlock so cross-source findings can badge this graph too. */
  subjectSignals?: RiskSignal[];
  preloadedStmtCount?: number;
  preloadedBreakdown?: BodsBreakdown;
  /** Right-aligned control shown inline with the entity title (e.g. See timeline). */
  titleAccessory?: React.ReactNode;
}) {
  const [showDiagram,    setShowDiagram]    = useState(false);
  const [showStatements, setShowStatements] = useState(false);
  const [showJson,       setShowJson]       = useState(false);
  const [detail,  setDetail]  = useState<DeepenResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error,   setError]   = useState<string | null>(null);
  const panelId = useId();
  const saved = useSavedReport();

  const anyOpen = showDiagram || showStatements || showJson;
  const rowChips = riskSignals.filter(isRiskFinding);
  const showName = !single || !sameName(hit.name, subjectName);
  const siblings = siblingNote(siblingCount);
  const limits = rowLimits(hit);
  const recordUrl = LISTS_OWN_LINKS.has(hit.source_id) ? null : sourceEntityUrl(hit.source_id, hit);

  async function ensureFetched() {
    if (detail || loading) return;
    // Phase 217: on a saved report the drawer shows the mapping made when the
    // check ran — never a /deepen call for today's record.
    if (saved) {
      const kept = saved.deepen(hit.source_id, hit.hit_id);
      if (kept) setDetail(kept);
      else setError(NOT_DEEPENED_IN_SAVED);
      return;
    }
    setLoading(true);
    setError(null);
    try {
      const data = await deepen(hit.source_id, hit.hit_id, hit.identifiers?.gb_coh);
      setDetail(data);
    } catch (e) {
      setError(String(e));
    } finally {
      setLoading(false);
    }
  }

  function toggleDiagram()    { ensureFetched(); setShowDiagram(v    => !v); }
  function toggleStatements() { ensureFetched(); setShowStatements(v => !v); }
  function toggleJson()       { ensureFetched(); setShowJson(v       => !v); }

  // Use post-click detail count when available; fall back to the pre-loaded count
  // from the bods_counts SSE event (available before any pill is clicked).
  const stmtCount = detail?.bods.length ?? preloadedStmtCount ?? 0;
  const hasKnownCount = detail !== null || preloadedStmtCount !== undefined;

  // A single (or zero) BODS statement is one entity with no relationships —
  // there is no ownership graph to draw, so suppress the Visualise strip. While
  // the count is still unknown (source not yet deepened) we keep the strip so
  // the affordance isn't withheld prematurely.
  const showGraphStrip = !hasKnownCount || stmtCount > 1;

  // If the strip was opened while the count was still unknown and the source
  // then resolves to ≤ 1 statement, the strip disappears — so close the diagram
  // too, otherwise it would be stuck open with no control to hide it.
  useEffect(() => {
    if (!showGraphStrip && showDiagram) setShowDiagram(false);
  }, [showGraphStrip, showDiagram]);

  // Graph-flavoured subtitle for the Visualise strip. Use the loaded detail
  // when available, otherwise the entity/relationship split streamed up front
  // via the bods_counts SSE event; fall back to a descriptive label only when
  // neither is known yet.
  const breakdown: BodsBreakdown | undefined = detail
    ? {
        entities: detail.bods.filter((s) => (s as Record<string, unknown>).recordType === "entity").length,
        persons: detail.bods.filter((s) => (s as Record<string, unknown>).recordType === "person").length,
        relationships: detail.bods.filter((s) => (s as Record<string, unknown>).recordType === "relationship").length,
      }
    : preloadedBreakdown;
  const graphMeta = breakdown
    ? `${graphPartiesLabel(breakdown.entities, breakdown.persons ?? 0)} · ${breakdown.relationships} ${breakdown.relationships === 1 ? "relationship" : "relationships"}`
    : "Interactive ownership & control graph";

  // The chip is labelled by what is in the diagram — "14 entities" tells a
  // reader whether opening it is worth the click, where "Explore the
  // ownership graph" does not. Falls back to the neutral noun while the count
  // is still unknown rather than inventing one.
  const partyLabel = breakdown
    ? graphPartiesLabel(breakdown.entities, breakdown.persons ?? 0)
    : "Diagram";

  // One disclosure replaces v1's two mono text links. It starts open when a
  // tile's content is already showing, so the drawer never hides what is on
  // screen — that would leave a graph visible with no control to close it.
  const [dataOpen, setDataOpen] = useState(false);
  const drawerId = `${panelId}-drawer`;
  // Closing the drawer while a tile's content is open would hide the only
  // control for it — the tiles are the sole toggles for records and JSON, and
  // the row has no chip for either. So closing also closes what it opened.
  const toggleData = () => {
    setDataOpen((open) => {
      if (open) {
        setShowStatements(false);
        setShowJson(false);
        setShowDiagram(false);
      }
      return !open;
    });
  };
  useEffect(() => {
    if (showDiagram || showStatements || showJson) setDataOpen(true);
  }, [showDiagram, showStatements, showJson]);

  return (
    <li className="px-5 py-4">
      {/* The record's name, unless the card has one row and it is the name at
          the top of the report. The link to the record is in the action row. */}
      {(showName || hit.is_stub) && (
        <div className="font-head font-bold text-oo-lead text-oo-ink leading-snug min-w-0">
          {hit.name}
          {hit.is_stub && (
            <span className="ml-2 text-[11px] font-mono bg-amber-50 text-amber-800 border border-amber-200 rounded px-1.5 py-0.5">
              stub
            </span>
          )}
        </div>
      )}
      {/* Phase 122: lead with what the source said, not with what it is
          called. `finding` is a sentence built by the adapter from fields it
          already parsed; `summary` is the identifier fragment it has always
          been ("GB · registered entity"). A source with no template yet
          falls back to the fragment, so the migration can land one adapter
          at a time without any row looking broken. */}
      <HitFinding hit={hit} single={single} />
      <BrregAccountsFacts hit={hit} />
      <RegisterDocuments hit={hit} />
      {/* What the collapsed rows were. Said in the row's own voice rather
          than as a count beside the title: the number is about the source's
          holdings, and the drawer below shows one of them. */}
      {siblings &&
        (single ? (
          <NoteRow heading="Same records">{siblings}</NoteRow>
        ) : (
          <p className="text-oo-meta text-oo-muted mt-1 leading-[1.5]">{siblings}</p>
        ))}
      <MentionsBreakdown hit={hit} />
      <TedAwardsList hit={hit} />
      <ChileCompraRecordsList hit={hit} />
      <AusTenderContractsList hit={hit} />
      <KimdisContractsList hit={hit} />
      <DgcpContractsList hit={hit} />
      <MTenderAwardsList hit={hit} />
      <ProzorroContractsList hit={hit} />
      <ComprasGovBrAwardsList hit={hit} />
      <BgPpaContractsList hit={hit} />
      <SeaoQuebecAwardsList hit={hit} />
      <GrantsCanadaAgreementsList hit={hit} />
      <FindTenderAwardsList hit={hit} />
      {/* What the finding would overstate without: lib/sourceNotes.ts. */}
      {limits.map((line) => (
        <p key={line} className="mt-2 text-oo-small text-oo-muted">
          {line}
        </p>
      ))}
      {/* Risk findings only (Phase 245). A structural observation — "No
          parent in GLEIF (exempt)" — is what the row's own sentence above
          already says, and the Risk signals section says it again with its
          evidence; a third chip here was the repeat the Opus 5.5 check
          counted. A risk chip stays: it attributes a finding to a source. */}
      {rowChips.length > 0 && (
        <div className="mt-2 flex flex-wrap gap-1">
          {rowChips.map((sig, i) => (
            <RiskChip key={`${sig.code}-${i}`} signal={sig} compact />
          ))}
        </div>
      )}

      {/* The v2 action group: three equal-weight chips labelled by what they
          contain. v1 gave the graph a full-width blue strip and demoted the
          rest to 11px mono links, which is the data model as the interface. */}
      <div className="mt-3 flex flex-wrap items-center gap-2">
        {showGraphStrip && (
          <ActionChip
            onClick={toggleDiagram}
            expanded={showDiagram}
            controls={panelId}
            tone="network"
            icon={
              <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
                <circle cx="6" cy="6" r="2.3" /><circle cx="18" cy="6" r="2.3" />
                <circle cx="12" cy="18" r="2.3" />
                <path d="M8 7.5 10.7 15.6M16 7.5 13.3 15.6M8.5 6h7" />
              </svg>
            }
          >
            {showDiagram ? "Hide diagram" : breakdown ? `Diagram · ${partyLabel}` : partyLabel}
          </ActionChip>
        )}
        {titleAccessory}
        <ActionChip
          onClick={toggleData}
          expanded={dataOpen}
          controls={drawerId}
        >
          Records and data
          <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor"
            strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"
            className={`transition-transform ${dataOpen ? "rotate-180" : ""}`}>
            <path d="m6 9 6 6 6-6" />
          </svg>
        </ActionChip>
        {recordUrl && <ActionLink href={recordUrl}>Open at {sourceName}</ActionLink>}
      </div>

      {/* The Data drawer: a menu of what this source holds, in human clauses.
          Each tile opens the thing it names; the two that only describe what a
          download contains are not buttons. */}
      {dataOpen && (
        <div id={drawerId} className="mt-3 border-t border-oo-rule pt-3">
          <div className="grid gap-2.5" style={{ gridTemplateColumns: "repeat(auto-fit, minmax(210px, 1fr))" }}>
            {showGraphStrip && (
              <DataTile
                title="Ownership diagram"
                meta={graphMeta}
                action="Open diagram →"
                tone="network"
                open={showDiagram}
                onClick={toggleDiagram}
                controls={panelId}
              />
            )}
            <DataTile
              title="Structured records"
              meta={hasKnownCount ? `${stmtCount} statement${stmtCount === 1 ? "" : "s"}, BODS v0.4` : "Mapped to BODS v0.4"}
              action="Open records →"
              open={showStatements}
              onClick={toggleStatements}
              controls={panelId}
            />
            <DataTile
              title="Original response"
              meta={saved ? "Mapped records as JSON; the raw response is not kept" : "JSON, as the source sent it"}
              action="Open response →"
              open={showJson}
              onClick={toggleJson}
              controls={panelId}
            />
          </div>
        </div>
      )}

      {/* Expanded content */}
      {anyOpen && (
        <div id={panelId} className="mt-4 bg-oo-bg rounded-oo p-4 text-oo-meta">
          {loading && <p className="text-oo-muted" role="status">Fetching…</p>}
          {error && error === NOT_DEEPENED_IN_SAVED && (
            <p className="text-oo-muted" role="status">{error}</p>
          )}
          {error && error !== NOT_DEEPENED_IN_SAVED && (
            <p className="text-red-700" role="alert">{error}</p>
          )}
          {detail  && (
            <DeepenBlock
              detail={detail}
              entityName={hit.name}
              showDiagram={showDiagram}
              showStatements={showStatements}
              showJson={showJson}
              subjectSignals={subjectSignals}
            />
          )}
        </div>
      )}
    </li>
  );
}

// ---------------------------------------------------------------------
// SkeletonSourceCard — pulsing placeholder while a source is in flight
// ---------------------------------------------------------------------

export function SkeletonSourceCard() {
  return (
    <>
      <span role="status" className="sr-only">Source result still loading</span>
      <article className="bg-white border border-oo-rule rounded-oo motion-safe:animate-pulse" aria-hidden>
        <header className="px-5 py-3 border-b border-oo-rule flex items-start justify-between gap-3">
          <div className="h-4 bg-oo-rule rounded w-44" />
          <div className="h-3 bg-oo-rule rounded w-12 mt-0.5" />
        </header>
        <div className="px-5 py-4 space-y-2.5">
          <div className="h-3 bg-oo-rule rounded w-3/4" />
          <div className="h-3 bg-oo-rule rounded w-1/2" />
          <div className="h-3 bg-oo-rule rounded w-2/3" />
        </div>
      </article>
    </>
  );
}

// ---------------------------------------------------------------------
// SourceBucketCard — per-source result card
// ---------------------------------------------------------------------

// Phase 190 removed `TIMELINE_SOURCES` and the "Changes over time" button it
// gated on gleif / companies_house / nz_companies / ariregister / cvr_denmark.
// Every one of those five mounted the same `<HistoryTimeline lei=…>` — the
// entity-wide, all-source timeline — so the button never showed that source's
// history, it showed every source's, up to five identical copies per report,
// under a heading that implied otherwise and with no URL to any of them. The
// merged timeline is the History tab now, fetched once.

/**
 * How many rows a source card shows before folding the rest behind a "Show
 * more" chip, per source. A source with no entry shows every row — which is
 * every source but one, because almost every card has one or two rows.
 *
 * EveryPolitician is the exception: it is screened once per related person,
 * so a large company's card carries a row per name that matched a politician
 * (twelve for Equinor), and the list pushed every card below it off the
 * screen. The limit counts rendered rows — after `groupHitsForDisplay` has
 * collapsed identical records — so "Show N more" is a promise about rows the
 * reader will actually see.
 */
export const COLLAPSED_ROW_LIMIT: Readonly<Record<string, number>> = {
  everypolitician: 5,
};

export function SourceBucketCard({
  bucket,
  riskByHit,
  subjectSignals = [],
  bodsCountMap = {},
  bodsBreakdownMap = {},
  onRetry,
  retrying = false,
  limit,
  liveness,
  extra,
  disclosure,
  info,
  subjectName,
}: {
  bucket: SourceBucket;
  riskByHit: Record<string, RiskSignal[]>;
  /** The lookup's full top-level signal list. `riskByHit` only carries the
   *  signals attributed to a hit in this bucket; cross-source (`RELATED_*`)
   *  findings are assessed against the merged bundle and are keyed to a
   *  statement, not a hit — so they need the whole list to be scoped from. */
  subjectSignals?: RiskSignal[];
  bodsCountMap?: Record<string, number>;
  bodsBreakdownMap?: Record<string, BodsBreakdown>;
  /** Re-run this source via /lookup-source — shown on error cards. */
  onRetry?: () => void;
  retrying?: boolean;
  /** What the card does not show, in a few words and always in view (GLEIF's
   *  first page of subsidiaries). An explanation goes in a `NoteRow`. */
  limit?: string;
  /** The source's own entry in /sources: what it is and its licence. */
  info?: Pick<SourceInfo, "description" | "license" | "attribution">;
  /** The name at the top of the report. */
  subjectName?: string | null;
  /** A band rendered inside the card, below the rows — for content that
   *  belongs to the source rather than to any one of its results (OpenAleph's
   *  archive matches). It used to be a second white card stacked underneath,
   *  which read as an unrelated widget that happened to be adjacent. */
  extra?: React.ReactNode;
  /** How current this source's payload is — badged in the header when it is
   *  anything other than a fresh live call. */
  liveness?: SourceLiveness;
  /** What this source says about the subject's owners (`disclosure_status`):
   *  one chip per value, for what it covers. Describes; never a finding. */
  disclosure?: SourceDisclosure;
}) {
  const savedReport = useSavedReport();
  const note = useNote();
  const [noteSlot, setNoteSlot] = useState<HTMLElement | null>(null);
  // New Zealand: each director's and shareholder's other companies on the
  // register are on their BackgroundCheck card (moved from here, 19 Oct 2026);
  // the card says where, so a reader who looked here finds them. Not on a
  // saved report, which has no BackgroundCheck tab.
  const nzPeopleNote =
    !savedReport &&
    bucket.sourceId === "nz_companies" &&
    !bucket.error &&
    bucket.hits.some((h) => !h.is_stub);
  // Charity Commission: a charitable company's trustees are also its
  // directors at Companies House, left as separate people (Stephen, D3).
  const ccewDirectorsNote = !bucket.error && ccewDirectorsNoteApplies(bucket.sourceId, bucket.hits);
  // Rows past the source's limit stay folded until asked for. Every row is
  // still rendered once expanded, and the risk signals for the folded ones
  // are in the Risk signals section regardless — folding hides nothing that
  // is not said elsewhere on the page.
  const [rowsExpanded, setRowsExpanded] = useState(false);
  const rowListId = useId();
  const groups = groupHitsForDisplay(bucket.hits);
  const rowLimit = COLLAPSED_ROW_LIMIT[bucket.sourceId];
  const foldable = rowLimit !== undefined && groups.length > rowLimit;
  const shownGroups = foldable && !rowsExpanded ? groups.slice(0, rowLimit) : groups;
  const hiddenRows = groups.length - shownGroups.length;
  const ownWords = entryDetails(chipEntries(disclosure, { cardFailed: Boolean(bucket.error) }));

  return (
    <NoteSlot slot={note.open ? noteSlot : null}>
    <article
      id={`oc-source-${bucket.sourceId}`}
      className={`rounded-oo border scroll-mt-24 transition-shadow ${
        bucket.error ? "border-oo-warn-border bg-oo-warn-bg" : "border-oo-rule bg-white"
      }`}
    >
      <header className="px-5 py-3 border-b border-oo-rule flex items-center justify-between gap-3">
        {/* Freshness sits inline beside the name (Phase 126), not on its own
            line beneath it: the v2 design puts every row's freshness on the
            same baseline so the column can be scanned in one pass. */}
        <div className="min-w-0 flex flex-wrap items-center gap-2.5">
          <h3 className="font-head font-bold text-oo-lead text-oo-ink">
            {bucket.sourceName}
          </h3>
          {!bucket.error && <LivenessBadge info={liveness} />}
          {bucket.error && (
            <span className="rounded-full border border-oo-warn-border bg-white px-2.5 py-0.5 text-oo-meta font-medium text-oo-warn-text">
              Did not answer
            </span>
          )}
          <DisclosureChips
            disclosure={disclosure}
            cardFailed={Boolean(bucket.error)}
            words={false}
            className=""
          />
        </div>
        <NoteButton note={note} about={bucket.sourceName} iconOnlyOnPhone>
          About this source
        </NoteButton>
      </header>
      {/* One note for the whole card. The rows below add to it from where they
          are (`NoteRow`), between what the source is and how old its data is. */}
      <NoteBox
        note={note}
        title={bucket.sourceName}
        onSlot={setNoteSlot}
        className="mx-5 mt-4"
        after={
          <>
            {!bucket.error && liveness && <NoteRow heading="Date">{livenessTitle(liveness)}.</NoteRow>}
            {info && (
              <NoteRow heading="Reuse">
                {info.license}. {info.attribution}
              </NoteRow>
            )}
          </>
        }
      >
        {info && <NoteRow heading="What it is">{info.description}</NoteRow>}
        {(SOURCE_NOTES[bucket.sourceId] ?? []).map((n) => (
          <NoteRow key={n.heading} heading={n.heading}>
            {n.text}
          </NoteRow>
        ))}
        {ownWords.length > 0 && <NoteRow heading="In its own words">{ownWords.join("; ")}.</NoteRow>}
      </NoteBox>
      {bucket.error && (
        <div className="px-5 py-3 flex flex-wrap items-center justify-between gap-3">
          <p className="text-oo-small text-oo-warn-text" role="alert">
            Did not answer — {bucket.error}. Nothing was checked here, so treat
            this source as unknown rather than clear.
          </p>
          {onRetry && (
            <button
              type="button"
              onClick={onRetry}
              disabled={retrying}
              className="shrink-0 rounded-oo border border-oo-warn-border px-3 py-1.5 text-oo-small font-semibold text-oo-warn-text transition-colors hover:bg-oo-warn-bg disabled:opacity-50"
            >
              {retrying ? <span role="status">Retrying…</span> : "Try again"}
            </button>
          )}
        </div>
      )}
      {bucket.hits.length === 0 && !bucket.error && (
        <p className="px-5 py-3 text-oo-small text-oo-muted">No results.</p>
      )}
      {/* One row per distinct rendering, not per record. A live BP lookup put
          four identical OpenAleph rows here — four real PSC records whose
          only difference is not on the record. See lib/hitGroups.ts. */}
      <ul id={rowListId} className="divide-y divide-oo-rule">
        {shownGroups.map((group) => (
          <HitRow
            key={`${group.lead.source_id}:${group.lead.hit_id}`}
            hit={group.lead}
            single={groups.length === 1}
            subjectName={subjectName}
            sourceName={shortSourceName(bucket.sourceName)}
            siblingCount={group.count}
            riskSignals={riskByHit[`${group.lead.source_id}:${group.lead.hit_id}`] ?? []}
            subjectSignals={subjectSignals}
            preloadedStmtCount={bodsCountMap[`${group.lead.source_id}:${group.lead.hit_id}`]}
            preloadedBreakdown={bodsBreakdownMap[`${group.lead.source_id}:${group.lead.hit_id}`]}
          />
        ))}
      </ul>
      {foldable && (
        <div className="px-5 pb-4">
          <ActionChip
            onClick={() => setRowsExpanded((v) => !v)}
            expanded={rowsExpanded}
            controls={rowListId}
          >
            {rowsExpanded ? "Show fewer" : `Show ${hiddenRows} more`}
          </ActionChip>
        </div>
      )}
      {nzPeopleNote && <NoteRow heading="People">{NZ_PEOPLE_NOTE}</NoteRow>}
      {ccewDirectorsNote && <NoteRow heading="People">{CCEW_DIRECTORS_NOTE}</NoteRow>}
      {extra}
      {bucket.boAccess && !bucket.error && <BoAccessNote notice={bucket.boAccess} />}
      {limit && <p className="px-5 pb-4 text-oo-small text-oo-muted">{limit}</p>}
    </article>
    </NoteSlot>
  );
}
