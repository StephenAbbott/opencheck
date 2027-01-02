/**
 * Thin typed client for the OpenCheck backend.
 *
 * Phase 1 surface: /health, /sources, /search, /stream (SSE), /deepen.
 * Phase 2 surface: /lookup-stream (SSE, LEI-anchored progressive lookup).
 */

import type { PendingScreen } from "./screeningProgress";
import type { DailyDay, DailyIndex } from "./dailyChanges";
import type { DisclosureStatusPayload } from "./disclosureStatus";
import type { OwnershipAnswer } from "./ownershipAnswer";
import type { IntegratedOwnershipPayload } from "./integratedOwnership";
import type { LegalFormList } from "./searchFilters";
import { trackEvent } from "./analytics";
import { isRegisterSubject, subjectParams } from "./registerSubject";
import type { Liveness, SourceLiveness } from "../components/cdd/LivenessBadge";
import type {
  DecisionStatus,
  EvidenceKind,
  Watch,
  WatchContextPatch,
  WatchDecision,
  WatchlistPayload,
} from "./watchlist";
import type { RegisterRecord } from "./registerLinks";

export type { Liveness, SourceLiveness };

export type SearchKind = "entity" | "person";

/** EU/EEA beneficial ownership access notice for a national register, computed
 *  by the backend from the country's `restricted_from` date and today. */
export interface BoAccessNotice {
  status: "restricted" | "becoming_restricted";
  country_code: string;
  country_name: string;
  /** ISO date the restriction takes effect — only set for `becoming_restricted`. */
  effective_date: string | null;
  access_url: string | null;
  /** The beneficial ownership register's own name and home page. It can be a
   * different register from the source the card shows (Ireland: the CRO card,
   * the RBO register), so the note names it. */
  register_name?: string | null;
  register_url?: string | null;
  register_covers?: string[];
}

export interface SourceInfo {
  id: string;
  name: string;
  homepage: string;
  description: string;
  license: string;
  attribution: string;
  supports: SearchKind[];
  requires_api_key: boolean;
  live_available: boolean;
  /** "cdd" = customer due diligence / compliance; "esg" = environmental, social and governance. */
  category: "cdd" | "esg";
  /** True for official national company / BO registers (e.g. Companies House, Bolagsverket). */
  is_national_register: boolean;
  /** ISO 3166-1 alpha-2 code for national registers; null for global sources. */
  country?: string | null;
  /** EU/EEA beneficial ownership access notice, or null when unrestricted. */
  bo_access?: BoAccessNotice | null;
}

export interface SourceHit {
  source_id: string;
  hit_id: string;
  kind: SearchKind;
  name: string;
  /** Identifier fragment ("GB · registered entity") — what the search-result
   *  rows, the share card and og_image.py have always consumed. */
  summary: string;
  /** One plain-English sentence saying what this source actually said about
   *  the subject, built by the adapter from fields it already parsed
   *  (`opencheck/findings.py`). Absent for sources with no template yet, and
   *  for payloads recorded before Phase 122 — the row falls back to
   *  `summary`, so an un-migrated source looks like v1 rather than broken. */
  finding?: string | null;
  identifiers: Record<string, string>;
  raw: Record<string, unknown>;
  is_stub: boolean;
  /** How current this payload is — see LivenessBadge. Defaults to "stub" so a
   *  source that declares nothing under-claims rather than over-claims. */
  liveness?: Liveness;
  /** When OpenCheck actually obtained the payload; null when nothing was
   *  fetched (stub and curated data). */
  retrieved_at?: string | null;
  /** Links to the register's own documents (filed accounts, a gazette's act,
   *  a filing), newest first, at most ten. Never fetched by OpenCheck
   *  (`lib/registerDocuments.ts`). Absent on payloads recorded before. */
  documents?: import("./registerDocuments").RegisterDocument[];
  /** How many documents the source listed before the cut to ten. */
  documents_total?: number;
}

export interface CrossSourceLink {
  key: string;
  key_value: string;
  confidence: "strong" | "possible";
  /** Independent origins among `hits` after source lineage (GLEIF +
   *  OpenSanctions sharing an LEI is one). Absent on payloads recorded before
   *  Phase 150; the client recomputes from `lineage.ts` regardless. */
  independent_source_count?: number;
  hits: { source_id: string; hit_id: string; name: string }[];
}

/** A name-only "likely same" entity candidate (same name + jurisdiction, no
 *  shared identifier) — a human-review suggestion, never a confirmed match.
 *  `a`/`b` are entity BODS statementIds; `a_name`/`b_name`/`jurisdiction` are
 *  carried so the report can render the pair without the BODS bundle. */
export interface PossiblySameEntity {
  a: string;
  b: string;
  reason: string;
  a_name: string;
  b_name: string;
  jurisdiction: string;
  /** Which source asserted each record — context for the human review. */
  a_source?: string;
  b_source?: string;
}

/** A single risk signal — see backend opencheck/risk.py for the rule list. */
export interface RiskSignal {
  code: string;
  confidence: "high" | "medium" | "low";
  summary: string;
  source_id: string;
  hit_id: string;
  evidence: Record<string, unknown>;
  /** `"risk"` (default) or `"context"`. A *context* signal is a structural
   * observation, not an adverse finding — show it, but never present it as
   * a risk or count it in "N risk signals". Optional so cached responses
   * predating the field still parse; treat a missing value as `"risk"`. */
  kind?: "risk" | "context";
}

/** One derived risk check that did not fully run for this lookup (issue
 * #50). An empty risk_signals list alongside a non-empty degraded list is
 * NOT a clean screen — the affected signals were never fully screened.
 * Carries counts only, never related-party names. */
export interface DegradedSource {
  /** Upstream adapter id ("opensanctions", "icij", ...); "opencheck" when
   *  the failure happened before reaching any upstream. */
  source_id: string;
  /** Which derived check degraded ("cross_source_names", "icij_offshore_leaks"). */
  check: string;
  /** Risk codes whose absence is now unreliable. */
  affected_signals: string[];
  /** Human-readable failure summary — counts only. */
  detail: string;
  /** ``truncated`` (Phase 279): the screen ran, but OpenCheck's per-lookup
   *  limit left the lowest-ranked related parties unread. Not retryable. */
  reason:
    | "upstream_error"
    | "timeout"
    | "not_configured"
    | "rate_limited"
    | "truncated"
    | "budget_spent"
    | "pending";
}

/** One informational related-party match from OpenAleph percolation
 * (Phase 96): an attributed, similarity-gated hit whose topics map to no
 * RELATED_* risk code — leak/court collections, poi, corp.disqual.
 * Name-derived — never identifier corroboration. */
export interface OpenAlephScreeningMatch {
  /** BODS statementId of the related party the match attributes to. */
  statement_id: string;
  /** The related-party name that was screened. */
  search_name: string;
  kind: "person" | "entity";
  /** The OpenAleph record's own (closest) name. */
  matched_name: string;
  entity_id: string;
  /** Collection label, e.g. "Russian Oligarch Database". */
  collection: string;
  /** Public OpenAleph UI link for the matched record. */
  url: string;
  topics: string[];
  /** The exact phrase of ours the percolator fired on. */
  surface_form: string;
  percolator_match: string[];
  score: number;
}

export interface SearchResponse {
  query: string;
  kind: SearchKind;
  hits: SourceHit[];
  errors: Record<string, string>;
  cross_source_links: CrossSourceLink[];
  risk_signals: RiskSignal[];
}

export interface LookupResponse {
  lei: string;
  legal_name: string | null;
  /** `legal_name` in Latin letters, when it is filed in another script, and
   *  where that reading comes from (`lib/latinNames.ts`). Absent otherwise. */
  legal_name_latin?: string | null;
  legal_name_latin_basis?: string | null;
  jurisdiction: string | null;
  derived_identifiers: Record<string, string>;
  /** Phase 296 — see LookupGleifDoneEvent.register_record. */
  register_record?: RegisterRecord | null;
  query: string;
  kind: SearchKind;
  hits: SourceHit[];
  errors: Record<string, string>;
  cross_source_links: CrossSourceLink[];
  possibly_same_entities: PossiblySameEntity[];
  risk_signals: RiskSignal[];
  degraded_sources: DegradedSource[];
  openaleph_screening?: OpenAlephScreeningMatch[];
  /** How current each source's payload is, keyed by source_id. Sibling to
   *  degraded_sources: data that is not current must not read as live. */
  source_liveness?: Record<string, SourceLiveness>;
  /** How big the mapped graph is. Absent on payloads recorded before this
   *  field existed, which is why every consumer treats it as optional. */
  graph_shape?: GraphShape;
  /** One deterministic sentence stating what the check found — built from
   *  the signals and degradations by the backend (`opencheck/verdict.py`),
   *  never by a model, so the page, the PDF, the share card and the API
   *  cannot disagree. Absent on payloads recorded before Phase 122. */
  verdict?: string | null;
  /** What the registers say the subject *is* (Phase 154) — see
   *  `SubjectProfile`. Absent on payloads recorded before this field existed. */
  subject_profile?: SubjectProfile | null;
  /** What is knowable about a company in the subject's jurisdiction
   *  (Phase 224) — see `KnowabilityStatement`. Absent on payloads recorded
   *  before this field existed, and null when the jurisdiction is unknown. */
  knowability?: KnowabilityStatement | null;
  /** What is knowable along the ownership path (Phase 226) — see
   *  `KnowabilityChain`. Absent on payloads recorded before this field existed. */
  knowability_chain?: KnowabilityChain | null;
  /** Integrated ownership along the path (Phase 339) — each party above the
   *  subject with its figure per source, frozen with the run. Context only,
   *  never a signal. Absent on payloads recorded before this field existed. */
  integrated_ownership?: IntegratedOwnershipPayload | null;
  /** What each source says about the subject's owners — one normalised value
   *  per source, frozen with the run (`lib/disclosureStatus.ts`). Describes;
   *  never a signal. Absent on payloads recorded before this field existed. */
  disclosure_status?: DisclosureStatusPayload | null;
  /** The sentence that answers "Who owns and controls it?", with the bar, the
   *  diagram and the source behind it (backend `opencheck/ownership_answer.py`).
   *  Null when it could not be worked out, absent on reports saved before
   *  23 Dec 2026. */
  ownership_answer?: OwnershipAnswer | null;
  /** The subject's primary stock-exchange listing from LSEG PermID
   *  (Phase 236) — see `PrimaryListing`. Absent when no PermID key is
   *  configured and on payloads recorded before this field existed; absence
   *  is never "not listed". */
  listing?: PrimaryListing | null;
  /** Institutional shareholders from SEC Form 13F (Phase 334) — see
   *  `Form13fPayload`. Never ownership. Absent when no security of the
   *  company is in the index, and on payloads recorded before this field. */
  form13f?: Form13fPayload | null;
  /** Production locations GLEIF and Open Supply Hub pair with the LEI (the
   *  Open Supply Hub ticket) — see `ProductionLocationsPayload`. Never
   *  ownership. Absent when the file names no location for the LEI, and on
   *  payloads recorded before this field. */
  production_locations?: ProductionLocationsPayload | null;
  /** Links to the group's country-by-country tax reports on Taxplorer (the
   *  Taxplorer ticket) — see `TaxReportsPayload`. Absent when no match names
   *  the LEI, and on payloads recorded before this field. */
  tax_reports?: TaxReportsPayload | null;
  bods: Record<string, unknown>[];
  bods_issues: string[];
  license_notices: { source_id: string; hit_id: string; notice: string }[];
}

/** The `listing` event (Phase 236): the subject's primary stock-exchange
 *  listing according to LSEG PermID, frozen with the run. PermID names one
 *  primary quote, so this is never the company's full list of listings.
 *  `status` "not_listed" = PermID records no primary quote; "unavailable" =
 *  PermID gave no usable answer (`reason`: timeout, rate_limited,
 *  upstream_error, or bad_response — a 2xx that was not JSON; `detail` says
 *  what it sent) — said on the line, never a degraded screen. `link` is a verified venue page ("listing") or the
 *  venue's search page ("search") — never a filings page — or null. */
export interface PrimaryListing {
  source_id: "permid";
  attribution: string;
  licence: string;
  lei: string;
  status: "listed" | "not_listed" | "unavailable";
  as_of: string;
  organisation: { permid: string; url: string } | null;
  quote: {
    permid: string;
    url: string;
    name: string | null;
    ticker: string | null;
    mic: string | null;
    ric: string | null;
    exchange_code: string | null;
    instrument_permid: string | null;
  } | null;
  exchange: { name: string; country: string } | null;
  link: { url: string; kind: "listing" | "search" } | null;
  reason?: string;
  detail?: string;
}

/** One manager's reported position in one security (Phase 334). `value` is
 *  null when the filer still reports in thousands (`value_note` says so);
 *  `percent` only when the backend's three gates held. */
export interface Form13fPosition {
  manager: string;
  manager_cik: string | null;
  shares: number;
  value: number | null;
  value_note: string | null;
  value_check: "ok" | "thousands" | "unchecked" | string;
  percent: number | null;
  discretion: string | null;
  filed: string | null;
  amended: boolean;
  confidential_treatment: boolean;
  report_type: string | null;
  included_managers: number | null;
}

/** One listed security: its twenty largest positions by shares. */
export type Form13fPercentUnavailableReason =
  | "adr"
  | "multiple_classes"
  | "no_cik"
  | "no_shares_outstanding"
  | "shares_outstanding_out_of_date";

export interface Form13fSecurity {
  cusip: string;
  issuer_name: string | null;
  title_of_class: string | null;
  is_adr: boolean;
  adr_note: string | null;
  /** Why no percentage was computed (`form13f.PERCENT_UNAVAILABLE`), null
   *  when one was; absent on a payload frozen before it existed. */
  percent_unavailable_reason?: Form13fPercentUnavailableReason | null;
  matched_via: string[];
  managers_reported: number;
  managers_shown: number;
  managers_more: number;
  left_out: number;
  shares_outstanding: {
    shares: number;
    as_of: string;
    accession: string | null;
    basis: string;
  } | null;
  positions: Form13fPosition[];
}

/** One OS ID in the `production_locations` event. `level` "site": the LEI
 *  is the location's own legal entity; "parent": Open Supply Hub names the
 *  company as the location's parent company. */
export interface ProductionLocation {
  os_id: string;
  level: "site" | "parent";
  url: string;
}

/** The `production_locations` event (the Open Supply Hub ticket): the OS IDs
 *  GLEIF's OS ID to LEI file pairs with the LEI, frozen with the run. Context
 *  only — never ownership, never the graph, never a signal. */
export interface ProductionLocationsPayload {
  status: "found";
  total: number;
  site: number;
  parent: number;
  locations: ProductionLocation[];
  file_name: string | null;
  as_of: string | null;
  source_url: string;
  summary: string | null;
}

/** One Taxplorer page in the `tax_reports` event: the group as Taxplorer
 *  names it, and the parent company it names for the group. */
export interface TaxReport {
  group: string;
  parent: string;
  url: string;
}

/** The `tax_reports` event (the Taxplorer ticket): links only, matched by
 *  OpenCheck on legal name and country. No tax figure is ever in it. */
export interface TaxReportsPayload {
  status: "found";
  reports: TaxReport[];
  match_basis: string;
  matched_on: string | null;
  source_url: string;
  summary: string | null;
}

/** The `form13f` event (Phase 334): the institutional investment managers
 *  that reported a position in the company's securities on Form 13F, frozen
 *  with the run. **Not beneficial ownership** — never in the graph, never a
 *  signal, never totalled. `status` "out_of_date" carries no securities and
 *  a `line` saying why. */
export interface Form13fPayload {
  status: "found" | "out_of_date";
  period: string | null;
  filed_through: string | null;
  built_at: string | null;
  attribution: string;
  caveat: string;
  disclaimer: string;
  notes: string[];
  source_url: string;
  line: string;
  not_listed_note?: string | null;
  securities: Form13fSecurity[];
}

/** One adapter reading the subject's jurisdiction, as `opencheck_reads`
 *  derives it from the REGISTRY — never typed by hand. */
export interface KnowabilitySourceRead {
  source_id: string;
  name: string;
  requires_api_key: boolean;
  reads_beneficial_owners: boolean;
}

/** The per-jurisdiction "what is knowable here" statement (Phase 223/224):
 *  who may see beneficial owners there, what the register records and what
 *  OpenCheck reads of it. `sentence` is server-built and dated, so the page,
 *  the PDF and the MCP summary cannot disagree; `fields` is the per-field
 *  list behind it, `sources` the URLs Stephen recorded, `last_verified` the
 *  day he checked the row (null = unverified draft). Describes, never judges:
 *  nothing here is a signal and it must never be rendered in a risk tone.
 *  `as_of` is the day the sentence was rendered — on a saved report, the day
 *  of the run, not today. */
/** The `knowability_chain` event (Phase 226): every jurisdiction on the
 *  upward ownership path from the subject — subject first, then path order,
 *  ended links included — with one statement per code, frozen with the run.
 *  It is the run's own depth; FullCheck extends it client-side as it expands,
 *  through `fetchKnowability`, and a saved report shows exactly this. */
export interface KnowabilityChain {
  subject: string | null;
  codes: string[];
  statements: KnowabilityStatement[];
  as_of: string;
}

/** `GET /knowability?jurisdictions=…` — pure, cached an hour on the server. */
export interface KnowabilityResponse {
  statements: KnowabilityStatement[];
  known_codes: string[];
  generated_at: string | null;
  as_of: string;
}

export interface KnowabilityStatement {
  code: string;
  name: string;
  sentence: string;
  sentences: string[];
  stated_absence: boolean;
  review_status: "verified" | "unverified" | "absent";
  last_verified?: string | null;
  access?: string | null;
  access_since?: string | null;
  next_change_expected?: string | null;
  fields: Record<string, unknown>;
  opencheck_reads: KnowabilitySourceRead[];
  sources: { url: string; title?: string | null }[];
  as_of?: string;
}

/** One profile fact and who states it. `sources` are the adapter ids whose
 *  value agrees with `value`; `independent_sources` counts them through the
 *  lineage table (OpenCorporates republishing Companies House is one). */
export interface SubjectProfileFact {
  value: string;
  sources: string[];
  independent_sources: number;
  other_values: { source_id: string; value: string }[];
}

export interface SubjectProfileStatus {
  /** `declared` (Phase 291): GLEIF's entity status on an LEI no issuer
   *  maintains any more — the last thing the company declared, neither live
   *  nor dissolved. `since` is then the renewal GLEIF says was missed. */
  liveness: "live" | "pending" | "terminal" | "declared";
  since: string | null;
  raw: string | null;
  /** The source whose status is shown — the register before GLEIF. */
  source_id: string;
  sources: string[];
  independent_sources: number;
  other_values: { source_id: string; value: string }[];
  /** Phase 291, `declared` only: GLEIF's registration status behind it. */
  lei_registration_status?: string | null;
  /** Phase 291, `declared` only: the server's sentence, frozen with the run. */
  sentence?: string | null;
  /** The English for a register's non-English status words (Cyprus's
   *  "Στάληκε επιστολή Υπενθύμισης" → "Strike-off reminder letter sent"),
   *  when OpenCheck has it — `subject_profile.status_gloss`. */
  label?: string | null;
}

/** The LEI record's own registration status (Phase 242), from the GLEIF
 *  anchor's `registration` block — `opencheck/lei_registration.py`. Not the
 *  company's status: a LAPSED LEI belongs to a company that may be alive and
 *  has not renewed its LEI. `since` is set only for LAPSED (the renewal date
 *  that was missed); GLEIF publishes no "last validated" date. */
export interface LeiRegistration {
  /** GLEIF RegistrationStatus: ISSUED, LAPSED, RETIRED, MERGED, ANNULLED… */
  status: string;
  label: string;
  /** True for any status other than ISSUED — the chip renders only then. */
  flag: boolean;
  since: string | null;
  next_renewal_date: string | null;
  last_update_date: string | null;
  initial_registration_date: string | null;
  managing_lou: string | null;
  source_id: string;
  /** The server's sentence, frozen with the run. */
  sentence: string | null;
}

/** One record on a successor chain (Phase 307) — the Golden Copy mirror's
 *  row for an LEI GLEIF named as a successor. */
export interface LeiSuccessorHop {
  lei: string;
  name: string | null;
  entity_status: string | null;
  registration_status: string | null;
}

/** The successor GLEIF names on the LEI record (Phase 307), followed
 *  through the Golden Copy mirror — `opencheck/lei_successor.py`. GLEIF's
 *  assertion, frozen with the run; absent or null when GLEIF names none,
 *  which is the ordinary dissolved company. A `duplicate` relation is the
 *  same entity under another LEI, not a merger. */
export interface LeiSuccessor {
  /** `none` (Phase 308): the company has ended and GLEIF names no successor
   *  — `named` is empty and `sentence` says so. Absent for a live company. */
  relation: "successor" | "duplicate" | "none";
  /** As GLEIF files them: an LEI, a name, or both. */
  named: { lei: string | null; name: string | null }[];
  event: { type: string; status: string; effective_day: string | null } | null;
  /** The mirror's rows from the first hop to the last followed. */
  chain: LeiSuccessorHop[];
  chain_source: "mirror" | null;
  /** True when the last record on the chain names no further successor. */
  chain_complete: boolean;
  hops: number;
  source_id: string;
  /** The server's sentence, frozen with the run. */
  sentence: string | null;
}

/** A former legal name as a register filed it (Phase 309). */
export interface FormerName {
  name: string;
  /** The day it ceased to be the name, where the register dates it. */
  until: string | null;
  from: string | null;
  sources: string[];
}

/** The subject's profile, assembled by `opencheck/subject_profile.py` from
 *  the subject's own entity statements: facts, never findings. */
export interface SubjectProfile {
  legal_form: SubjectProfileFact | null;
  register_status: SubjectProfileStatus | null;
  founding_date: SubjectProfileFact | null;
  registered_address: (SubjectProfileFact & { country: string }) | null;
  jurisdiction: string | null;
  /** Phase 242. Absent on payloads recorded before it, null when the anchor
   *  carried no registration block — never read either as ISSUED. */
  lei_registration?: LeiRegistration | null;
  /** Phase 307. Absent on payloads recorded before it, null when GLEIF
   *  names no successor. */
  lei_successor?: LeiSuccessor | null;
  /** Phase 309: the names the registers say the company had — from the
   *  mappers' former-name annotations, never untyped alternates. Dated ones
   *  first, latest first; each names the sources that state it. */
  former_names?: FormerName[];
  /** Phase 309: the day of the latest completed legal-name change GLEIF
   *  records; the change is dated, which former name it closed is not. */
  name_changed_on?: string | null;
  /** AMLA draft Guidelines on risk factors, para 23(t): set when the company
   *  was incorporated less than a year before the run — whole months, and
   *  the run's day. A fact on the profile, never a signal. */
  recently_incorporated?: { months: number; as_of: string } | null;
  /** AMLA draft risk factor guidelines para 23(b): the procurement and
   *  extractives sources that hold the company, each with its own finding
   *  sentence (`opencheck/sector_exposure.py`). Absent on payloads recorded
   *  before it; null when no such source holds the company — never "none". */
  sector_exposure?: SectorExposure | null;
  /** A company from outside the EU that has won EU public contracts: what
   *  Article 67 of the EU AML Regulation will ask of it. Context, never risk. */
  eu_contract_note?: { source_id: string; source_name: string; wins: number; text: string } | null;
  statement_ids: string[];
}

export interface SectorExposureEntry {
  source_id: string;
  source_name: string;
  finding: string;
}

export interface SectorExposure {
  public_contracts: SectorExposureEntry[];
  extractives: SectorExposureEntry[];
}

export interface SubjectProfileEvent {
  profile: SubjectProfile | null;
}

/** `graph_shape` on the `risk_signals` event: the size of the ownership-and-
 *  control graph this check produced, deduplicated by statementId. `depth` is
 *  the longest chain the risk layer measured, or null when it measured none —
 *  never 0, which would render as a flat graph. */
export interface GraphShape {
  companies: number;
  people: number;
  relationships: number;
  depth: number | null;
  /** Phase 272: `depth` without the subject — what the strip says. Absent on
   *  a run saved before Phase 272; `networkSummary` falls back to depth − 1. */
  intermediate_layers?: number | null;
}

export interface DeepenResponse {
  source_id: string;
  hit_id: string;
  raw: Record<string, unknown>;
  bods: Record<string, unknown>[];
  bods_issues: string[];
  license: string;
  license_notice: string | null;
  risk_signals: RiskSignal[];
}

// In dev the Vite dev-server proxy (vite.config.ts) intercepts these paths
// server-side and forwards them to the backend, so the browser only ever
// sees the same origin — which means relative URLs work from any device
// (phones, VMs, etc.) without CORS issues.
//
// In production (static build on Render / any CDN) there is no proxy, so we
// bake in the absolute backend URL at build time via the VITE_API_BASE_URL
// environment variable.  The Render dashboard sets this to the backend
// service URL (e.g. https://api.opencheck.world).
export const BASE_URL: string = import.meta.env.DEV
  ? ""
  : ((import.meta.env.VITE_API_BASE_URL as string | undefined) ?? "");

/**
 * Build a URL to the /export endpoint that browsers can hit directly
 * via an <a download> link. The backend's Content-Disposition header
 * carries the canonical filename — we just hand the browser the URL.
 *
 * The LEI-anchored export reuses the same /export endpoint with the
 * ``lei`` parameter; backend dispatches to the LEI synthesis path
 * (not the free-text /report one).
 */
/** Exactly `_EXPORT_FORMATS` in `backend/opencheck/routers/export.py`. The
 *  backend rejects anything outside that set with a 400, so the picker must
 *  not be able to name one — an export chip that produces an error is worse
 *  than an absent format. */
export type ExportFormat =
  | "json"
  | "jsonl"
  | "zip"
  | "xml"
  | "csv"
  | "xlsx"
  | "cypher"
  | "senzing"
  | "ftm"
  | "gql"
  | "amlai"
  | "rdf";

/**
 * Every export format, once, in the order the picker shows them.
 *
 * Built from a `Record<ExportFormat, ...>` rather than written out as an
 * array, so adding a format to the type without adding it here fails the
 * build. Two surfaces read it — the download picker and the API reference on
 * the About page — and the API reference is where the list drifted before
 * (Phase 81 fixed it once; it drifted again by two the moment csv and cypher
 * landed).
 */
const EXPORT_FORMAT_ORDER: Record<ExportFormat, number> = {
  json: 0,
  zip: 1,
  csv: 2,
  xlsx: 3,
  jsonl: 4,
  xml: 5,
  ftm: 6,
  cypher: 7,
  rdf: 8,
  senzing: 9,
  gql: 10,
  amlai: 11,
};

export const EXPORT_FORMATS: readonly ExportFormat[] = (
  Object.keys(EXPORT_FORMAT_ORDER) as ExportFormat[]
).sort((a, b) => EXPORT_FORMAT_ORDER[a] - EXPORT_FORMAT_ORDER[b]);

export function exportUrl(
  lei: string,
  format: ExportFormat,
  opts?: { subsidiaries?: boolean; savedReportId?: string | null }
): string {
  const params = new URLSearchParams({ ...subjectParams(lei), format });
  // Phase 218: a saved report's download is built from the saved events, not
  // a new check — and it holds no subsidiary network to add.
  if (opts?.savedReportId) params.set("saved_report_id", opts.savedReportId);
  else if (opts?.subsidiaries) params.set("subsidiaries", "true");
  return `${BASE_URL}/export?${params.toString()}`;
}

/** Progressive discovery: resolve one corporate node a hop deeper. Returns the
 * new layer as BODS statements, with the looked-up entity's identity remapped
 * onto `anchor` so it stitches onto the existing graph node. */
export interface ExpandResponse {
  lei: string;
  anchor: string;
  bods: Record<string, unknown>[];
}

export async function expandNode(
  lei: string,
  anchor: string
): Promise<ExpandResponse> {
  trackEvent("graph_expand"); // feature event; no subject identifiers recorded
  const params = new URLSearchParams({ lei, anchor });
  return getJson<ExpandResponse>(`/expand?${params.toString()}`);
}

/** Batch ("add next layer"): go one hop deeper on the whole frontier at once.
 * Each item is a (lei, anchor) pair; the server fans out concurrently and
 * returns the merged, de-duplicated layer. */
export interface ExpandLayerResponse {
  bods: Record<string, unknown>[];
  /** Risk signals the per-hop sub-lookups screened for the expanded entities,
   *  with statement-id evidence remapped onto each anchor. Drives FullCheck's
   *  network-wide risk + the QuickCheck-vs-FullCheck comparison. */
  risk_signals: RiskSignal[];
  expanded: string[];
  count: number;
  truncated: boolean;
  /** Phase 182: what the layer cost, by hop kind — a full lookup per LEI, one
   *  register per register-scoped id, and the nodes no hop exists for. */
  hops?: { lei: number; register: number; skipped: number };
  /** Phase 234: anchors not run because the reader's lookup budget was spent.
   *  Never in `expanded`; ask for them again after `retry_after_s`. */
  deferred?: string[];
  retry_after_s?: number | null;
  /** Phase 234: anchors that were run and could not be expanded, with why. */
  failed?: { anchor: string; lei?: string | null; status: number; reason: string }[];
  /** Phase 283: anchors past the per-call cap, in the order sent — not run.
   *  Never in `expanded` or `deferred`; send them again (no wait needed). */
  capped?: string[];
  /** Phase 283: what the layer's hops could not fully check, merged by
   *  (source, check, reason) with `hops` = how many expanded companies it hit.
   *  Counts only, never names. An empty `risk_signals` beside a non-empty
   *  list is not a clean layer. */
  degraded_sources?: LayerDegradation[];
}

/** One merged `/expand-layer` degradation (Phase 283). */
export interface LayerDegradation extends DegradedSource {
  hops: number;
}

export type NetworkExportFormat =
  | "json"
  | "jsonl"
  | "xml"
  | "senzing"
  | "ftm"
  | "cypher"
  | "gql"
  | "amlai"
  | "rdf"
  | "zip";

/** Export a client-assembled FullCheck network (BODS) in the chosen format and
 * trigger a browser download. Reuses the server's Senzing / XML / Cypher /
 * licensing machinery via POST /export-network. */
export async function downloadNetwork(
  bods: Record<string, unknown>[],
  format: NetworkExportFormat,
  slug?: string
): Promise<void> {
  const r = await fetch(`${BASE_URL}/export-network`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ bods, format, slug }),
  });
  if (!r.ok) throw new Error(`${r.status} ${r.statusText} — /export-network`);
  const blob = await r.blob();
  const cd = r.headers.get("content-disposition") ?? "";
  const m = /filename="?([^"]+)"?/.exec(cd);
  const filename = m ? m[1] : `opencheck-network.${format === "zip" ? "zip" : "txt"}`;
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

/** The identifier schemes `/expand-layer` can hop on without an LEI (Phase
 * 182): scheme → the register that answers it. Fetched once per page load;
 * an unreachable endpoint leaves the frontier LEI-only rather than failing. */
export interface ExpandSchemesResponse {
  schemes: Record<string, { source_id: string; name: string }>;
}

let _expandSchemes: Promise<ReadonlySet<string>> | null = null;

export function fetchExpandSchemes(): Promise<ReadonlySet<string>> {
  if (!_expandSchemes) {
    _expandSchemes = getJson<ExpandSchemesResponse>("/expand-schemes")
      .then((r) => new Set(Object.keys(r.schemes).map((s) => s.toUpperCase())) as ReadonlySet<string>)
      .catch(() => {
        _expandSchemes = null;
        return new Set<string>() as ReadonlySet<string>;
      });
  }
  return _expandSchemes;
}

export async function expandLayer(
  items: { anchor: string; lei?: string; scheme?: string; id?: string; name?: string }[],
  direction: "owners" | "subsidiaries" = "owners"
): Promise<ExpandLayerResponse> {
  trackEvent("graph_expand"); // feature event; no subject identifiers recorded
  const r = await fetch(`${BASE_URL}/expand-layer`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ items, direction }),
  });
  if (!r.ok) throw new Error(`${r.status} ${r.statusText} — /expand-layer`);
  return (await r.json()) as ExpandLayerResponse;
}

async function getJson<T>(path: string): Promise<T> {
  const r = await fetch(`${BASE_URL}${path}`);
  if (!r.ok) {
    throw new Error(`${r.status} ${r.statusText} — ${path}`);
  }
  return (await r.json()) as T;
}

/** The dated statements for `codes` (Phase 226). Server-built sentences —
 *  the FullCheck chain list must never compose its own. Codes are deduped and
 *  upper-cased here so the URL, and therefore the server cache, is stable. */
export function fetchKnowability(codes: string[]): Promise<KnowabilityResponse> {
  const unique = Array.from(new Set(codes.map((c) => c.trim().toUpperCase()).filter(Boolean)));
  if (unique.length === 0) {
    return Promise.resolve({ statements: [], known_codes: [], generated_at: null, as_of: "" });
  }
  return getJson(`/knowability?jurisdictions=${encodeURIComponent(unique.join(","))}`);
}

/** One country in the Knowability list (`GET /jurisdictions`). Every phrase is
 *  the server's: the page composes none of its own about a country. */
export interface CountryRow {
  code: string;
  name: string;
  slug: string;
  recorded: boolean;
  group: "anyone" | "legitimate_interest" | "authorities" | "no_register" | "in_progress" | "not_recorded";
  who: string;
  reads: string;
  last_checked: string | null;
  next_change: string | null;
}

export interface CountryLink {
  title: string;
  url: string | null;
}

/** One country's page (`GET /jurisdictions/{code or slug}`). */
export interface CountryPage extends CountryRow {
  name_in_text: string;
  summary: string;
  bo_register: CountryLink | null;
  legitimate_interest: string | null;
  amld6: "Yes" | "No" | null;
  trust_register: { name: string; url: string | null; held_by: string | null; who: string } | null;
  fields: { field: string; label: string; sources: string[] }[];
  also_names: string[];
  reading: string;
  next_assessment: string | null;
  sources: CountryLink[];
}

export function fetchCountries(): Promise<{ jurisdictions: CountryRow[]; generated_at: string | null }> {
  return getJson("/jurisdictions");
}

/** Null for an address that names no country; any other failure throws. */
export async function fetchCountryPage(key: string): Promise<CountryPage | null> {
  const r = await fetch(`${BASE_URL}/jurisdictions/${encodeURIComponent(key)}`);
  if (r.status === 404) return null;
  if (!r.ok) throw new Error(`${r.status} ${r.statusText} — /jurisdictions`);
  return (await r.json()) as CountryPage;
}

/** The whole list as a file. */
export function countriesDownloadUrl(format: "json" | "csv"): string {
  return `${BASE_URL}/jurisdictions${format === "csv" ? "?format=csv" : ""}`;
}

/** The legal forms of one jurisdiction for the search's legal-form filter
 *  (the advanced-search-filters ticket). Cached per jurisdiction: a list is
 *  fixed for the life of a page. */
const elfFormCache = new Map<string, Promise<LegalFormList>>();
export function fetchLegalForms(jurisdiction: string): Promise<LegalFormList> {
  const key = jurisdiction.trim().toUpperCase();
  let hit = elfFormCache.get(key);
  if (!hit) {
    hit = getJson<LegalFormList>(`/elf-forms?jurisdiction=${encodeURIComponent(key)}`);
    hit.catch(() => elfFormCache.delete(key));
    elfFormCache.set(key, hit);
  }
  return hit;
}

export function fetchSources(): Promise<{ sources: SourceInfo[] }> {
  return getJson("/sources");
}

// --- Leads for a retired LEI (Phase 308) ------------------------------------
/** The direct parent the Golden Copy mirror last held for a retired record. */
export interface LeadParent {
  lei: string;
  name: string | null;
  entity_status: string | null;
  registration_status: string | null;
  relationship_status: string | null;
  /** Whether GLEIF still serves the relationship — usually false for a
   *  retired record, whose relationships retire with it. */
  standing: boolean;
}

/** An active LEI record whose name matches the retired subject's. */
export interface LeadCandidate {
  lei: string;
  name: string;
  jurisdiction: string | null;
  registration_status: string | null;
  /** `search_rank.MATCH_TIERS` word: exact / same_name / all_tokens / distinctive_tokens. */
  match: string;
  /** The other name GLEIF files that the match rests on — a former legal
   *  name, most often — and GLEIF's type for it; null when the legal name
   *  itself matched. The Barrick case: "Barrick Gold Inc." finds BARRICK
   *  MINING CORPORATION through its PREVIOUS_LEGAL_NAME. */
  matched_name: string | null;
  matched_name_type: string | null;
  /** Always true — only the name agrees, which is not an identity match. */
  name_only: boolean;
}

/** `GET /leads` — leads, never a successor; UI-only, never in a saved report. */
export interface LeadsResponse {
  lei: string;
  searched_name: string | null;
  /** What was sent to GLEIF: the name without its legal-form words (Phase 310). */
  search_terms?: string | null;
  parent: LeadParent | null;
  candidates: LeadCandidate[];
  /** `held_for_lookups` / `rate_limited` / `unreachable`, or null when GLEIF
   *  answered — an empty list with null here means nothing similar exists. */
  gleif_unavailable_reason: string | null;
  note: string;
}

export function getLeads(lei: string, name: string): Promise<LeadsResponse> {
  const params = new URLSearchParams({ lei, name });
  return getJson(`/leads?${params.toString()}`);
}

// --- Source health (Phase 161) ---------------------------------------------

export type SourceHealthStatus = "ok" | "degraded" | "fail" | "skipped";

/** One source's row from the last weekly sweep, as `/source-health` shapes it. */
export interface SourceHealthRow {
  status: SourceHealthStatus;
  /** Why it is not `ok` — already credential-redacted by the sweep. */
  reason: string;
  /** A defect the probe knowingly asserts around, printed rather than hidden. */
  known_gap: string;
  liveness: "live" | "cached" | "snapshot" | "curated" | "stub" | null;
  retrieved_at: string | null;
  /** The register's cut, where the source declared one (Phase 314). */
  source_as_of?: string | null;
  latency_ms: number | null;
  attempts: number;
  /** Entity + person + relationship statements the probe subject mapped to. */
  statement_total: number | null;
  /** Week-over-week collapse, when the sweep reported one. */
  statement_collapse: Record<string, { was: number; now: number }> | null;
  /** Oldest first; the last entry is this sweep. */
  history: SourceHealthStatus[];
}

export type SourceHealthReport =
  | {
      available: true;
      generated_at: string;
      compared_against: string | null;
      registry_size: number | null;
      probed: number | null;
      counts: Record<SourceHealthStatus, number>;
      /** `generated_at` of each sweep in the history, oldest first. */
      sweeps: string[];
      sources: Record<string, SourceHealthRow>;
      /** Set when the asset could not be re-read and this is the last good copy. */
      stale?: boolean;
      /** Days since `generated_at`, measured by the API at request time (Phase 278). */
      age_days?: number;
      /** True once `age_days` exceeds `overdue_after_days`: the sweep has stopped publishing. */
      overdue?: boolean;
      overdue_after_days?: number;
    }
  | { available: false; reason: string };

export function fetchSourceHealth(): Promise<SourceHealthReport> {
  return getJson("/source-health");
}

// --- Which source supplies which field, per jurisdiction (field-sources) ---

/** One source in one cell of the table (`GET /field-sources`). */
export interface FieldSource {
  source_id: string;
  name: string;
  tiers: string[];
  /** How it is read, in words ("read from an index OpenCheck builds, then read live"). */
  tier_words: string;
  licence: string;
  commercial_use: "yes" | "no" | "conditional";
  share_alike: boolean;
  requires_api_key: boolean;
  /** Source ids this one republishes (OpenCorporates mirrors the registers). */
  derived_from: string[];
}

export interface FieldRow {
  field: string;
  label: string;
  note: string;
  /** Empty means no OpenCheck source supplies the field here. */
  sources: FieldSource[];
}

export interface FieldSourceTable {
  code: string;
  name: string;
  rows: FieldRow[];
  subdivisions: string[];
  no_country_source: boolean;
  /** People a source here names that none of the fields describe. */
  also_names: string[];
}

export interface FieldSourcesResponse {
  jurisdictions: FieldSourceTable[];
  everywhere: FieldRow[];
  covered_codes: string[];
  place_names: Record<string, string>;
}

/** The field table for one jurisdiction, plus the every-country block and
 *  the list of covered codes the picker offers. */
export function fetchFieldSources(code: string): Promise<FieldSourcesResponse> {
  return getJson(`/field-sources?jurisdictions=${encodeURIComponent(code.trim().toUpperCase())}`);
}

// --- Licensing compatibility matrix (the export "licensing assistant") -------

export interface LicenseTerms {
  license: string;
  name: string;
  url: string | null;
  commercial_use: "yes" | "no" | "conditional";
  attribution_required: boolean;
  share_alike: boolean;
  redistribution: "yes" | "no" | "conditional";
  color: "green" | "amber" | "red";
  summary: string;
}

export interface SourceLicensing {
  source_id: string;
  name: string;
  license: string;
  terms: LicenseTerms;
}

export interface LicenseAssessment {
  commercial_use: "yes" | "no" | "conditional";
  attribution_required: boolean;
  share_alike: boolean;
  color: "green" | "amber" | "red";
  headline: string;
  warnings: string[];
  per_source: SourceLicensing[];
  disclaimer: string;
}

export interface LicenseMatrix {
  disclaimer: string;
  sources: SourceLicensing[];
  licenses: LicenseTerms[];
  assessment?: LicenseAssessment;
}

/** Licensing matrix; pass contributing source ids to also get a combined
 * commercial-use assessment for the current result. */
export function getLicenseMatrix(sourceIds?: string[]): Promise<LicenseMatrix> {
  const params = new URLSearchParams();
  if (sourceIds && sourceIds.length > 0) params.set("sources", sourceIds.join(","));
  const qs = params.toString();
  return getJson(`/license-matrix${qs ? `?${qs}` : ""}`);
}

/**
 * Drive the LEI-anchored lookup: GLEIF → cross-source bridges →
 * unified subject view. Throws an Error with the backend's detail
 * message when the LEI is malformed (400) or unknown to GLEIF (404).
 */
// ---------------------------------------------------------------------
// Securities — /securities (GLEIF ISINs + OpenFIGI typing + OpenSanctions)
// ---------------------------------------------------------------------

export interface Security {
  isin: string;
  type: string | null;
  name: string | null;
  ticker: string | null;
  exchange: string | null;
  sanctioned: boolean;
  regimes?: string[];
  opensanctions_id?: string | null;
}

export interface SecuritiesResponse {
  lei: string;
  available: boolean;
  total: number;
  page: number;
  page_size: number;
  securities: Security[];
  sanctioned: Security[];
  /** Phase 145: false when GLEIF could not be queried (rate-limited or down).
   *  The sanctioned overlay is a local index on the backend and still runs,
   *  so `sanctioned` is trustworthy even when `total`/`securities` are not. */
  isin_list_available: boolean;
  /** Phase 253: GLEIF's ISIN page is cached a day. `true` when an older page
   *  (≤ 30 days) stood in because GLEIF could not be asked; `isin_list_as_of`
   *  is when GLEIF was asked (ISO 8601 UTC). Absent on older backends. */
  isin_list_stale?: boolean;
  isin_list_as_of?: string | null;
  /** Why GLEIF could not be asked — see `lib/securities.ts`. */
  isin_list_unavailable_reason?: "held_for_lookups" | "rate_limited" | "unreachable" | null;
  /** Phase 258: "gleif_file" when GLEIF's daily ISIN-to-LEI file answered
   *  (ISIN order, dated by `isin_list_as_of`), "gleif_api" for the live
   *  endpoint or its cache; null when there is no list. */
  isin_list_source?: "gleif_file" | "gleif_api" | null;
  sources: string[];
  license_notices: { source_id: string; notice: string }[];
}

/** Fetch one page of securities (ISINs) for an LEI, with the sanctioned subset. */
export async function getSecurities(lei: string, page = 1): Promise<SecuritiesResponse> {
  const params = new URLSearchParams({ lei, page: String(page) });
  const r = await fetch(`${BASE_URL}/securities?${params.toString()}`);
  if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
  return (await r.json()) as SecuritiesResponse;
}

// ---------------------------------------------------------------------
// History / Time Machine — /history (GLEIF change log + Companies House)
// ---------------------------------------------------------------------

export interface HistoryEntry {
  change_type: string;
  label: string;
  tier: number; // 1 = ownership/control, 2 = identity/status
  record_type: string; // "entity" | "relationship"
  date: string | null;
  date_basis: string; // "effective" | "recorded" | "snapshot_window"
  date_confidence: string; // "high" | "medium" | "low"
  value_old: string | null;
  value_new: string | null;
  sources: string[];
  corroborating_sources: string[];
  counterparty: string | null;
  /** The counterparty's name where OpenCheck holds it (a GLEIF parent's
   *  legal name, from the Golden Copy mirror). Absent or null: show the id. */
  counterparty_name?: string | null;
  interest_start_date: string | null;
  interest_end_date: string | null;
  boosted: boolean;
  /** A public page for this one change — the BODACC notice. Null elsewhere. */
  record_url?: string | null;
}

export interface HistoryRawChange {
  source_id: string;
  record_type: string;
  raw_change_type: string;
  raw_field: string | null;
  value_old: string | null;
  value_new: string | null;
  change_type: string | null;
  /** Phase 194 — the codelist's own label for `change_type`, sent by the API
   *  so no client keeps a second copy of the vocabulary. Null when untyped. */
  label: string | null;
  tier: number;
  event_date: string | null;
  date_basis: string;
  /** The other end of the change. On a Companies House officer filing this is
   *  the officer's NAME: the filing publishes no officer id, so a board row
   *  names a person without claiming to identify them. */
  counterparty: string | null;
  /** Phase 198 — who that other end IS, where the source publishes a key.
   *  `party_id` is the register's own officer id; `party_statement_id` is the
   *  BODS person statement OpenCheck builds from it, which is the id the graph
   *  draws the node under. Both null on filing-history rows, which publish a
   *  name and nothing more — so a row is linkable only when this is set AND
   *  the graph actually holds that statement (a resigned director or a
   *  secretary is on the board stream but not in the graph). */
  party_id?: string | null;
  party_statement_id?: string | null;
  /** A public page for this one change — the BODACC notice. Null elsewhere. */
  record_url?: string | null;
}

export interface HistoryResponse {
  lei: string;
  company_number: string | null;
  available: boolean;
  sources: string[];
  notable_count: number;
  notable: HistoryEntry[];
  events: HistoryRawChange[];
  /** Phase 146: false when GLEIF refused that call (rate-limited or down).
   *  An empty timeline alongside either false is "could not check", not
   *  "checked, nothing there" — the two used to be indistinguishable. */
  gleif_record_available: boolean;
  gleif_events_available: boolean;
  /** The GLEIF record failed and no cached one stood in, so the registry
   *  history sources could not be attempted at all. */
  registry_sources_blocked: boolean;
  /** "live" | "cached" | null — where `company_number` came from. */
  company_number_basis: string | null;
  /** Phase 190 — `{source_id: registry number}`, how each register that keeps
   *  a change log addresses this company, so a dated row can link back to the
   *  record that published it. Present means that register knows the company,
   *  not that its history was fetched; `sources` says what answered. */
  registry_numbers: Record<string, string>;
  /** Phase 194 — Companies House holds more filings than this fetch read.
   *  The register answers newest-first, so the missing end is the oldest. */
  filings_truncated?: boolean;
  /** Phase 198 — the officers list, which the board stream is built from, was
   *  read. False means it was not (no key, not a GB company, or the register
   *  refused), so an empty board stream is unchecked rather than empty. */
  officers_available?: boolean;
  /** `{source_id: ISO day}` — for a register whose change log keeps a limited
   *  window (Israel: one year), the earliest day OpenCheck's kept copy reaches. */
  registers_kept_since?: Record<string, string>;
  /** `{source_id: reason}` — a register asked that did not answer (BODACC, the JOAFE). */
  registers_unavailable?: Record<string, string>;
  /** `{source_id: true}` — a register's list cut at OpenCheck's cap. */
  registers_truncated?: Record<string, boolean>;
  /** `{source_id: [table]}` — part of a register's data it refuses to the
   *  public (UR Latvia's AS stockholders, from 19 Nov 2026). Not a failure. */
  registers_withheld?: Record<string, string[]>;
}

/** Fetch the merged change history for an LEI — every register OpenCheck
 *  holds a change log for (GLEIF, Companies House, NZ, Estonia, Denmark, New York). */
export async function getHistory(
  lei: string,
  includeNoise = false,
): Promise<HistoryResponse> {
  const params = new URLSearchParams({ lei });
  if (includeNoise) params.set("include_noise", "true");
  const r = await fetch(`${BASE_URL}/history?${params.toString()}`);
  if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
  return (await r.json()) as HistoryResponse;
}

// ---------------------------------------------------------------------
// NZ associations — /nz-associations/person (one role holder's other companies)
// ---------------------------------------------------------------------

export interface NzAssociatedCompany {
  number: string;
  name: string | null;
  nzbn: string | null;
  roles: string[]; // "director" | "shareholder"
  share_percentage: number | null;
  confidence: string; // "high" | "medium" | "low"
  basis: string;
  /** Where the graded address came from. Role Search withholds an
   *  alternative address (from 18 Nov 2026); OpenCheck then reads the
   *  company's own NZBN record. Absent on answers cached before 27 Oct 2026. */
  address_source?: "role_search" | "company_record" | "not_checked" | "check_failed";
  link: string | null;
}

export interface NzPersonAssociations {
  name: string;
  role_here: string[];
  other_company_count: number;
  high_confidence_count: number;
  /** High + medium — corroborated by a matching registered address. */
  address_match_count: number;
  /** Low — name matches but no address corroboration. */
  name_only_count: number;
  as_director: number;
  as_shareholder: number;
  total_records_under_name: number;
  truncated: boolean;
  /** Companies where Role Search withheld the address (an alternative address
   *  is on file), and what became of each. */
  address_withheld_count?: number;
  withheld_checked?: number;
  withheld_not_checked?: number;
  withheld_check_failed?: number;
  companies: NzAssociatedCompany[];
}

/** One director's or shareholder's other NZ companies —
 *  `/nz-associations/person`, read by the BackgroundCheck card. */
export interface NzPersonAssociationsResponse {
  company_number: string;
  name: string;
  available: boolean;
  reason: string | null;
  subject_name: string | null;
  person: NzPersonAssociations | null;
}

/** One role holder's other companies on the NZ register. The name must be a
 *  director or shareholder of `companyNumber`, as the filing gives it. */
export async function nzPersonAssociations(
  companyNumber: string,
  name: string,
): Promise<NzPersonAssociationsResponse> {
  const params = new URLSearchParams({ company_number: companyNumber, name });
  return getJson(`/nz-associations/person?${params.toString()}`);
}

// ---------------------------------------------------------------------
// Subsidiary network — /subsidiaries (GLEIF direct + ultimate children)
// ---------------------------------------------------------------------

export interface SubsidiaryChild {
  lei: string;
  name: string | null;
  jurisdiction: string | null;
  status: string | null;
  relation: "direct" | "ultimate" | "both";
  link: string | null;
  /** Phase 261: the child LEI's own registration status — `status` above is
   *  the entity's. The `LeiRegistration` shape minus its sentence and the
   *  dates only the subject's profile carries. Optional so an older backend
   *  still type-checks. */
  lei_registration?: Pick<LeiRegistration, "status" | "label" | "flag" | "since" | "next_renewal_date"> | null;
  /** Phase 261: for an ultimate-only child, the LEI GLEIF names as its
   *  direct consolidating parent, and whether that LEI is in this network. */
  direct_parent_lei?: string | null;
  direct_parent_in_network?: boolean | null;
  /** Phase 261: the relationship record's RELATIONSHIP_PERIOD, YYYY-MM-DD. */
  relationship_start?: string | null;
  relationship_end?: string | null;
}

export interface SubsidiaryJurisdiction {
  code: string;
  count: number;
}

export interface SubsidiariesResponse {
  lei: string;
  available: boolean;
  reason: string | null;
  /** Phase 146: false when GLEIF refused both relation calls and no snapshot
   *  stood in — an empty `children` list is then not a finding about the
   *  entity, and the panel must say so instead of rendering "no network". */
  children_available: boolean;
  direct_available: boolean;
  ultimate_available: boolean;
  /** Children served from OpenCheck's Golden Copy snapshot, not live. */
  snapshot_fallback: boolean;
  snapshot_date: string | null;
  /** Phase 179: why the snapshot answered — "mirror" (chosen by the
   *  mirror-first order; nothing was refused) or "fallback" (GLEIF refused
   *  and the snapshot stood in); null when the network came live. Optional
   *  so a backend without it still type-checks. */
  snapshot_source?: "mirror" | "fallback" | null;
  /** One sentence naming what GLEIF did not answer; null when it answered. */
  degraded_detail: string | null;
  direct_total: number;
  ultimate_total: number;
  distinct_fetched: number;
  indirect_only: number;
  node_estimate: number;
  render_mode: "graph" | "table";
  truncated: boolean;
  jurisdictions: SubsidiaryJurisdiction[];
  /** Phase 255: `jurisdictions` rolled up to ISO 3166-1 (US-DE → US). */
  countries?: SubsidiaryJurisdiction[];
  /** Phase 261: false when GLEIF would not give the relationship records or
   *  the direct parents — a row without a date or a "via" line is then not
   *  evidence that there is none. */
  enriched?: boolean;
  /** Which half of the enrichment answered: the relationship records (the
   *  rows' dates) and the direct-parent lookups (the "via" paths). Optional
   *  so an older backend still type-checks; absent, `enriched` stands in. */
  relationships_read?: boolean;
  parents_read?: boolean;
  children: SubsidiaryChild[];
  bods: Record<string, unknown>[] | null;
}

/** GLEIF subsidiary network (direct + ultimate children) for a subject LEI.
 *  `format: "bods"` additionally returns the BODS statements for the graph. */
export async function getSubsidiaries(
  lei: string,
  format: "summary" | "bods" = "summary",
): Promise<SubsidiariesResponse> {
  const params = new URLSearchParams({ lei });
  if (format === "bods") params.set("format", "bods");
  const r = await fetch(`${BASE_URL}/subsidiaries?${params.toString()}`);
  if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
  return (await r.json()) as SubsidiariesResponse;
}

// ---------------------------------------------------------------------
// Declared subsidiaries — /subsidiaries/declared (Phase 185)
//
// The non-GLEIF lists (OECD-UNSD MEIP, EITI, Global Energy Monitor), kept
// apart per source. Serves the Subsidiaries tab only; the documented API,
// the export and MCP stay on the GLEIF network above.
// ---------------------------------------------------------------------

export type DeclaredSourceId = "meip" | "eiti_assessment" | "climatetrace" | "ariregister";

export interface DeclaredRow {
  name: string;
  /** Only where the source's own data carries one — never name-derived. */
  lei: string | null;
  /** ISO 3166-1 alpha-3, as all three sources publish it. */
  country: string | null;
  /** "direct" | "in group" (MEIP: not directly under the group head) |
   *  "declared" (EITI). */
  relation: string | null;
  percent: number | null;
  years: string[];
  /** MEIP: the immediate parent's name, from the register spreadsheet's
   *  "Parent of Subsidiary" column (the OECD's BODS file carries only the edge
   *  to the group head). GEM: the GEM entity id. */
  via: string | null;
  /** A register number the source itself publishes for the row (the Estonian
   *  register's registry code) — a register-lookup key where there is no LEI. */
  register_id?: { scheme: string; id: string } | null;
}

export interface DeclaredSource {
  id: DeclaredSourceId;
  label: string;
  /** What this list measures — why it differs from the others. */
  measures: string;
  homepage: string;
  /** False = the data could not be read; not a finding about the company. */
  available: boolean;
  /** False = the subject is not in this source's universe at all. */
  covered: boolean;
  reason: string | null;
  /** The source's own count where it is larger than `rows`. Since Phase 208
   *  MEIP's list is the register's whole group when served from the SQLite
   *  store (`context.complete` true); the committed JSON fallback still holds
   *  only the LEI-carrying subset, and `total` then says how many rows the
   *  register really has. */
  total: number | null;
  listed: number;
  with_lei: number;
  context: Record<string, unknown> | null;
  rows: DeclaredRow[];
}

export interface DeclaredSubsidiariesResponse {
  lei: string;
  sources: DeclaredSource[];
  covered: number;
  listed: number;
  with_lei: number;
}

export async function getDeclaredSubsidiaries(lei: string): Promise<DeclaredSubsidiariesResponse> {
  const params = new URLSearchParams({ lei });
  const r = await fetch(`${BASE_URL}/subsidiaries/declared?${params.toString()}`);
  if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
  return (await r.json()) as DeclaredSubsidiariesResponse;
}

// --- BackgroundCheck (person screening) — SPIKE feat/background-check -------

/** One hit from /person-check, scored against the queried name. */
export interface PersonMatch {
  hit: SourceHit;
  name_score: number;
  /** Both sides gave a birth year, so the two were compared. */
  birth_year_checked: boolean;
  /** Null when the years were not compared: that supports nothing. */
  birth_year_compatible: boolean | null;
  /** What the match rests on. Only "strong" has more than the name. */
  match_level: "strong" | "same_name" | "similar_name" | "weak";
  strong: boolean;
  /** The record's name the score was measured against — the caption, or
   * an alias / original-script name the record files. */
  matched_name?: string | null;
}

/** Per-source outcome for a person check — powers the honest
 * "what was checked" footer (a no-hit source is still shown). */
export interface PersonCheckSource {
  source_id: string;
  name: string;
  license: string;
  attribution: string;
  homepage: string;
  live: boolean;
  hit_count: number;
  error: string | null;
}

export interface PersonCheckResponse {
  query: string;
  birth_year: number | null;
  matches: PersonMatch[];
  risk_signals: RiskSignal[];
  weak_match_count: number;
  sources: PersonCheckSource[];
  caveats: string[];
  /** Links between records of two or more sources, weak matches left out: a
   * shared identifier ("strong") or only an agreeing name ("possible"). */
  cross_source_links: CrossSourceLink[];
}

/** One appointment or position held — a Companies House appointment, or a
 *  row on one of an Estonian company's lists. */
export interface AppointmentItem {
  company_name: string;
  company_number: string | null;
  company_status: string | null;
  role: string | null;
  appointed_on: string | null;
  resigned_on: string | null;
  /** Estonia: the company's legal form, the list the person is on
   *  (`registry_card` / `shareholders` / `beneficial_owners` / `off_card`),
   *  the register's role code and the share the list states. */
  company_legal_form?: string | null;
  register_list?: string | null;
  role_code?: string | null;
  share_percent?: string | null;
  share_size?: string | null;
  share_currency?: string | null;
}

export interface PersonAppointmentsResponse {
  officer_id: string;
  name: string | null;
  birth_date: string | null;
  is_stub: boolean;
  total_results: number | null;
  active_count: number;
  appointments: AppointmentItem[];
  bods: Record<string, unknown>[];
  attribution: string;
  caveat: string;
  /** `GB-COH-OFFICER` or `EE-ARIREGISTER-HASH`, and the source that answered. */
  scheme?: string;
  source_id?: string;
  /** Estonia: the index's cut, distinct companies, and whether rows were cut. */
  as_of?: string | null;
  company_count?: number | null;
  truncated?: boolean;
}

/** A person's companies on the Estonian register, by the register's
 *  pseudonymous person key — never by name. */
export async function estonianPersonCompanies(
  personHash: string
): Promise<PersonAppointmentsResponse> {
  const params = new URLSearchParams({ scheme: "EE-ARIREGISTER-HASH", id: personHash });
  return getJson(`/person-appointments?${params.toString()}`);
}

/** One role a legal person held in one company (Estonian register). */
export interface LegalPersonRelation {
  role: string;
  role_code?: string | null;
  since?: string | null;
  until?: string | null;
  ended: boolean;
  founder: boolean;
  share_percent?: string | null;
  share_size?: string | null;
  share_currency?: string | null;
}

export interface LegalPersonCompany {
  name: string;
  code?: string | null;
  status_code?: string | null;
  status?: string | null;
  legal_form?: string | null;
  current: boolean;
  relations: LegalPersonRelation[];
}

export interface LegalPersonRelationsResponse {
  code: string;
  country: string;
  status: "ok" | "not_configured" | "unavailable";
  reason?: string | null;
  detail?: string | null;
  total: number;
  truncated: boolean;
  companies: LegalPersonCompany[];
  retrieved_at?: string | null;
  attribution: string;
  caveat: string;
}

/** Every company a legal person has held a role in on the Estonian
 *  register — current, former and deleted — read on demand from RIK's REST
 *  service. Legal persons only. */
export async function legalPersonRelations(
  code: string,
  country = "EST"
): Promise<LegalPersonRelationsResponse> {
  const params = new URLSearchParams({ code, country });
  return getJson(`/legal-person-relations?${params.toString()}`);
}

export async function personAppointments(
  officerId: string
): Promise<PersonAppointmentsResponse> {
  const params = new URLSearchParams({ officer_id: officerId });
  return getJson(`/person-appointments?${params.toString()}`);
}

/** One political position held (EveryPolitician / OpenSanctions PEPs). */
export interface PositionItem {
  label: string;
  country: string | null;
  start_date: string | null;
  end_date: string | null;
  current: boolean;
}

export interface PersonPositionsResponse {
  entity_id: string;
  name: string | null;
  is_stub: boolean;
  positions: PositionItem[];
  wikidata_qid: string | null;
  countries: string[];
  source_url: string;
  attribution: string;
  maintenance_note: string;
  caveat: string;
}

export async function personPositions(
  entityId: string
): Promise<PersonPositionsResponse> {
  const params = new URLSearchParams({ entity_id: entityId });
  return getJson(`/person-positions?${params.toString()}`);
}

export async function personCheck(
  name: string,
  birthYear?: number
): Promise<PersonCheckResponse> {
  const params = new URLSearchParams({ name });
  if (birthYear) params.set("birth_year", String(birthYear));
  return getJson(`/person-check?${params.toString()}`);
}

export async function lookup(lei: string): Promise<LookupResponse> {
  // A company with no LEI is named `SCHEME:id` (lib/registerSubject.ts) and
  // read from /lookup-register, which answers in the /lookup shape.
  const params = new URLSearchParams(subjectParams(lei));
  const path = isRegisterSubject(lei) ? "/lookup-register" : "/lookup";
  const r = await fetch(`${BASE_URL}${path}?${params.toString()}`);
  if (!r.ok) {
    let detail = `${r.status} ${r.statusText}`;
    try {
      const body = await r.json();
      if (body?.detail) detail = body.detail;
    } catch {
      /* fall through */
    }
    throw new Error(detail);
  }
  return (await r.json()) as LookupResponse;
}

// ---------------------------------------------------------------------
// Narrative summary — /narrative
// ---------------------------------------------------------------------

/** One atomic, evidenced statement the narrative may draw on. */
export interface NarrativeFact {
  id: string;
  statement: string;
  source_name: string;
  source_id: string | null;
  source_url: string | null;
  bods_statement_ids: string[];
  confidence: "high" | "medium" | "low";
}

export interface NarrativeRisk {
  id: string;
  code: string;
  label: string;
  confidence: "high" | "medium" | "low";
  rationale: string;
  source_name: string;
  source_id: string | null;
  fact_ids: string[];
}

export interface NarrativeGap {
  id: string;
  statement: string;
}

export interface EvidencePacket {
  subject_name: string;
  lei: string | null;
  jurisdiction: string | null;
  subject_confidence: "identifier-confirmed" | "name-matched" | string;
  identifiers: Record<string, string>;
  facts: NarrativeFact[];
  risks: NarrativeRisk[];
  sources_consulted: { source_id: string; name: string; license: string; homepage: string | null }[];
  gaps: NarrativeGap[];
}

/** One claim the model made, each grounded in packet evidence ids (f/r/g). */
export interface NarrativeClaim {
  id: string;
  text: string;
  fact_ids: string[];
  confidence: "high" | "medium" | "low";
}

export interface NarrativeResponse {
  lei: string | null;
  subject_name: string;
  summary: string;
  claims: NarrativeClaim[];
  limitations: string[];
  overall_confidence: "high" | "medium" | "low";
  model: string;
  prompt_version: string;
  /** Deterministic id of this exact narrative — dispositions are keyed to it.
   *  Optional: pre-baked curated narratives predate the field. */
  run_id?: string;
  generated_at?: string;
  packet: EvidencePacket;
  validation_ok: boolean;
  dropped_claims: NarrativeClaim[];
  validation_issues: string[];
  /** Packet gap ids no surviving claim cited ("clear fallbacks, not silent gaps"). */
  uncited_gaps?: string[];
}

// ---------------------------------------------------------------------
// Analyst dispositions — /narrative/dispositions
// ---------------------------------------------------------------------

export type DispositionStatus = "accepted" | "disputed" | "needs_review";

export interface ClaimDisposition {
  claim_id: string;
  status: DispositionStatus;
  comment: string | null;
  decided_at?: string | null;
}

export interface DispositionRecord {
  lei: string;
  run_id: string;
  prompt_version: string;
  model: string;
  /** The name the analyst typed into the summary panel. Self-declared, not
   * verified (OpenCheck has no accounts); null when none was given. */
  reviewer: string | null;
  dispositions: ClaimDisposition[];
  /** The analyst has read the summary as a whole. Never derived from the
   *  claim decisions: "I have read this" is a weaker statement than "I accept
   *  every sentence in it". Bound to `run_id`, so a regenerate clears it. */
  reviewed?: boolean;
  reviewed_at?: string | null;
  updated_at?: string | null;
}

/**
 * Persist the analyst's claim dispositions for one narrative run (whole-sheet
 * overwrite; timestamps are stamped server-side). Returns the stored record.
 */
export async function putDispositions(
  lei: string,
  runId: string,
  dispositions: { claim_id: string; status: DispositionStatus; comment: string | null }[],
  meta: { prompt_version?: string; model?: string; reviewed?: boolean; reviewer?: string | null } = {},
): Promise<DispositionRecord> {
  const r = await fetch(`${BASE_URL}/narrative/dispositions`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      lei,
      run_id: runId,
      prompt_version: meta.prompt_version ?? "",
      model: meta.model ?? "",
      dispositions,
      // Always sent, never omitted: the sheet is a whole-sheet overwrite, so
      // leaving it out on a withdrawal would make "reviewed" impossible to
      // clear.
      reviewed: meta.reviewed ?? false,
      // The name the analyst typed — self-declared, not verified. Always
      // sent, for the same whole-sheet reason as `reviewed`.
      reviewer: meta.reviewer ?? null,
    }),
  });
  if (!r.ok) {
    let detail = `${r.status} ${r.statusText}`;
    try {
      const body = await r.json();
      if (body?.detail) detail = body.detail;
    } catch {
      /* fall through */
    }
    throw new Error(detail);
  }
  return (await r.json()) as DispositionRecord;
}

/** Fetch the stored disposition sheet for a narrative run, or null when none exists. */
export async function getDispositions(
  lei: string,
  runId: string,
): Promise<DispositionRecord | null> {
  const params = new URLSearchParams({ lei, run_id: runId });
  const r = await fetch(`${BASE_URL}/narrative/dispositions?${params.toString()}`);
  if (r.status === 404) return null;
  if (!r.ok) return null; // hydration is best-effort — the panel still works without it
  return (await r.json()) as DispositionRecord;
}

/**
 * Fetch a grounded narrative summary for a resolved LEI. Every claim cites
 * evidence in `packet`; nothing is asserted beyond OpenCheck's own data.
 * Throws with the backend detail on 404 (disabled) / 503 (no key) / 5xx.
 */
export async function fetchNarrative(
  lei: string,
  deepenTop = 5,
): Promise<NarrativeResponse> {
  const params = new URLSearchParams({ lei, deepen_top: String(deepenTop) });
  const r = await fetch(`${BASE_URL}/narrative?${params.toString()}`);
  if (!r.ok) {
    let detail = `${r.status} ${r.statusText}`;
    try {
      const body = await r.json();
      if (body?.detail) detail = body.detail;
    } catch {
      /* fall through */
    }
    throw new Error(detail);
  }
  return (await r.json()) as NarrativeResponse;
}

/** The body of a PDF/Markdown report request. Pure, so the logic suite pins it. */
export function reportRequestBody(
  lei: string,
  narrative: NarrativeResponse | null,
  dispositions: DispositionRecord | null,
  savedReportId: string | null,
  reviewPage = false,
): Record<string, unknown> {
  const subject = { ...subjectParams(lei), ...(reviewPage ? { review_page: true } : {}) };
  if (savedReportId) return { ...subject, saved_report_id: savedReportId };
  // A company with no LEI has no AI summary (lib/registerSubject.ts).
  if (isRegisterSubject(lei)) return subject;
  return { ...subject, narrative, dispositions };
}

/**
 * POST a JSON body and trigger the browser download of the answer, under the
 * name the server gives it. Throws with the backend detail on failure.
 */
async function postForDownload(path: string, body: unknown, fallbackName: string): Promise<void> {
  const r = await fetch(`${BASE_URL}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!r.ok) {
    let detail = `${r.status} ${r.statusText}`;
    try {
      const body = await r.json();
      if (body?.detail) detail = body.detail;
    } catch {
      /* fall through */
    }
    throw new Error(detail);
  }
  const blob = await r.blob();
  const cd = r.headers.get("Content-Disposition") ?? "";
  const filename =
    /filename="?([^"]+)"?/.exec(cd)?.[1] ?? fallbackName;
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

/**
 * Shared by the PDF and Markdown report downloads: same request body,
 * different route and extension.
 */
async function downloadReport(
  path: "/export/pdf" | "/export/markdown",
  fallbackExt: "pdf" | "md",
  lei: string,
  narrative?: NarrativeResponse | null,
  dispositions?: DispositionRecord | null,
  savedReportId?: string | null,
  reviewPage?: boolean,
): Promise<void> {
  // A saved report is rendered from its own summary and frozen sign-off;
  // the server refuses a posted one beside it (Phase 218).
  return postForDownload(
    path,
    reportRequestBody(lei, narrative ?? null, dispositions ?? null, savedReportId ?? null, reviewPage),
    `opencheck-${lei}.${fallbackExt}`,
  );
}

/**
 * Download an accessible (tagged) PDF report for an LEI. POSTs to /export/pdf;
 * the already-generated narrative (if any) is sent so it can be embedded without
 * a fresh model call. Triggers the browser download and resolves when done.
 * Throws with the backend detail on failure (e.g. 503 if PDF is unavailable).
 */
export async function downloadReportPdf(
  lei: string,
  narrative?: NarrativeResponse | null,
  dispositions?: DispositionRecord | null,
  savedReportId?: string | null,
  reviewPage?: boolean,
): Promise<void> {
  return downloadReport("/export/pdf", "pdf", lei, narrative, dispositions, savedReportId, reviewPage);
}

/**
 * Download the due-diligence report as portable Markdown. Same request body
 * and embedded narrative/dispositions as the PDF, but always available — the
 * backend needs no PDF toolchain for this route.
 */
export async function downloadReportMarkdown(
  lei: string,
  narrative?: NarrativeResponse | null,
  dispositions?: DispositionRecord | null,
  savedReportId?: string | null,
  reviewPage?: boolean,
): Promise<void> {
  return downloadReport("/export/markdown", "md", lei, narrative, dispositions, savedReportId, reviewPage);
}

/**
 * Download the discrepancy note — one page per register whose record
 * differs — as Markdown (the discrepancy-report ticket). Same download
 * mechanics as the report routes; a saved report renders its own run. The
 * route answers 404 when the run found no disagreement, which the menu item
 * prevents by being disabled first (`lib/discrepancyNote.ts`).
 */
export async function downloadDiscrepancyNote(
  lei: string,
  savedReportId?: string | null,
  format: "markdown" | "pdf" = "markdown",
): Promise<void> {
  return postForDownload(
    "/export/discrepancy-note",
    { ...subjectParams(lei), format, saved_report_id: savedReportId ?? null },
    `opencheck-discrepancy-note-${lei}.${format === "pdf" ? "pdf" : "md"}`,
  );
}

/**
 * Download the beneficial ownership discrepancy worksheet as a PDF: what the
 * register and the other sources say, and blanks for the firm's own view
 * (`opencheck/ownership_worksheet.py`). There for any company, because only
 * the firm knows whether there is a discrepancy.
 */
export async function downloadOwnershipWorksheet(
  lei: string,
  savedReportId?: string | null,
): Promise<void> {
  return postForDownload(
    "/export/ownership-worksheet",
    { ...subjectParams(lei), format: "pdf", saved_report_id: savedReportId ?? null },
    `opencheck-ownership-worksheet-${lei}.pdf`,
  );
}

/**
 * Download one ZIP of a saved report to file away: the PDF, the saved record,
 * the BODS data, the licences and a manifest with a SHA-256 for each (the
 * Article 77 ticket). Only a saved report has one, because only its record
 * cannot change.
 */
export async function downloadSavedRecords(savedReportId: string, reviewPage = false): Promise<void> {
  return postForDownload(
    "/export/records",
    { saved_report_id: savedReportId, ...(reviewPage ? { review_page: true } : {}) },
    `opencheck-${savedReportId}-records.zip`,
  );
}

/** ISO 17442 LEI: 20-char alphanumeric. */
export const LEI_PATTERN = /^[A-Z0-9]{20}$/;
export function isValidLei(lei: string): boolean {
  return LEI_PATTERN.test(lei.trim().toUpperCase());
}

/**
 * What the Paste-an-LEI field says about a malformed value, or null when it
 * is well formed (Phase 241). Replaces the browser's `pattern` tooltip, and
 * says what is wrong rather than only that something is.
 */
export function leiInputMessage(raw: string): string | null {
  const v = raw.trim().toUpperCase();
  if (!v) return "Paste an LEI: 20 letters and digits.";
  if (!/^[A-Z0-9]*$/.test(v)) return "An LEI holds only letters and digits.";
  if (v.length !== 20) return `An LEI is 20 characters long; this is ${v.length}.`;
  return null;
}

export function search(
  q: string,
  kind: SearchKind = "entity"
): Promise<SearchResponse> {
  const params = new URLSearchParams({ q, kind });
  return getJson(`/search?${params.toString()}`);
}

export function deepen(
  source: string,
  hitId: string,
  /** The company's Companies House number: a Wikidata or OpenCorporates role
   *  is then read against the register's own officers, as the lookup read it. */
  gbCoh?: string
): Promise<DeepenResponse> {
  const params = new URLSearchParams({ source, hit_id: hitId });
  if (gbCoh) params.set("gb_coh", gbCoh);
  return getJson(`/deepen?${params.toString()}`);
}

// ---------------------------------------------------------------------
// SSE — /stream
// ---------------------------------------------------------------------

export interface SourceStartedEvent {
  source_id: string;
  source_name: string;
}

export interface SourceCompletedEvent {
  source_id: string;
  hit_count: number;
}

export interface SourceErrorEvent {
  source_id: string;
  error: string;
  /** "schema_changed" when the source API structure changed; "fetch_error" otherwise.
   *  A paid source (Step 6 of the "OpenCheck Out" ticket, `paid_sources`) adds
   *  "budget_spent" (the instance's allowance of calls is used up) and
   *  "pending" (a report was ordered and is not ready yet). */
  error_type?: "schema_changed" | "timeout" | "fetch_error" | "budget_spent" | "pending";
  /** With "pending": seconds to wait before asking the source again. */
  retry_after_s?: number;
}

/** A source that applies to this company and was not asked, because the
 *  instance fetches it only when a reader asks (`paid_sources`). */
export interface OnDemandSource {
  source_id: string;
  source_name: string;
}

export interface OnDemandSourcesEvent {
  sources: OnDemandSource[];
}

export interface DoneEvent {
  query: string;
  kind: SearchKind;
}

export interface CrossSourceLinksEvent {
  links: CrossSourceLink[];
}

export interface PossiblySameEntitiesEvent {
  pairs: PossiblySameEntity[];
}

export interface RiskSignalsEvent {
  signals: RiskSignal[];
  /** Derived checks that did not fully run — empty/absent when clean. */
  degraded_sources?: DegradedSource[];
  /** Informational OpenAleph percolation matches — empty/absent when none. */
  openaleph_screening?: OpenAlephScreeningMatch[];
  /** Per-source currency, keyed by source_id. */
  source_liveness?: Record<string, SourceLiveness>;
  /** How big the mapped graph is — see `GraphShape`. Rides on this event
   *  rather than `done` so the verdict strip's three columns all come from
   *  one payload and cannot disagree about the same run. */
  graph_shape?: GraphShape;
  /** One deterministic sentence stating what the check found — built from
   *  the signals and degradations by the backend (`opencheck/verdict.py`),
   *  never by a model, so the page, the PDF, the share card and the API
   *  cannot disagree. Absent on payloads recorded before Phase 122. */
  verdict?: string | null;
}

/** What a run has found so far: the whole list each time, never a delta. Sent
 *  while sources and screens are still answering, so it carries no verdict,
 *  and it is never replayed or saved: `risk_signals` is the answer. */
export interface SignalsFoundEvent {
  signals: RiskSignal[];
  /** The related-party screens still running (lib/screeningProgress.ts). */
  pending: PendingScreen[];
}

export type StreamHandlers = {
  onSourceStarted?: (e: SourceStartedEvent) => void;
  onHit?: (e: SourceHit) => void;
  onSourceCompleted?: (e: SourceCompletedEvent) => void;
  onSourceError?: (e: SourceErrorEvent) => void;
  onCrossSourceLinks?: (e: CrossSourceLinksEvent) => void;
  onRiskSignals?: (e: RiskSignalsEvent) => void;
  onDone?: (e: DoneEvent) => void;
  onError?: (err: Event) => void;
};

/**
 * Subscribe to the SSE search stream. Returns a cleanup function.
 */
export function streamSearch(
  q: string,
  kind: SearchKind,
  handlers: StreamHandlers
): () => void {
  const params = new URLSearchParams({ q, kind });
  const es = new EventSource(`${BASE_URL}/stream?${params.toString()}`);

  const safeParse = <T>(raw: string): T | null => {
    try {
      return JSON.parse(raw) as T;
    } catch {
      return null;
    }
  };

  es.addEventListener("source_started", (ev) => {
    const data = safeParse<SourceStartedEvent>((ev as MessageEvent).data);
    if (data) handlers.onSourceStarted?.(data);
  });
  es.addEventListener("hit", (ev) => {
    const data = safeParse<SourceHit>((ev as MessageEvent).data);
    if (data) handlers.onHit?.(data);
  });
  es.addEventListener("source_completed", (ev) => {
    const data = safeParse<SourceCompletedEvent>((ev as MessageEvent).data);
    if (data) handlers.onSourceCompleted?.(data);
  });
  es.addEventListener("source_error", (ev) => {
    const data = safeParse<SourceErrorEvent>((ev as MessageEvent).data);
    if (data) handlers.onSourceError?.(data);
  });
  es.addEventListener("cross_source_links", (ev) => {
    const data = safeParse<CrossSourceLinksEvent>((ev as MessageEvent).data);
    if (data) handlers.onCrossSourceLinks?.(data);
  });
  es.addEventListener("risk_signals", (ev) => {
    const data = safeParse<RiskSignalsEvent>((ev as MessageEvent).data);
    if (data) handlers.onRiskSignals?.(data);
  });
  es.addEventListener("done", (ev) => {
    const data = safeParse<DoneEvent>((ev as MessageEvent).data);
    if (data) handlers.onDone?.(data);
    es.close();
  });
  es.onerror = (err) => {
    handlers.onError?.(err);
    es.close();
  };

  return () => es.close();
}

// ---------------------------------------------------------------------
// SSE — /lookup-stream
// ---------------------------------------------------------------------

/** Emitted once GLEIF has resolved the LEI and derived cross-register IDs. */
export interface LookupGleifDoneEvent {
  lei: string;
  legal_name: string | null;
  /** `legal_name` in Latin letters, when it is filed in another script, and
   *  where that reading comes from (`lib/latinNames.ts`). Absent otherwise. */
  legal_name_latin?: string | null;
  legal_name_latin_basis?: string | null;
  jurisdiction: string | null;
  derived_identifiers: Record<string, string>;
  /** Phase 296: the subject's own page on its home register, built from the
   *  LEI record's RA code and number. Absent from events recorded earlier. */
  register_record?: RegisterRecord | null;
}

/** The register-anchored run's anchor event (`/lookup-register-stream`,
 *  Phase 290): `gleif_done` for a company with no LEI. `scheme` and `id` are
 *  the register's canonical form, which the page names the subject by. */
export interface LookupRegisterDoneEvent {
  scheme: string;
  id: string;
  legal_name: string | null;
  /** `legal_name` in Latin letters, when it is filed in another script, and
   *  where that reading comes from (`lib/latinNames.ts`). Absent otherwise. */
  legal_name_latin?: string | null;
  legal_name_latin_basis?: string | null;
  jurisdiction: string | null;
  derived_identifiers: Record<string, string>;
  register_record?: RegisterRecord | null;
}

/** Emitted right after gleif_done; lists every source_id that will be queried.
 *  Use this to render skeleton cards before any hits arrive. */
export interface LookupSourcesApplicableEvent {
  source_ids: string[];
}

/** Emitted when all sources have completed and post-processing is done. */
export interface LookupStreamDoneEvent {
  lei: string;
  bods_issues: string[];
  license_notices: { source_id: string; hit_id: string; notice: string }[];
  /** Phase 216: the run's name — its UTC completion time. What a save names
   *  so the server copies this run and no other. Absent on runs cached before
   *  the field existed. */
  run_completed_at?: string;
}

/** Fatal error before streaming could start (e.g. invalid / unknown LEI). */
export interface LookupStreamErrorEvent {
  detail: string;
}

/** Entity / person / relationship split for a single deepened hit's BODS
 *  graph.
 *
 *  `persons` is counted separately because the diagram chip is labelled by
 *  the entity figure alone. Calling that total "parties" hid every natural
 *  person the source disclosed behind a number that excluded them — the
 *  reader saw "7 parties" over a diagram containing eleven nodes.
 *
 *  Optional: payloads recorded before the backend split it out carry only
 *  entities and relationships. */
export interface BodsBreakdown {
  entities: number;
  persons?: number;
  relationships: number;
}

/**
 * Emitted after the deepen batch completes.
 * counts maps "source_id:hit_id" → number of BODS statements for that hit.
 * breakdown maps the same key → entity / relationship split (for the graph CTA).
 */
export interface BodsCountsEvent {
  counts: Record<string, number>;
  breakdown?: Record<string, BodsBreakdown>;
}

/**
 * Emitted first (before any result) when the stream is served from the
 * backend's short-lived replay cache instead of a fresh run.
 */
export interface ReplayedEvent {
  /** Wall-clock UTC ISO 8601 completion time of the original run. */
  fetched_at: string;
  age_seconds: number;
}

/**
 * Phase 238: the run is waiting for one of the server's pipeline slots.
 * Sent when it joins the queue and again whenever it moves up. Never stored:
 * the replay cache and saved reports hold only what the run found.
 */
export interface QueuedEvent {
  /** 1 = next to run. */
  position: number;
  /** Slots in use when this was sent. */
  running: number;
  /** Slots the server runs at once. */
  limit: number;
  /** How long this run may wait before it is refused. */
  max_wait_s: number;
}

export type LookupStreamHandlers = {
  onReplayed?: (e: ReplayedEvent) => void;
  onQueued?: (e: QueuedEvent) => void;
  onGleifDone?: (e: LookupGleifDoneEvent) => void;
  onRegisterDone?: (e: LookupRegisterDoneEvent) => void;
  onSourcesApplicable?: (e: LookupSourcesApplicableEvent) => void;
  onSourceStarted?: (e: SourceStartedEvent) => void;
  onHit?: (e: SourceHit) => void;
  onSourceCompleted?: (e: SourceCompletedEvent) => void;
  onSourceError?: (e: SourceErrorEvent) => void;
  onCrossSourceLinks?: (e: CrossSourceLinksEvent) => void;
  onPossiblySame?: (e: PossiblySameEntitiesEvent) => void;
  onSignalsFound?: (e: SignalsFoundEvent) => void;
  onRiskSignals?: (e: RiskSignalsEvent) => void;
  onBodsCounts?: (e: BodsCountsEvent) => void;
  onSubjectProfile?: (e: SubjectProfileEvent) => void;
  onKnowability?: (e: KnowabilityStatement) => void;
  onKnowabilityChain?: (e: KnowabilityChain) => void;
  onIntegratedOwnership?: (e: IntegratedOwnershipPayload) => void;
  onDisclosureStatus?: (e: DisclosureStatusPayload) => void;
  onOwnershipAnswer?: (e: OwnershipAnswer | null) => void;
  onListing?: (e: PrimaryListing) => void;
  onForm13f?: (e: Form13fPayload) => void;
  onProductionLocations?: (e: ProductionLocationsPayload) => void;
  onTaxReports?: (e: TaxReportsPayload) => void;
  onOnDemandSources?: (e: OnDemandSourcesEvent) => void;
  onDone?: (e: LookupStreamDoneEvent) => void;
  /** Called on both backend "error" events and EventSource network errors. */
  onError?: (detail: string) => void;
};

/**
 * Which handler each lookup event feeds (Phase 217).
 *
 * One table for both consumers of the event stream: `streamLookup`, which
 * listens to the live SSE connection, and `replayLookupEvents`, which feeds a
 * saved report's stored events through the very same handlers. A second,
 * hand-kept mapping is how the two would drift — and a saved report that
 * silently dropped an event would render a different report from the one
 * that was saved. `error` and `done` are wired separately in `streamLookup`
 * because they also close the connection; the replay handles them itself.
 *
 * Events not in the table (`deepen_result`, `deepen_error` — internal to the
 * sync collector, never streamed) are ignored by both.
 */
export const LOOKUP_EVENT_HANDLERS = {
  replayed: "onReplayed",
  queued: "onQueued",
  gleif_done: "onGleifDone",
  register_done: "onRegisterDone",
  sources_applicable: "onSourcesApplicable",
  source_started: "onSourceStarted",
  hit: "onHit",
  source_completed: "onSourceCompleted",
  source_error: "onSourceError",
  cross_source_links: "onCrossSourceLinks",
  possibly_same_entities: "onPossiblySame",
  signals_found: "onSignalsFound",
  risk_signals: "onRiskSignals",
  bods_counts: "onBodsCounts",
  subject_profile: "onSubjectProfile",
  knowability: "onKnowability",
  knowability_chain: "onKnowabilityChain",
  integrated_ownership: "onIntegratedOwnership",
  disclosure_status: "onDisclosureStatus",
  ownership_answer: "onOwnershipAnswer",
  listing: "onListing",
  form13f: "onForm13f",
  production_locations: "onProductionLocations",
  tax_reports: "onTaxReports",
  on_demand_sources: "onOnDemandSources",
} as const satisfies Record<string, keyof LookupStreamHandlers>;

type LookupDataHandlerKey = (typeof LOOKUP_EVENT_HANDLERS)[keyof typeof LOOKUP_EVENT_HANDLERS];

function callLookupHandler(
  handlers: LookupStreamHandlers,
  key: LookupDataHandlerKey,
  data: unknown,
): void {
  const fn = handlers[key] as ((e: unknown) => void) | undefined;
  fn?.(data);
}

/**
 * Feed a saved report's stored events through the lookup handlers, in order —
 * the same handlers a live `/lookup-stream` drives, so the page a saved report
 * renders is the page that was saved. Synchronous: every event is already in
 * hand. A stored `error` event (never saved in practice — only completed runs
 * are) reaches `onError`; `done` reaches `onDone`.
 */
export function replayLookupEvents(
  events: { event: string; data: unknown }[],
  handlers: LookupStreamHandlers,
): void {
  for (const { event, data } of events) {
    if (data === null || data === undefined) continue;
    if (event === "error") {
      handlers.onError?.((data as LookupStreamErrorEvent).detail ?? "Unknown error");
      continue;
    }
    if (event === "done") {
      handlers.onDone?.(data as LookupStreamDoneEvent);
      continue;
    }
    const key = (LOOKUP_EVENT_HANDLERS as Record<string, LookupDataHandlerKey>)[event];
    if (key) callLookupHandler(handlers, key, data);
  }
}

/**
 * Subscribe to the /lookup-stream SSE endpoint.
 * Returns a cleanup function that closes the connection.
 *
 * Event sequence:
 *   source_started (gleif) → gleif_done → hit (gleif) → source_completed (gleif)
 *   → sources_applicable → source_started* → {hit, source_completed}* (unordered)
 *   → cross_source_links → risk_signals → done
 * `signals_found` comes between any of these, each time there is more to show.
 */
export function streamLookup(
  lei: string,
  handlers: LookupStreamHandlers,
  deepen_top = 5,
  refresh = false,
): () => void {
  // A company with no LEI (`SCHEME:id`) streams from /lookup-register-stream:
  // the same events, with `register_done` where an LEI run sends `gleif_done`.
  const path = isRegisterSubject(lei) ? "/lookup-register-stream" : "/lookup-stream";
  const params = new URLSearchParams({ ...subjectParams(lei), deepen_top: String(deepen_top) });
  if (refresh) params.set("refresh", "true");
  const es = new EventSource(`${BASE_URL}${path}?${params.toString()}`);

  const safeParse = <T>(raw: string): T | null => {
    try {
      return JSON.parse(raw) as T;
    } catch {
      return null;
    }
  };

  es.addEventListener("error", (ev) => {
    // Backend emitted an "error" event (e.g. invalid LEI, GLEIF not found).
    const data = safeParse<LookupStreamErrorEvent>((ev as MessageEvent).data);
    handlers.onError?.(data?.detail ?? "Unknown error");
    es.close();
  });
  for (const [name, key] of Object.entries(LOOKUP_EVENT_HANDLERS)) {
    es.addEventListener(name, (ev) => {
      const data = safeParse<unknown>((ev as MessageEvent).data);
      if (data) callLookupHandler(handlers, key, data);
    });
  }
  es.addEventListener("done", (ev) => {
    const data = safeParse<LookupStreamDoneEvent>((ev as MessageEvent).data);
    if (data) handlers.onDone?.(data);
    es.close();
  });
  es.onerror = () => {
    // Network-level error (connection dropped, CORS failure, etc.)
    handlers.onError?.("Connection error");
    es.close();
  };

  return () => es.close();
}

// ---------------------------------------------------------------------
// Batch screening — /batch-stream (Phase 164 backend, Phase 166 page)
// ---------------------------------------------------------------------

/** One screened company, as `mcp.shaping.shape_batch_row` reduces it. */
export interface BatchRow {
  lei: string;
  legal_name: string | null;
  /** `legal_name` in Latin letters, when it is filed in another script, and
   *  where that reading comes from (`lib/latinNames.ts`). Absent otherwise. */
  legal_name_latin?: string | null;
  legal_name_latin_basis?: string | null;
  jurisdiction: string | null;
  register_status: {
    liveness: "live" | "pending" | "terminal" | "declared";
    since?: string | null;
    raw?: string | null;
    source_id?: string;
    /** Phase 291: present for `declared`. */
    sentence?: string | null;
  } | null;
  /** Phase 242: the LEI record's status; absent on rows served before it. */
  lei_registration?: { status: string; since?: string | null } | null;
  verdict: string | null;
  risk_count: number;
  context_count: number;
  risk_codes: string[];
  context_codes: string[];
  /** Related parties with a possible name-only match — leads to review, not
   *  findings, never in `risk_count` (lib/signalTally.ts). Absent on rows
   *  served before the field existed. */
  name_only_leads?: number;
  lead_codes?: string[];
  /** The GLEIF anchor is counted in every figure (Phase 156). Phase 241:
   *  `answered` counts every source that replied — with a record or with
   *  none — and `with_data` the ones with a record (what `answered` meant
   *  before). Optional fields are absent from rows served before then. */
  coverage: {
    applicable: number;
    answered: number;
    with_data?: number;
    applicable_ids: string[];
    answered_ids: string[];
    with_data_ids?: string[];
    no_record_ids?: string[];
    failed_ids?: string[];
  };
  /** A screening check did not fully run — never a clean row. */
  degraded: boolean;
  degraded_sources: string[];
  licensing: { commercial_use: boolean; headline: string } | null;
  replayed: boolean;
  report_url: string;
  /** What each ownership source says about owners — `{source: ["covers=value"]}`;
   *  absent on rows served before the disclosure status. */
  disclosure?: Record<string, string[]> | null;
}

/** A company that could not be screened at all — a row, not an exception. */
export interface BatchFailedRow {
  lei: string;
  status: number;
  reason: string;
  /** 503 — the shared upstream budget was momentarily spent. */
  retryable: boolean;
  degraded: true;
}

export interface BatchStartEvent {
  accepted: string[];
  rejected: { token: string; reason: string }[];
  overflow: number;
  cap: number;
  concurrency: number;
}

export interface BatchDoneEvent {
  requested: number;
  done: number;
  failed: number;
}

export type BatchStreamHandlers = {
  onStart?: (e: BatchStartEvent) => void;
  onRow?: (row: BatchRow) => void;
  onRowFailed?: (row: BatchFailedRow) => void;
  onDone?: (e: BatchDoneEvent) => void;
  /** HTTP refusal (422 nothing valid, 403 bot gate, 429 heavy tier) or a dropped connection. */
  onError?: (detail: string) => void;
};

/**
 * Subscribe to `/batch-stream`. Rows arrive in completion order, not paste
 * order — the page keeps a running placeholder per accepted LEI and fills
 * each in as its event lands. Returns a cleanup that aborts the request;
 * the backend cancels its in-flight pipelines when the client goes away.
 *
 * This one uses `fetch` rather than `EventSource`, deliberately: the route
 * sits on the heavy rate tier (a few batches a minute), so a 429 is an
 * ordinary outcome here, and an `EventSource` cannot say *why* it failed —
 * it fires `onerror` with no status. A reader who has just been told to
 * wait a minute needs those words, not "connection error".
 */
export function streamBatch(
  leis: string[],
  handlers: BatchStreamHandlers,
  deepen_top = 5,
  refresh = false,
): () => void {
  const params = new URLSearchParams({ leis: leis.join(","), deepen_top: String(deepen_top) });
  if (refresh) params.set("refresh", "true");
  const controller = new AbortController();

  const dispatch = (event: string, raw: string) => {
    let data: unknown;
    try {
      data = JSON.parse(raw);
    } catch {
      return;
    }
    if (event === "batch_start") handlers.onStart?.(data as BatchStartEvent);
    else if (event === "row_done") handlers.onRow?.(data as BatchRow);
    else if (event === "row_failed") handlers.onRowFailed?.(data as BatchFailedRow);
    else if (event === "batch_done") handlers.onDone?.(data as BatchDoneEvent);
  };

  (async () => {
    let finished = false;
    try {
      const res = await fetch(`${BASE_URL}/batch-stream?${params.toString()}`, {
        headers: { Accept: "text/event-stream" },
        signal: controller.signal,
      });
      if (!res.ok || !res.body) {
        let detail = `The batch could not start (HTTP ${res.status}).`;
        try {
          const body = (await res.json()) as { detail?: unknown };
          const d = body?.detail;
          if (typeof d === "string") detail = d;
          else if (d && typeof d === "object" && "message" in d)
            detail = String((d as { message: unknown }).message);
        } catch {
          /* keep the status line */
        }
        if (res.status === 429) detail = `${detail} Batches are limited to a few a minute — try again shortly.`;
        handlers.onError?.(detail);
        return;
      }
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      let event = "";
      let dataLines: string[] = [];
      const flush = () => {
        if (event && dataLines.length) dispatch(event, dataLines.join("\n"));
        event = "";
        dataLines = [];
      };
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let nl: number;
        while ((nl = buffer.indexOf("\n")) >= 0) {
          const line = buffer.slice(0, nl).replace(/\r$/, "");
          buffer = buffer.slice(nl + 1);
          if (line === "") {
            if (event === "batch_done") finished = true;
            flush();
          } else if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) dataLines.push(line.slice(5).replace(/^ /, ""));
          // ":" comment lines (keep-alives) and other fields are ignored.
        }
      }
      flush();
      if (!finished) handlers.onError?.("The connection dropped before the batch finished.");
    } catch (err) {
      if ((err as { name?: string })?.name === "AbortError") return;
      handlers.onError?.("The batch could not start or the connection dropped.");
    }
  })();

  return () => controller.abort();
}

/**
 * Fetch the combined export for a screened list (Phase 167): one zip with
 * every row's BODS statements de-duplicated, `rows.csv`, a manifest and a
 * `LICENSES.md` over the union of sources. The backend re-runs the batch,
 * which inside the replay window — the case when the table has just been
 * shown — costs nothing upstream. Resolves to the blob and the filename
 * the server chose; rejects with the server's own words on 4xx/5xx.
 */
export async function fetchBatchExport(
  leis: string[],
  deepen_top = 5,
): Promise<{ blob: Blob; filename: string; failed: number }> {
  const params = new URLSearchParams({ leis: leis.join(","), deepen_top: String(deepen_top) });
  const res = await fetch(`${BASE_URL}/batch-export?${params.toString()}`);
  if (!res.ok) {
    let detail = `The export could not be built (HTTP ${res.status}).`;
    try {
      const body = (await res.json()) as { detail?: unknown };
      const d = body?.detail;
      if (typeof d === "string") detail = d;
      else if (d && typeof d === "object" && "message" in d)
        detail = String((d as { message: unknown }).message);
    } catch {
      /* keep the status line */
    }
    if (res.status === 429) detail = `${detail} Exports are limited to a few a minute — try again shortly.`;
    throw new Error(detail);
  }
  const disposition = res.headers.get("content-disposition") ?? "";
  const m = /filename="([^"]+)"/.exec(disposition);
  return {
    blob: await res.blob(),
    filename: m?.[1] ?? "opencheck-batch.zip",
    failed: Number(res.headers.get("x-opencheck-batch-failed") ?? "0") || 0,
  };
}

// ---------------------------------------------------------------------
// Watchlist — /watch (Phase 215)
// ---------------------------------------------------------------------

/** A watch route's refusal, with the status so callers can tell a dead
 *  token (404: the list was pruned, or minted by another instance) from a
 *  network or server fault. */
export class WatchError extends Error {
  readonly status: number;
  /** The `X-OpenCheck-Refusal` code when a saved-report step refused
   *  (`run_not_held`, `client_quota`, …); null otherwise. */
  refusal: string | null = null;
  constructor(message: string, status: number) {
    super(message);
    this.name = "WatchError";
    this.status = status;
  }
}

/** True when the error says the token names no list on this instance. */
export function isUnknownWatchlist(err: unknown): boolean {
  return err instanceof WatchError && err.status === 404;
}

async function watchError(res: Response, fallback: string): Promise<WatchError> {
  let detail = fallback;
  try {
    const body = (await res.json()) as { detail?: unknown };
    if (typeof body?.detail === "string") detail = body.detail;
  } catch {
    /* keep the fallback */
  }
  if (res.status === 429) detail = `${detail} Re-checks are limited to a few a minute — try again shortly.`;
  return new WatchError(detail, res.status);
}

/** Watch an LEI. Without a token the backend mints a list and returns its
 *  token — the only time it is shown. */
export async function addWatch(
  lei: string,
  token: string | null,
  context?: WatchContextPatch,
): Promise<WatchlistPayload & { token: string }> {
  const body: Record<string, unknown> = { lei };
  if (token) body.token = token;
  // pKYC stage B: the report page watches a company and pins the saved
  // report it just made in one call.
  if (context && Object.keys(context).length > 0) body.context = context;
  const res = await fetch(`${BASE_URL}/watch/items`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await watchError(res, `Could not watch this company (HTTP ${res.status}).`);
  return (await res.json()) as WatchlistPayload & { token: string };
}

export async function getWatchlist(token: string): Promise<WatchlistPayload> {
  const res = await fetch(`${BASE_URL}/watch/${encodeURIComponent(token)}`);
  if (!res.ok) throw await watchError(res, `Could not open the watchlist (HTTP ${res.status}).`);
  return (await res.json()) as WatchlistPayload;
}

export async function removeWatch(token: string, lei: string): Promise<WatchlistPayload> {
  const res = await fetch(
    `${BASE_URL}/watch/${encodeURIComponent(token)}/items/${encodeURIComponent(lei)}`,
    { method: "DELETE" },
  );
  if (!res.ok) throw await watchError(res, `Could not remove this company (HTTP ${res.status}).`);
  return (await res.json()) as WatchlistPayload;
}

/** pKYC stage B: set what the watcher expected of one watched company. A
 *  key present with `null` clears the field; a key left out is left alone.
 *  A refused field comes back as a 422 whose detail names it. */
export async function setWatchContext(
  token: string,
  lei: string,
  patch: WatchContextPatch,
): Promise<WatchlistPayload & { watch: Watch }> {
  const res = await fetch(
    `${BASE_URL}/watch/${encodeURIComponent(token)}/items/${encodeURIComponent(lei)}`,
    { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify(patch) },
  );
  if (!res.ok) throw await watchContextError(res);
  return (await res.json()) as WatchlistPayload & { watch: Watch };
}

async function watchContextError(
  res: Response,
  fallback = `Could not save the context (HTTP ${res.status}).`,
): Promise<WatchError> {
  let detail = fallback;
  try {
    const body = (await res.json()) as { detail?: unknown };
    if (typeof body?.detail === "string") detail = body.detail;
    else if (body?.detail && typeof body.detail === "object" && "message" in body.detail) {
      detail = String((body.detail as { message: unknown }).message);
    }
  } catch {
    /* keep the fallback */
  }
  return new WatchError(detail, res.status);
}

export interface RecheckResult {
  lei: string;
  legal_name?: string | null;
  entries: number;
  changes: { kind: string }[];
}

export async function recheckWatch(
  token: string,
  lei: string,
): Promise<WatchlistPayload & { result: RecheckResult }> {
  const res = await fetch(`${BASE_URL}/watch/${encodeURIComponent(token)}/recheck`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ lei }),
  });
  if (!res.ok) throw await watchError(res, `The re-check could not run (HTTP ${res.status}).`);
  return (await res.json()) as WatchlistPayload & { result: RecheckResult };
}

/** pKYC stage D: record a decision on a log entry, optionally pinning a
 *  saved report as the evidence — the entry's own run (`entry_run`, while
 *  the server holds it) or a fresh re-check (`recheck`, which runs a lookup
 *  and so goes through the heavy-tier route). A 409 `run_not_held` means the
 *  entry's run has aged out: offer the fresh re-check instead. A refused save
 *  records no decision. */
export async function recordWatchDecision(
  token: string,
  entryId: number,
  body: { status: DecisionStatus; note?: string | null; evidence?: EvidenceKind | null },
): Promise<WatchlistPayload & { decision: WatchDecision }> {
  const base = `${BASE_URL}/watch/${encodeURIComponent(token)}/entries/${entryId}/decisions`;
  const url = body.evidence === "recheck" ? `${base}/recheck` : base;
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const err = await watchContextError(res, `Could not record the decision (HTTP ${res.status}).`);
    err.refusal = res.headers.get("x-opencheck-refusal");
    throw err;
  }
  return (await res.json()) as WatchlistPayload & { decision: WatchDecision };
}

/** The review record's URL — a Markdown file the reader can download. */
export function watchRecordUrl(token: string): string {
  return `${BASE_URL}/watch/${encodeURIComponent(token)}/record.md`;
}

// ---------------------------------------------------------------------
// Per-source retry — /lookup-source
// ---------------------------------------------------------------------

export interface LookupSourceResponse {
  lei: string;
  source_id: string;
  hits: SourceHit[];
  error: string | null;
  /** Phase 331: the `source_error` vocabulary when `error` is set. */
  error_type?: SourceErrorEvent["error_type"] | null;
  /** With `error_type` "pending": seconds before the order is worth asking
   *  for again (`paid_sources.OrderPending`). */
  retry_after_s?: number | null;
  /** Phase 331: what the retry read, per source — the entry the run's own
   *  `source_liveness` would carry. Absent from a pre-331 server. */
  source_liveness?: Record<string, SourceLiveness>;
}

/**
 * Re-run a single source for an existing lookup (per-source retry button).
 * Also invalidates the backend's replay cache for the LEI.
 */
export async function retryLookupSource(
  lei: string,
  sourceId: string,
): Promise<LookupSourceResponse> {
  const params = new URLSearchParams({ lei, source_id: sourceId });
  const resp = await fetch(`${BASE_URL}/lookup-source?${params.toString()}`);
  if (!resp.ok) {
    const detail = await resp
      .json()
      .then((b) => b.detail as string)
      .catch(() => `HTTP ${resp.status}`);
    throw new Error(detail);
  }
  return (await resp.json()) as LookupSourceResponse;
}

// ---------------------------------------------------------------------
// Saved reports — /saved-reports (Phase 216 backend, Phase 217 page)
// ---------------------------------------------------------------------

/** One stored event, verbatim as the lookup pipeline emitted it. */
export interface SavedReportEvent {
  event: string;
  data: unknown;
}

/** The frozen record. Everything in it is covered by `content_hash`. */
export interface SavedReportPayload {
  schema: string;
  report_id: string;
  lei: string | null;
  /** A company with no LEI: the register it was checked on (absent otherwise). */
  scheme?: string;
  id?: string;
  legal_name: string | null;
  jurisdiction: string | null;
  deepen_top: number;
  run_completed_at: string;
  saved_at: string;
  events: SavedReportEvent[];
  narrative: NarrativeResponse | null;
  dispositions: DispositionRecord | null;
  licensing: LicenseAssessment;
  scope: { included: string[]; excluded: string[] };
  generator: { name: string; version: string; commit: string | null };
}

export interface SavedReportMeta {
  report_id: string;
  /** Null for a company with no LEI, which `scheme` and `id` name instead. */
  lei: string | null;
  scheme?: string | null;
  id?: string | null;
  legal_name: string | null;
  content_hash: string;
  saved_at: string;
  expires_at: string;
  extended_at: string | null;
  size_bytes: number | null;
  report_path: string;
  url: string;
}

export interface SavedReport extends SavedReportMeta {
  json_path: string;
  payload: SavedReportPayload;
}

/** A refusal the backend named (`X-OpenCheck-Refusal`), with its words. */
export class SavedReportError extends Error {
  readonly status: number;
  readonly code: string | null;
  constructor(message: string, status: number, code: string | null) {
    super(message);
    this.name = "SavedReportError";
    this.status = status;
    this.code = code;
  }
}

async function savedReportError(res: Response, fallback: string): Promise<SavedReportError> {
  let detail = fallback;
  try {
    const body = await res.json();
    if (typeof body?.detail === "string") detail = body.detail;
  } catch {
    /* keep the fallback */
  }
  if (res.status === 429) detail = "Saving is limited to a few reports a minute — try again shortly.";
  return new SavedReportError(detail, res.status, res.headers.get("X-OpenCheck-Refusal"));
}

/** Save the run this page is showing. The server copies its own held run;
 *  nothing about the findings is sent from here. */
export async function saveReport(req: {
  lei: string;
  run_completed_at: string;
  narrative_run_id?: string | null;
}): Promise<SavedReportMeta & { manage_token: string }> {
  // `lei`, or `scheme` + `id` for a company with no LEI.
  const body: Record<string, string> = { ...subjectParams(req.lei), run_completed_at: req.run_completed_at };
  if (req.narrative_run_id && !isRegisterSubject(req.lei)) body.narrative_run_id = req.narrative_run_id;
  const res = await fetch(`${BASE_URL}/saved-reports`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await savedReportError(res, `Could not save this report (HTTP ${res.status}).`);
  return (await res.json()) as SavedReportMeta & { manage_token: string };
}

export async function getSavedReport(reportId: string): Promise<SavedReport> {
  const res = await fetch(`${BASE_URL}/saved-reports/${encodeURIComponent(reportId)}`);
  if (!res.ok) throw await savedReportError(res, `Could not open this saved report (HTTP ${res.status}).`);
  return (await res.json()) as SavedReport;
}

export async function extendSavedReport(reportId: string, manageToken: string): Promise<SavedReportMeta> {
  const res = await fetch(`${BASE_URL}/saved-reports/${encodeURIComponent(reportId)}/extend`, {
    method: "POST",
    headers: { "X-OpenCheck-Manage-Token": manageToken },
  });
  if (!res.ok) throw await savedReportError(res, `Could not extend this saved report (HTTP ${res.status}).`);
  return (await res.json()) as SavedReportMeta;
}

/** The exact bytes `content_hash` covers — `shasum -a 256` on the download
 *  reproduces it. */
export function savedReportJsonUrl(reportId: string): string {
  return `${BASE_URL}/saved-reports/${encodeURIComponent(reportId)}.json`;
}

/** The link a saved report is shared by (Phase 218): the API's share page,
 *  whose preview is the saved report's card and date, redirecting to
 *  `/report/{id}`. */
export function savedReportShareUrl(reportId: string): string {
  return `${BASE_URL || "https://api.opencheck.world"}/share/saved/${encodeURIComponent(reportId)}`;
}

// --- The daily changes list (/changes, the daily-deltas ticket) ------------

/** The days held, their counts and the day files. 503 when the server does
 *  not run the list. */
export function fetchDailyChangesIndex(): Promise<DailyIndex> {
  return getJson("/daily-changes");
}

/** One UTC day's rows, the bands the page lists (headline, ceased,
 *  ceased_lapsed, record). */
export function fetchDailyChangesDay(day: string): Promise<DailyDay> {
  return getJson(`/daily-changes/${encodeURIComponent(day)}.json`);
}
