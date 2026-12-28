/**
 * The History tab's values layer (Phase 190).
 *
 * `/history` merges every register OpenCheck holds a change log for onto one
 * axis — GLEIF, Companies House, the New Zealand Companies Office, the
 * Estonian e-Äriregister, Danish CVR, (Phase 263) the New York Department
 * of State, the Latvian Register of Enterprises, the Israel Corporations
 * Authority and INSEE's Sirene register. This module holds what the tab
 * *says* about that merge: which register a row came from, how to get back to
 * the record that published it, and the sentence that opens the tab.
 *
 * It lives in `lib/` because the frontend's node suite is logic-only: a
 * sentence that exists only as a literal inside JSX cannot be pinned, which is
 * how four verbs for two actions happened (see `lib/vocab.ts`).
 *
 * Two claims this module is careful about, both of the same kind the
 * Subsidiaries tab makes:
 *
 * - **Publishing a change log is rare.** Nine of the registers OpenCheck reads
 *   expose entity history; the rest answer only about now. A change missing
 *   from this timeline is far more often a register that keeps no history than
 *   a change that did not happen, and the tab has to say so rather than let
 *   silence read as evidence.
 * - **Knowing the company is not the same as answering.** `registry_numbers`
 *   says a register addresses the company by some number; `sources` says it
 *   returned events. A register that holds the company and published nothing
 *   is a different statement from one that was never asked, and both differ
 *   again from one that refused.
 */

import type { HistoryEntry, HistoryRawChange, HistoryResponse } from "./api";
import { registerHistoryUrl } from "./registerLinks";
import { utcDate } from "./savedReport";

/** Every source that can emit change events, in the order the tab names them.
 *  `backend/tests/test_frontend_parity.py` (Phase 266) fails unless this is
 *  exactly the set of emitter modules in `backend/opencheck/timeline/`. */
export const HISTORY_SOURCES = [
  "gleif",
  "companies_house",
  "nz_companies",
  "ariregister",
  "cvr_denmark",
  "ny_dos",
  "ct_sots",
  "nta_japan",
  "ur_latvia",
  "ica_israel",
  "sirene",
  "bodacc",
  "joafe",
] as const;

export type HistorySourceId = (typeof HISTORY_SOURCES)[number];

/**
 * How each register is named to a reader.
 *
 * `cvr_denmark` was missing here until Phase 190, so a Danish row chipped as
 * the raw slug — invisible until a Danish company with history was looked at,
 * which is the failure mode of a label map that is not derived from anything.
 */
export const HISTORY_SOURCE_LABEL: Record<string, string> = {
  gleif: "GLEIF",
  companies_house: "Companies House",
  nz_companies: "Companies Office (NZ)",
  ariregister: "e-Äriregister (EE)",
  cvr_denmark: "CVR (DK)",
  ny_dos: "Dept. of State (NY)",
  ct_sots: "Secretary of the State (CT)",
  nta_japan: "National Tax Agency (Japan)",
  ur_latvia: "Register of Enterprises (LV)",
  ica_israel: "Corporations Authority (IL)",
  sirene: "Sirene (FR)",
  bodacc: "BODACC (FR)",
  joafe: "Journal officiel (JOAFE)",
};

/** The JOAFE's notices on DILA's portal, filtered to this association: by its
 *  RNA number (a W-number, how a notice names an association) or, for an
 *  accounts deposit, by its SIREN. The JOAFE is not a register OpenCheck
 *  looks a company up in, so it has no register-link entry. */
export const JOAFE_TABLE_URL =
  "https://journal-officiel-datadila.opendatasoft.com/explore/dataset/jo_associations/table/";

function joafeUrl(number: string | undefined): string | null {
  if (!number) return null;
  if (/^W\d{9}$/.test(number)) return `${JOAFE_TABLE_URL}?q=${encodeURIComponent(`numero_rna:${number}`)}`;
  if (/^\d{9}$/.test(number)) return `${JOAFE_TABLE_URL}?q=${encodeURIComponent(`dca_siren:${number}`)}`;
  return null;
}

export function historySourceLabel(sourceId: string): string {
  return HISTORY_SOURCE_LABEL[sourceId] ?? sourceId;
}

/** Rows shown before the timeline collapses behind a control. */
export const VISIBLE_ROWS = 10;

/**
 * The public record a row came from, or `null` when the register publishes no
 * addressable page for it.
 *
 * GLEIF is addressed by the LEI the caller already holds; the five national
 * registers each need their own number, which is why `/history` grew
 * `registry_numbers` in Phase 190. Before that only GLEIF and Companies House
 * could be linked and the other three rendered as plain text — a timeline that
 * shows a change and cannot say where to read it is doing half its job.
 */
export function recordUrl(
  sourceId: string,
  lei: string,
  registryNumbers: Record<string, string> = {},
): string | null {
  if (sourceId === "gleif") {
    return `https://search.gleif.org/#/record/${encodeURIComponent(lei)}`;
  }
  // INSEE publishes no per-unit page of its own; the State's Annuaire des
  // entreprises shows the Sirene record by SIREN (the source card's link).
  // Not in the register-link table: there `siren` already names INPI's page.
  if (sourceId === "sirene") {
    const siren = registryNumbers.sirene;
    return siren && /^\d{9}$/.test(siren)
      ? `https://annuaire-entreprises.data.gouv.fr/entreprise/${siren}`
      : null;
  }
  // BODACC is a bulletin, not a register with a record page: the chip opens
  // DILA's search of every notice naming the SIREN, and each row links to its
  // own notice (`record_url`). Mirrors `bodacc.SEARCH_URL` in the backend.
  if (sourceId === "bodacc") {
    const siren = registryNumbers.bodacc;
    return siren ? bodaccSearchUrl(siren) : null;
  }
  if (sourceId === "joafe") return joafeUrl(registryNumbers[sourceId]);
  // Connecticut's business search has no per-business address; the chip
  // opens the open-data row for the business ID (`ct_sots.record_url` in the
  // backend, the source card's link). Not in the register-link table, which
  // would put the same query on every lookup as a "Register record".
  if (sourceId === "ct_sots") {
    const id = registryNumbers.ct_sots;
    return id && /^\d{7}$/.test(id) ? connecticutRecordUrl(id) : null;
  }
  // The NTA's page for the number shows its change history (変更履歴), the
  // same history the Web-API serves. Mirrors `nta_japan.record_url`.
  if (sourceId === "nta_japan") {
    const number = registryNumbers.nta_japan;
    return number && /^\d{13}$/.test(number) ? ntaJapanRecordUrl(number) : null;
  }
  // Phase 296: every register's address comes from the one register-link table
  // (lib/registerLinks.ts). The History tab reads its `history` entry where
  // there is one — Companies House's filing history; New York's open-data
  // query, since DOS's own inquiry has no per-entity address — and the
  // record page otherwise. The NZ caution that lived here holds in the table:
  // the company number addresses the record directly and must never go to
  // the register's `/search?q=` page, which renders an empty form.
  return registerHistoryUrl(sourceId, registryNumbers[sourceId]);
}

/** The corporate number's history page on the NTA's publication site. */
export function ntaJapanRecordUrl(number: string): string {
  return `https://www.houjin-bangou.nta.go.jp/henkorireki-johoto.html?selHouzinNo=${encodeURIComponent(number)}`;
}

/** The notice the NTA's Web-API terms (article 6) require wherever the
 *  Web-API's data is shown. Mirrors `nta_japan.API_NOTICE` in the backend. */
export const NTA_API_NOTICE =
  "このサービスは、国税庁法人番号システムWeb-API機能を利用して取得した情報をもとに作成しているが、サービスの内容は国税庁によって保証されたものではない。";

/** DILA's search of every BODACC notice naming a SIREN. */
export function connecticutRecordUrl(businessId: string): string {
  return `https://data.ct.gov/resource/n7gp-d28j.json?accountnumber=${encodeURIComponent(businessId)}`;
}

export function bodaccSearchUrl(siren: string): string {
  return `https://bodacc-datadila.opendatasoft.com/explore/dataset/annonces-commerciales/table/?q=${encodeURIComponent(siren)}`;
}

/** Earliest and latest dated year across entries, or `null` when none is dated. */
export function datedSpan(entries: HistoryEntry[]): { from: string; to: string } | null {
  const dates = entries.map((e) => e.date).filter((d): d is string => !!d).sort();
  if (dates.length === 0) return null;
  return { from: dates[0].slice(0, 4), to: dates[dates.length - 1].slice(0, 4) };
}

/** Entries a second register also recorded — the merge's own evidence. */
export function corroboratedCount(entries: HistoryEntry[]): number {
  return entries.filter((e) => e.sources.length > 1).length;
}

/**
 * Registers that hold this company but returned no events.
 *
 * Read from `registry_numbers` minus `sources`. A register here was asked and
 * had nothing to say, or could not be asked because OpenCheck has no key for
 * it — either way the tab names it rather than leaving the reader to assume
 * the timeline is the whole of the company's recorded history.
 */
export function silentRegisters(data: HistoryResponse): string[] {
  const answered = new Set(data.sources);
  const unanswered = data.registers_unavailable ?? {};
  return Object.keys(data.registry_numbers ?? {})
    .filter((id) => !answered.has(id) && !(id in unanswered))
    .sort();
}

function numberWord(n: number): string {
  return ["No", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine"][n] ?? String(n);
}

/**
 * The tab's opening sentence, built from the numbers rather than asserted.
 *
 * It has to carry the advocacy point without overstating it: history is
 * scarce, the registers that keep it disagree about what a date means, and an
 * empty timeline is a statement about record-keeping rather than about the
 * company.
 */
export function historySentence(data: HistoryResponse, name: string): string {
  const n = data.sources.length;
  const entries = data.notable ?? [];
  const absence =
    "That is an absence of records, not a finding that nothing changed.";

  if (n === 0 || entries.length === 0) {
    if (n === 0) {
      return `No register OpenCheck can ask publishes a change log for ${name}. ${absence}`;
    }
    const which = n === 1 ? "One register holds" : `${numberWord(n)} registers hold`;
    // The negative lives in this phrase, so each number carries its own.
    const none =
      n === 1 ? "it records no notable change" : "none of them records a notable change";
    return `${which} a change log for ${name}, and ${none} to its ownership or identity. ${absence}`;
  }

  const registers =
    n === 1 ? "One register publishes" : `${numberWord(n)} registers publish`;
  const span = datedSpan(entries);
  const changes = `${entries.length.toLocaleString()} notable ${entries.length === 1 ? "change" : "changes"}`;
  const opening = span
    ? `${registers} a change log for ${name} — ${changes}${span.from === span.to ? ` in ${span.from}` : ` between ${span.from} and ${span.to}`}`
    : `${registers} a change log for ${name} — ${changes}`;

  const agreed = corroboratedCount(entries);
  const tail =
    n === 1
      ? "No second register keeps a history to compare it against."
      : agreed === 0
        ? "No change is recorded by more than one of them: they log different things, and a date one calls effective another calls the day it noticed."
        : `${agreed.toLocaleString()} of them ${agreed === 1 ? "is" : "are"} recorded by more than one register, which is how a filing date and the day a register noticed can be told apart.`;

  return `${opening}. ${tail}`;
}

/**
 * The standing caveat under the sentence — true of every entity, so it is not
 * built from the numbers.
 *
 * FATF Recommendations 24 and 25 ask registers to keep beneficial ownership
 * records for at least five years after a company is struck off, and most keep
 * far better records of corporate changes than of ownership changes. The
 * asymmetry is the thing an investigator most needs to know before reading a
 * short timeline as a quiet company.
 */
export const HISTORY_CAVEAT =
  "Most registers publish no history at all, and those that do keep changes of name, address and status far better than changes of ownership. What is missing here is usually a register that keeps no record, not a change that did not happen.";

/**
 * What each register's change log covers, said once under the register list
 * when that register contributed — so a reader knows what a short Estonian
 * timeline was read from. The e-Äriregister history (SOAP, credentialed) is
 * the registry card's every dated row and the beneficial-owner history; the
 * off-card shareholder list carries dated history long before the card's own
 * shareholder role began on 1 Sept 2023 (Bolt Technology OÜ's ended
 * holdings start in 2013), so no 2023 boundary is claimed.
 */
export const REGISTER_READ_NOTES: Record<string, string> = {
  sirene:
    "From INSEE's Sirene register: each period of the legal unit's record, compared with the one before — names, legal forms, active or ceased, head-office moves and main activity. A change of activity code that only follows a new version of the NAF classification is not shown. Many older changes were dated by INSEE's yearly processing (1 January up to 2008, or 25 December); those give the year INSEE recorded them, not the day. The first period's start is where INSEE's record begins, not when the company was founded.",
  bodacc:
    "From BODACC, the official bulletin in which French registers and courts publish notices about a company: collective proceedings, removals from the register, changes, sales of a business and accounts filed. Each row links to its notice. No person is named — not a sole trader, a director or a liquidator — and a sale is shown from the seller's side with the buyer named only where it is a company. Judgments of personal bankruptcy and management bans are left out: they are about a person, not the company. Notices start in 2008.",
  joafe:
    "From the Journal officiel des associations et fondations d'entreprise: what the association declared to its prefecture — its creation, a change of name, seat, purpose or statutes, its dissolution — and every deposit of annual accounts. Associations' notices are reached through the RNA, so notices before 2009 are not; a fondation d'entreprise or fonds de dotation is reached through its accounts only. A seat transfer is shown by commune and postcode, never the street, and a change of purpose as filed, never its text. A corrected notice replaces the one it corrects.",
  ct_sots:
    "From the Connecticut Secretary of the State's open data: every filing the business made — formations, amendments, agent and address changes, dissolutions, withdrawals, reinstatements, mergers — and its recorded name changes. Annual reports are counted on one row. A merger certificate does not name the other business, and a filing's organizer is never shown. For a business formed elsewhere, a dissolution or withdrawal ends only its registration in Connecticut.",
  nta_japan:
    `From the National Tax Agency's Corporate Number Web-API: every change to the record it publishes — the name, the head office's address in Japan or abroad, a closed registration record with its cause and, after a merger, the company that took it over — and the day the corporate number was assigned. The history begins on 5 Oct 2015, when corporate numbers began, so an earlier change is not in it, and most companies existing then show that day as their number's assignment. For a registered company the date is the day the change was registered; the day it took effect is not published. The register names no officers or owners. ${NTA_API_NOTICE} (This service is built on information obtained through the National Tax Agency's Corporate Number System Web-API, but its content is not guaranteed by the National Tax Agency.)`,
  ica_israel:
    "From the Israel Corporations Authority's change log, which publishes one year of requests and names only the kind of request and the day its status was last updated — never who or what changed, and not the day it was filed. A share transfer is shown as recorded, with its parties not published; a winding-up or a change of name as a request recorded, not as the status or name it led to. OpenCheck keeps the rows from build to build, so this history grows past the register's year; before the earliest day it holds, an empty timeline is a log that was not kept, not a quiet company.",
  ur_latvia:
    "From the Register of Enterprises' open data, which publishes current records only: when each current shareholder, beneficial owner and officer was entered, every former name with the day it ended, and every liquidation, reorganisation, insolvency proceeding and suspension with the register's own date. The register publishes no end dates for people, so a shareholder, beneficial owner or officer who has left does not appear here — their departure is not published, not a change that did not happen.",
  ariregister:
    "From the e-Äriregister: the registry card's dated history — names, addresses, legal forms, statuses and every person on and off the card, shareholders included — and the beneficial-owner history. Former shareholders and former beneficial owners are drawn in the ownership graph too. Every numbered entry on the registry card is listed with the administrative changes; where the dated history could not be read, the card's status, name and merger entries stand in for it. Decisions to dissolve, bankruptcies and every merger, division or transformation come from the register's general data, with the other companies named.",
};

/** The notes for the registers that contributed to this timeline. */
export function registerReadNotes(data: HistoryResponse): string[] {
  return data.sources
    .map((s) => {
      const note = REGISTER_READ_NOTES[s];
      const since = data.registers_kept_since?.[s];
      const truncated = data.registers_truncated?.[s]
        ? " OpenCheck read the newest 1,000 notices; older ones are not shown."
        : "";
      if (!note) return note;
      return since
        ? `${note} OpenCheck's copy reaches back to ${utcDate(since)}.${truncated}`
        : `${note}${truncated}`;
    })
    .filter((n): n is string => Boolean(n));
}

/**
 * Words for why a register did not answer (`registers_unavailable`).
 * `partial` (UR Latvia: some tables answered, some did not) has its own line.
 */
const UNAVAILABLE_WORDS: Record<string, string> = {
  timeout: "did not answer in time",
  rate_limited: "is limiting requests",
  // The NTA's 404: the application ID was not accepted (never "no record").
  id_refused: "did not accept OpenCheck's application ID",
  // OpenCheck's own daily cap on Web-API calls (the terms forbid bulk use).
  refused_budget: "was not asked, because OpenCheck's daily allowance of calls is spent",
};

/**
 * A sentence per register that was asked and did not answer. Its silence on
 * the timeline is unchecked, so it is said apart from the registers that
 * answered with nothing.
 */
export function unavailableRegisterLines(data: HistoryResponse): string[] {
  return Object.entries(data.registers_unavailable ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([s, reason]) =>
      reason === "partial"
        ? `${historySourceLabel(s)} answered only in part, so some of its records were not read. A change missing from it is unchecked, not a finding that nothing changed — try again later.`
        : `${historySourceLabel(s)} ${UNAVAILABLE_WORDS[reason] ?? "returned an error"}, so its notices were not read. An empty timeline from it is unchecked, not a quiet company — try again later.`,
    );
}

/** What a register withholds from the public, by table (`registers_withheld`). */
const WITHHELD_WORDS: Record<string, string> = {
  stockholders:
    "no longer lets the public read the shareholders of a joint-stock company (akciju sabiedrība), so no shareholder of one is shown here and their arrivals are not dated",
};

/**
 * A sentence per register that withholds part of its data from the public.
 * It is the register's choice, said apart from a register that did not
 * answer: trying again will not bring it back.
 */
export function withheldRegisterLines(data: HistoryResponse): string[] {
  return Object.entries(data.registers_withheld ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .flatMap(([s, tables]) =>
      tables.map(
        (t) =>
          `${historySourceLabel(s)} ${WITHHELD_WORDS[t] ?? `withholds its ${t} from the public, so they are not shown here`}. That is the register's restriction, not a finding about the company.`,
      ),
    );
}

/**
 * Whether a row's date is one of INSEE's processing dates, whose year is right
 * and whose day is not (the Sirene history ticket, decision C): the emitter
 * marks them `recorded`, and a `recorded` row that only Sirene contributed to
 * is one of them.
 */
export function sireneYearOnly(basis: string, sources: readonly string[]): boolean {
  return basis === "recorded" && sources.length > 0 && sources.every((s) => s === "sirene");
}

const ISO_DAY = /^\d{4}-\d{2}-\d{2}$/;

/**
 * A day in words, "30 Dec 2022" — the house form (`utcDate`). Anything that is
 * not a whole ISO day (a year, a year and month) is shown as given, never
 * completed to a day the source did not state.
 */
export function dayText(date: string | null | undefined): string | null {
  if (!date) return null;
  const day = date.slice(0, 10);
  return ISO_DAY.test(day) ? utcDate(`${day}T00:00:00Z`) : date;
}

/**
 * The date as a row shows it: the day in words, or for an INSEE processing
 * date "recorded by INSEE in <year>" — never a day the register did not mean.
 */
export function dateText(
  date: string | null | undefined,
  basis: string,
  sources: readonly string[],
): string | null {
  if (!date) return null;
  if (sireneYearOnly(basis, sources)) return `recorded by INSEE in ${date.slice(0, 4)}`;
  return dayText(date);
}

/**
 * The change a notable row shows under its label. A GLEIF consolidation row
 * carries GLEIF's relationship in words and no "before" (the backend words
 * it: "Consolidated by its ultimate parent"), so it is shown without an arrow
 * from nothing.
 */
export function transitionText(entry: HistoryEntry): string | null {
  if (!entry.value_old && !entry.value_new) return null;
  if (!entry.value_old && entry.record_type === "relationship") return entry.value_new;
  return `${entry.value_old ?? "—"} → ${entry.value_new ?? "—"}`;
}

const LEI_SHAPE = /^[0-9A-Z]{18}[0-9]{2}$/;

/**
 * The other end of a row: the parent's name with its LEI where OpenCheck holds
 * the name, the LEI said as one where it does not, else the source's own text
 * (a Companies House officer's name).
 */
export function counterpartyText(entry: HistoryEntry): string | null {
  const party = entry.counterparty;
  if (!party) return null;
  const isLei = LEI_SHAPE.test(party);
  if (entry.counterparty_name) {
    return isLei ? `${entry.counterparty_name} · LEI ${party}` : entry.counterparty_name;
  }
  return isLei ? `LEI ${party}` : party;
}

/**
 * The relationship's own period, for an ownership or control row: "from
 * 30 Dec 2022", with "to …" only where the source gives the relationship an
 * end. GLEIF's accounting periods are never this period.
 */
export function interestText(entry: HistoryEntry): string | null {
  if (entry.tier !== 1 || !entry.interest_start_date) return null;
  const from = `from ${dayText(entry.interest_start_date)}`;
  return entry.interest_end_date ? `${from} to ${dayText(entry.interest_end_date)}` : from;
}

/**
 * The label under a date, saying what that date actually means.
 *
 * "as recorded by GLEIF" names GLEIF rather than "the register" because GLEIF
 * was the only emitter that produced a `recorded` basis — the national
 * registers publish real effective dates, except Latvia's beneficial-owner
 * and officer tables, which carry only the day UR entered the row; those
 * rows name no GLEIF source and read "as entered by the register". (New
 * York's chief executive rows are `snapshot_window`: DOS publishes the
 * statement that names a CEO, not the day they took office.) And because a cluster's shown
 * date is its most authoritative one (effective outranks recorded), a row
 * still reading `recorded` is one no register dated for us. Generalising the
 * wording would lose that, for no source it would become true of.
 */
export function basisLabel(basis: string, sources: readonly string[] = []): string {
  if (basis === "effective") return "as filed";
  // The date text already says it (`dateText`).
  if (sireneYearOnly(basis, sources)) return "";
  if (basis === "recorded") {
    // The Latvian register dates a beneficial owner or officer only by the
    // day it entered the row (the Estonia–Latvia emitters phase): a
    // `recorded` row no GLEIF source contributed to is the register's entry
    // date, and must not be credited to GLEIF.
    // Japan: for a registered company the NTA dates a change by the day it
    // was registered (decision B on the Japan History ticket).
    if (sources.length > 0 && sources.every((s) => s === "nta_japan")) return "as registered";
    if (sources.length > 0 && !sources.includes("gleif")) return "as entered by the register";
    return "as recorded by GLEIF";
  }
  if (basis === "snapshot_window") return "approximate";
  return "";
}

// --------------------------------------------------------------------------
// Rail rows — moved here from the component in Phase 190
// --------------------------------------------------------------------------

export type Row =
  | { kind: "notable"; date: string; entry: HistoryEntry }
  | { kind: "noise"; date: string; raw: HistoryRawChange }
  | { kind: "board"; date: string; raw: HistoryRawChange };

/** Tier-3 (administrative noise) raw changes, used by the full-timeline toggle. */
export function noiseEventsOf(data: HistoryResponse): HistoryRawChange[] {
  return (data.events ?? []).filter((e) => e.tier === 3);
}

/** Sentinel date for undated rows so they always sort to the bottom. */
const _UNDATED = "9999-12-31";

/**
 * The rail rows: notable entries always; noise rows when toggled on. Sorted
 * newest-first (reverse chronological); undated rows pinned last.
 *
 * The endpoint returns events oldest-first — that is the right order for an
 * audit trail and the wrong one for a reader, who arrives asking what changed
 * most recently.
 */
export function buildTimelineRows(
  data: HistoryResponse,
  showNoise: boolean,
  showBoard = false,
): Row[] {
  const out: Row[] = data.notable.map((entry) => ({
    kind: "notable",
    date: entry.date ?? _UNDATED,
    entry,
  }));
  if (showNoise) {
    for (const raw of noiseEventsOf(data))
      out.push({ kind: "noise", date: raw.event_date ?? _UNDATED, raw });
  }
  if (showBoard) {
    for (const raw of boardChangesOf(data))
      out.push({ kind: "board", date: raw.event_date ?? _UNDATED, raw });
  }
  out.sort((a, b) => {
    const aMissing = a.date === _UNDATED;
    const bMissing = b.date === _UNDATED;
    if (aMissing !== bMissing) return aMissing ? 1 : -1; // undated last
    return b.date.localeCompare(a.date); // newest first
  });
  return out;
}

/**
 * What to tell the reader when GLEIF would not answer, or `null`.
 *
 * The Time Machine's silent failure was the worst of the three GLEIF panels:
 * a 429 emptied the change log AND — because the Companies House / NZ /
 * Estonia / Denmark branches gate on a registry number that only the GLEIF
 * record carries — stopped every other source from being attempted, leaving a
 * near-empty timeline that read as "checked, nothing happened". These
 * sentences say which of those two things actually occurred.
 */
export function historyDegradedNotice(data: HistoryResponse): string | null {
  const recordDown = data.gleif_record_available === false;
  const eventsDown = data.gleif_events_available === false;
  if (!recordDown && !eventsDown) return null;

  const parts: string[] = [];
  if (eventsDown && recordDown) {
    parts.push(
      "GLEIF is rate-limiting or unreachable, so this entity's change history could not be checked.",
    );
  } else if (eventsDown) {
    parts.push(
      "GLEIF did not return its change log, so any GLEIF-recorded changes are missing from this timeline.",
    );
  } else {
    parts.push("GLEIF did not return this entity's record.");
  }
  if (data.registry_sources_blocked) {
    parts.push(
      "The company-registry histories (Companies House, NZ, Estonia, Denmark, New York, France) could not be attempted either — the registry number they need comes from that record.",
    );
  } else if (recordDown && data.company_number_basis === "cached") {
    parts.push(
      "The company-registry histories were still attempted, using a registry number from OpenCheck's cached copy of the GLEIF record.",
    );
  }
  parts.push("What is shown is not a finding that nothing changed.");
  return parts.join(" ");
}

// --------------------------------------------------------------------------
// Board changes — Phase 194
//
// Who joined and who left, as its own opt-in stream. Not `notable`: an
// appointment is not a beneficial ownership change, and on Lloyds Bank PLC
// there are 195 of them against 10 notable rows, so promoting them would bury
// the thing the tab leads on.
//
// Phase 198 changed where these come from. They were read out of the filing
// history, which cost nothing extra but published only a name — 75 of 246
// rows named anyone at all, and none of them could be pointed at a person.
// They are read from the register's officers list now: fewer rows (195, and
// the pre-1992 tail is gone, because Companies House holds officer records
// from 1992 for this company while its filings go back to 1986), but every
// one names the officer and carries the id the graph keys a person on. The
// officer filings did not disappear; they are typed rows in the
// administrative stream, where the ones that are not turnover always were.
// --------------------------------------------------------------------------

/** Tier-4 (board turnover) raw changes: appointments and resignations. */
export function boardChangesOf(data: HistoryResponse): HistoryRawChange[] {
  return (data.events ?? []).filter((e) => e.tier === 4);
}

/**
 * What the board stream says about itself, or `null` when there is nothing to
 * open. Built from the rows, never from a literal: the counts, the span, and
 * how many of them name anybody.
 *
 * The naming clause survives Phase 198 even though the officers list names
 * everyone it lists, because the register does not key every officer it
 * holds, and a stream that silently dropped the unnamed ones would be a
 * quieter lie than one that counts them.
 */
export function boardChangesSummary(rows: HistoryRawChange[]): string | null {
  if (rows.length === 0) return null;

  const dates = rows
    .map((r) => r.event_date)
    .filter((d): d is string => Boolean(d))
    .sort();
  const named = rows.filter((r) => Boolean(r.counterparty)).length;

  const count =
    rows.length === 1
      ? "1 appointment or resignation"
      : `${rows.length.toLocaleString()} appointments and resignations`;
  const span =
    dates.length === 0
      ? null
      : dates[0].slice(0, 4) === dates[dates.length - 1].slice(0, 4)
        ? `in ${dates[0].slice(0, 4)}`
        : `between ${dates[0].slice(0, 4)} and ${dates[dates.length - 1].slice(0, 4)}`;

  let naming: string;
  if (named === rows.length)
    naming = rows.length === 1 ? "naming the officer" : "each naming the officer";
  else if (named === 0) naming = "none of which name the officer";
  else if (named === 1) naming = "1 of which names the officer";
  else naming = `${named.toLocaleString()} of which name the officer`;

  const head = [count, span].filter(Boolean).join(" ");
  return `${head} — ${naming}.`;
}

/**
 * What to tell the reader when the register holds more filings than the fetch
 * read, or `null`.
 *
 * Companies House answers filing-history newest-first, so a truncated history
 * is missing its oldest end. Saying nothing would let a 1,000-filing view read
 * as a complete one, which is the defect Phase 192 fixed on the officers list.
 * Since Phase 198 this bounds the administrative stream only — the board
 * stream is read from the officers list, which is fetched whole.
 */
export function filingsTruncatedNotice(data: HistoryResponse): string | null {
  if (!data.filings_truncated) return null;
  return (
    "Companies House holds more filings than this view reads. Its history is " +
    "returned newest first, so the filings not shown are the oldest — this " +
    "timeline starts later than the company does."
  );
}

/**
 * What to tell the reader when the board stream is empty for a company the
 * officers list was never read for, or `null`.
 *
 * Phase 198. Every other emptiness on this tab already says which kind it is
 * — `gleif_record_available` for the change log, `registry_sources_blocked`
 * for the registry sources. The board stream had no such flag because it fell
 * out of a fetch that was happening anyway; now it has its own call, and a
 * call that did not happen must not look like a company with no board.
 */
export function boardUncheckedNotice(data: HistoryResponse): string | null {
  if (data.officers_available !== false) return null;
  if ((data.events ?? []).some((e) => e.tier === 4)) return null;
  return (
    "The register's officers list was not read for this company, so there is " +
    "no board history to show — which is not the same as a company with no " +
    "board changes."
  );
}

/**
 * The BODS person statement a board row points at, or `null` when the row
 * identifies nobody.
 *
 * Two separate conditions, and the second is the one that is easy to forget:
 * the register may key an officer OpenCheck does not draw. The graph holds
 * *serving managing officials* — a resigned director, or a secretary, is on
 * this stream and not in that graph — so `known` is the caller's set of
 * statement ids and a row outside it stays plain text. Linking to a node that
 * is not there would be worse than not linking.
 */
export function boardRowPersonId(
  row: HistoryRawChange,
  known: ReadonlySet<string>,
): string | null {
  const sid = row.party_statement_id;
  if (!sid) return null;
  return known.has(sid) ? sid : null;
}

/**
 * Where a linkable board row goes: the FullCheck network, focused on that
 * person.
 *
 * A real href rather than a click handler alone, so the row survives a
 * right-click, a middle-click and a copied link — the modes are URL-addressed
 * (`?mode=`) precisely so a view can be shared, and a control that only works
 * on a plain left-click would be the one part of the tab that is not.
 */
export function boardRowPersonHref(lei: string, statementId: string): string {
  const params = new URLSearchParams({
    lei,
    mode: "full",
    focus: statementId,
  });
  return `/?${params.toString()}`;
}

/**
 * How many rows in this stream can reach a person, and the sentence that says
 * why the rest cannot — or `null` when the question does not arise.
 *
 * This exists because the honest number is small. On Lloyds Bank PLC 15 of
 * 195 board rows link: the graph draws the officers who are *serving*, and
 * the board stream is mostly people who have left. Fifteen scattered links in
 * a stream of otherwise identical rows read as broken unless the page says
 * plainly what makes a row linkable — which is why the affordance is labelled
 * and counted rather than left as a bare underline on a name.
 */
export function boardLinkSummary(
  rows: HistoryRawChange[],
  known: ReadonlySet<string>,
): string | null {
  if (rows.length === 0 || known.size === 0) return null;
  const linked = rows.filter((r) => boardRowPersonId(r, known)).length;
  if (linked === 0) return null;
  const count =
    linked === 1
      ? "One row reaches a person in the network"
      : `${linked.toLocaleString()} of these rows reach a person in the network`;
  return (
    `${count}: the graph draws the officers currently serving, so an ` +
    "appointment links where that person is still on the board. The rest name " +
    "an officer the register no longer lists as serving, and there is no node " +
    "to point at."
  );
}
