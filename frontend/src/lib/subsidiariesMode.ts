/**
 * The Subsidiaries tab's values layer (Phase 185).
 *
 * Several lists can describe one company's subsidiaries — GLEIF Level 2, OECD-UNSD
 * MEIP, EITI's declared list and Global Energy Monitor's ownership graph —
 * and they disagree, because none of them measures the same thing. The tab
 * keeps them apart and says what each measures. What it *does* try to settle
 * is which rows are companies OpenCheck can open: a row carries an LEI when
 * its own source publishes one, and otherwise a name-derived match is offered
 * from the LEI-keyed lists, chipped as a name match and never asserted.
 *
 * Everything here is pure so it runs in the node suite. The comparison key is
 * `compareKey` from `lib/vocab.ts`, the same one the EITI card used.
 */

import type {
  DeclaredSource,
  DeclaredSourceId,
  SubsidiariesResponse,
  SubsidiaryChild,
  SubsidiaryJurisdiction,
} from "./api";
import { formatProfileDate } from "./subjectProfile";
import { compareKey } from "./vocab";

export type ListId = DeclaredSourceId | "gleif";

/** The Subsidiaries tab of a company's report. */
export function subsidiaryHref(lei: string): string {
  return `/?lei=${encodeURIComponent(lei)}&mode=subsidiaries`;
}

export const LIST_LABEL: Record<ListId, string> = {
  gleif: "GLEIF Level 2",
  meip: "OECD-UNSD MEIP",
  eiti_assessment: "EITI",
  climatetrace: "Global Energy Monitor",
  ariregister: "Estonian e-Business Register",
};

/** One row of any list, after resolution. */
export interface ResolvedRow {
  name: string;
  /** The LEI this row's own source publishes, if any. */
  lei: string | null;
  /** An LEI another list holds for the same name — a name match, never an
   *  identifier. `from` names which list supplied it. */
  matched: { lei: string; from: ListId } | null;
  country: string | null;
  relation: string | null;
  percent: number | null;
  years: string[];
  via: string | null;
  /** The row's own register number, where its source publishes one. */
  registerId: { scheme: string; id: string } | null;
  /** The other lists that carry this name (by comparison key). */
  alsoIn: ListId[];
}

export interface ResolvedList {
  id: ListId;
  label: string;
  rows: ResolvedRow[];
  /** Rows whose own source publishes an LEI. */
  withLei: number;
  /** Rows that gained a name-derived LEI from another list. */
  matched: number;
  /** Rows OpenCheck can open — either of the above. */
  openable: number;
}

export interface Coverage {
  lists: ResolvedList[];
  /** Distinct comparison keys across every list — the union. */
  distinctNames: number;
  /** Keys that appear in two or more lists. */
  agreedNames: number;
  /** Rows across every list that can be opened in OpenCheck. */
  openable: number;
  listed: number;
}

function keyIndex(rows: { name: string; lei: string | null }[]): Map<string, string | null> {
  const out = new Map<string, string | null>();
  for (const r of rows) {
    const k = compareKey(r.name);
    if (!k) continue;
    // Keep an LEI if any row with this key carries one.
    if (!out.has(k) || (!out.get(k) && r.lei)) out.set(k, r.lei ?? null);
  }
  return out;
}

/**
 * Resolve every list against every other. `gleif` may be null when the GLEIF
 * network has not been fetched (or was refused) — then no name match is
 * drawn from it, and it is absent from `lists` rather than shown empty, so a
 * failed fetch never reads as "GLEIF holds none of these".
 */
export function resolveLists(
  declared: DeclaredSource[],
  gleif: SubsidiaryChild[] | null,
): Coverage {
  type Raw = { id: ListId; label: string; rows: { name: string; lei: string | null; extra: Partial<ResolvedRow> }[] };
  const raw: Raw[] = [];
  if (gleif) {
    raw.push({
      id: "gleif",
      label: LIST_LABEL.gleif,
      rows: gleif.map((c) => ({
        name: c.name || c.lei,
        lei: c.lei,
        extra: { country: c.jurisdiction, relation: c.relation },
      })),
    });
  }
  for (const src of declared) {
    if (!src.covered || !src.available) continue;
    raw.push({
      id: src.id,
      label: LIST_LABEL[src.id] ?? src.label,
      rows: src.rows.map((r) => ({
        name: r.name,
        lei: r.lei,
        extra: {
          country: r.country,
          relation: r.relation,
          percent: r.percent,
          years: r.years,
          via: r.via,
          registerId: r.register_id ?? null,
        },
      })),
    });
  }

  const indexes = new Map<ListId, Map<string, string | null>>();
  for (const list of raw) indexes.set(list.id, keyIndex(list.rows));

  const lists: ResolvedList[] = raw.map((list) => {
    const rows: ResolvedRow[] = list.rows.map((r) => {
      const k = compareKey(r.name);
      const alsoIn: ListId[] = [];
      let matched: ResolvedRow["matched"] = null;
      for (const other of raw) {
        if (other.id === list.id || !k) continue;
        const idx = indexes.get(other.id)!;
        if (!idx.has(k)) continue;
        alsoIn.push(other.id);
        const lei = idx.get(k);
        if (!r.lei && !matched && lei) matched = { lei, from: other.id };
      }
      return {
        name: r.name,
        lei: r.lei,
        matched,
        country: r.extra.country ?? null,
        relation: r.extra.relation ?? null,
        percent: r.extra.percent ?? null,
        years: r.extra.years ?? [],
        via: r.extra.via ?? null,
        registerId: r.extra.registerId ?? null,
        alsoIn,
      };
    });
    const withLei = rows.filter((r) => r.lei).length;
    const matchedN = rows.filter((r) => !r.lei && r.matched).length;
    return { id: list.id, label: list.label, rows, withLei, matched: matchedN, openable: withLei + matchedN };
  });

  const seen = new Map<string, number>();
  for (const idx of indexes.values()) for (const k of idx.keys()) seen.set(k, (seen.get(k) ?? 0) + 1);
  const agreedNames = [...seen.values()].filter((n) => n >= 2).length;

  return {
    lists,
    distinctNames: seen.size,
    agreedNames,
    openable: lists.reduce((n, l) => n + l.openable, 0),
    listed: lists.reduce((n, l) => n + l.rows.length, 0),
  };
}

/** Rows a reader should see first: those OpenCheck can open, then by name. */
export function orderRows(rows: ResolvedRow[]): ResolvedRow[] {
  return [...rows].sort((a, b) => {
    const oa = a.lei || a.matched ? 0 : 1;
    const ob = b.lei || b.matched ? 0 : 1;
    if (oa !== ob) return oa - ob;
    if ((b.percent ?? -1) !== (a.percent ?? -1)) return (b.percent ?? -1) - (a.percent ?? -1);
    return a.name.localeCompare(b.name);
  });
}

/**
 * The tab's opening sentence. It is the advocacy point, so it is built from
 * the numbers rather than asserted: how many sources answered, how many names
 * that came to, and how few of those names any two sources share.
 */
export function coverageSentence(cov: Coverage, name: string): string {
  const n = cov.lists.length;
  if (n === 0) {
    return `None of the sources checked publishes a subsidiary list for ${name}. That is an absence of records, not a finding that it has no subsidiaries.`;
  }
  // Covered but empty — a leaf company three registers know and none records
  // as having any (A/S Norske Shell, found on production). "Three sources
  // list subsidiaries of it — 0 names across 0 rows" is arithmetic, not a
  // sentence, and the disagreement clause that follows has nothing to be
  // about. Say the absence in the same voice as the presence.
  if (cov.listed === 0) {
    const covers = n === 1 ? "One source covers" : `${numberWord(n)} sources cover`;
    const lists = n === 1 ? "it lists no subsidiaries" : "none of them lists any subsidiaries";
    return `${covers} ${name}, and ${lists}. That is an absence of records, not a finding that it has no subsidiaries.`;
  }
  const sources = n === 1 ? "One source lists" : `${numberWord(n)} sources list`;
  // "Subsidiaries", never "what it owns": GLEIF Level 2 is accounting
  // consolidation, MEIP group membership, and only some lists state
  // ownership. The sentence covers every list, so it uses the word they share.
  const opening = `${sources} subsidiaries of ${name} — ${cov.distinctNames.toLocaleString()} distinct ${cov.distinctNames === 1 ? "name" : "names"} across ${cov.listed.toLocaleString()} ${cov.listed === 1 ? "row" : "rows"}`;
  if (n === 1) {
    return `${opening}. No second source is available to compare it against.`;
  }
  const agree =
    cov.agreedNames === 0
      ? "no name appears in more than one of them"
      : `only ${cov.agreedNames.toLocaleString()} ${cov.agreedNames === 1 ? "name appears" : "names appear"} in more than one of them`;
  return `${opening}, and ${agree}. That is not because any list is wrong: each measures something different, and no public source publishes the whole picture.`;
}

/** Which rows can be opened, as one sentence for the coverage strip. */
export function openableSentence(cov: Coverage): string {
  if (cov.listed === 0) return "";
  if (cov.openable === 0) {
    return "None of these rows carries an LEI, so none can be opened in OpenCheck yet.";
  }
  const matched = cov.lists.reduce((n, l) => n + l.matched, 0);
  const base = `${cov.openable.toLocaleString()} of ${cov.listed.toLocaleString()} rows can be opened in OpenCheck`;
  return matched > 0
    ? `${base} — ${matched.toLocaleString()} of them by a name match to another list, marked as such.`
    : `${base}.`;
}

function numberWord(n: number): string {
  return ["Zero", "One", "Two", "Three", "Four", "Five"][n] ?? String(n);
}

// ---------------------------------------------------------------------
// The MEIP band's first sentence (Phase 208)
// ---------------------------------------------------------------------

/** The first day of a register edition, written out — "31 December 2024". */
function editionDate(iso: unknown): string | null {
  if (typeof iso !== "string" || !/^\d{4}-\d{2}-\d{2}/.test(iso)) return null;
  const d = new Date(`${iso.slice(0, 10)}T00:00:00Z`);
  if (Number.isNaN(d.getTime())) return null;
  return d.toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
}

/**
 * What the register says about the *subject* — its place in the group — as
 * the sentence that opens the MEIP band. The rows below it are the group's
 * members; this says which group, and from which edition.
 *
 * Mirrors the backend's `finding_meip` sentence on the source card and keeps
 * its vocabulary: a group is named, a company is *listed in* it, and nothing
 * here says "owned by" — MEIP records group membership under a statistical
 * methodology, not shareholding. When the list came from the committed JSON
 * fallback rather than the store (`complete` false), the sentence says the
 * list is the LEI-carrying part; the aside beside it gives the numbers.
 * Returns "" for an unknown context so the band degrades to its measures
 * sentence.
 */
export function meipContextLine(context: Record<string, unknown> | null): string {
  if (!context) return "";
  const edition = editionDate(context.edition);
  const editionClause = edition ? `, register of ${edition}` : "";
  const clauses: string[] = [];
  if (context.mode === "mne_head") {
    clauses.push("One of the 500 largest multinational enterprise groups");
  } else {
    const memberships = typeof context.memberships === "number" ? context.memberships : 1;
    const group = typeof context.parent_mne === "string" && context.parent_mne ? context.parent_mne : null;
    if (memberships > 1) {
      clauses.push(`Listed in ${memberships} groups${group ? `, including ${group}` : ""}`);
    } else if (group) {
      clauses.push(`Listed in the ${group} group`);
    }
    const via = typeof context.immediate_parent === "string" ? context.immediate_parent : "";
    if (via && via !== group) clauses.push(`immediate parent ${via}`);
  }
  if (clauses.length === 0) return "";
  let s = `${clauses.join(", ")}${editionClause}.`;
  if (context.complete === false) {
    s += " Only the members that carry an LEI are listed here.";
  }
  return `${s} `;
}

// ---------------------------------------------------------------------
// Phase 261 — the GLEIF rows' own fields (Phase 255 data)
// ---------------------------------------------------------------------

/** The country spread: ISO 3166-1 codes, a US or Canadian subsidiary counted
 *  under its country rather than its state or province. Reads the backend's
 *  `countries` (Phase 255) and rolls `jurisdictions` up itself when talking
 *  to an older backend, so Shell reads CA 11 and US 18, never CA 5 + CA-AB 6. */
export function countrySpread(data: Pick<SubsidiariesResponse, "jurisdictions" | "countries">): SubsidiaryJurisdiction[] {
  if (data.countries && data.countries.length > 0) return data.countries;
  const counts = new Map<string, number>();
  for (const j of data.jurisdictions ?? []) {
    const code = (j.code || "—").split("-", 1)[0] || "—";
    counts.set(code, (counts.get(code) ?? 0) + j.count);
  }
  return [...counts.entries()]
    .map(([code, count]) => ({ code, count }))
    .sort((a, b) => b.count - a.count || a.code.localeCompare(b.code));
}

/** "Consolidated since 1 Nov 2013", "Consolidated 1 Nov 2013 – ended
 *  3 Mar 2021", "Consolidation ended 3 Mar 2021", or null. The dates are
 *  GLEIF's RELATIONSHIP_PERIOD — when the consolidation began and ended,
 *  never when shares changed hands (Level 2 records no shareholding). */
export function relationshipDates(c: Pick<SubsidiaryChild, "relationship_start" | "relationship_end">): string | null {
  const start = c.relationship_start ? formatProfileDate(c.relationship_start) : null;
  const end = c.relationship_end ? formatProfileDate(c.relationship_end) : null;
  if (start && end) return `Consolidated ${start} – ended ${end}`;
  if (end) return `Consolidation ended ${end}`;
  if (start) return `Consolidated since ${start}`;
  return null;
}

/** The direct parent of an ultimate-only child, as the row states it. */
export type DirectParentLine =
  | { kind: "in_network"; lei: string; name: string }
  | { kind: "outside"; lei: string; sentence: string };

/** Which company an ultimate-only child sits under. In the network: "via"
 *  that row, by name. Outside it: the LEI GLEIF gives, and a sentence saying
 *  the path is not shown — often a lapsed LEI of a merged holding company
 *  (Unilever N.V., BG Group), and without it the row reads as if it hung off
 *  the head. Null for a direct child, and where GLEIF names no parent. */
export function directParentLine(
  c: Pick<SubsidiaryChild, "relation" | "direct_parent_lei" | "direct_parent_in_network">,
  names: ReadonlyMap<string, string | null>,
  headName?: string,
): DirectParentLine | null {
  const parent = c.direct_parent_lei;
  if (c.relation !== "ultimate" || !parent) return null;
  if (c.direct_parent_in_network && names.has(parent)) {
    return { kind: "in_network", lei: parent, name: names.get(parent) || parent };
  }
  const head = headName ? `${headName}'s` : "this network's";
  return {
    kind: "outside",
    lei: parent,
    sentence:
      `GLEIF names ${parent} as its direct consolidating parent. That LEI is not ` +
      `among ${head} subsidiaries in GLEIF, so the path through it is not shown.`,
  };
}

/** Said once, above the rows, when GLEIF would not give the relationship
 *  records or the direct parents (`enriched: false`) — in the voice of
 *  `degraded_detail`, and naming only the half that was refused: on Shell
 *  (29 Sept 2026) every row was dated and only 17 paths were missing, and a
 *  note saying the dates could not be read was untrue. Null when the
 *  enrichment answered, or the backend predates the flag. */
export function enrichmentNote(
  data: Pick<SubsidiariesResponse, "enriched" | "relationships_read" | "parents_read" | "children">,
): string | null {
  if (data.enriched !== false || data.children.length === 0) return null;
  // A backend from before the split: `enriched` is all there is.
  const datesRead = data.relationships_read ?? false;
  const pathsRead = data.parents_read ?? false;
  if (datesRead && !pathsRead) {
    return (
      "GLEIF did not give the direct parent of every indirect subsidiary in this " +
      "network, so some paths through intermediate companies could not be read. " +
      "A row with no “via” line is not a finding that it has no intermediate parent."
    );
  }
  if (pathsRead && !datesRead) {
    return (
      "GLEIF did not give the relationship records for this network, so the dates " +
      "each consolidation began and ended could not be read. A row with no date is " +
      "not a finding that there is none."
    );
  }
  return (
    "GLEIF did not give the relationship records or the direct parents for this " +
    "network, so the dates and the paths through intermediate companies could not " +
    "be read. A row with no date or no “via” line is not a finding that there is none."
  );
}

/** The id a row's anchor carries, so a "via" link can land on its parent. */
export function subsidiaryRowId(lei: string): string {
  return `subsidiary-row-${lei}`;
}
