/**
 * What a source card says in view, and what waits in its note.
 *
 * The rule (Stephen, 23 Dec 2026): explanatory text opens on a click, except
 * a limit without which the finding would read stronger than it is. That
 * limit stays under the finding, in a few words, and the note has the rest.
 *
 * A source with nothing here still has a note: what it is, its record, its
 * date and its licence come from /sources and the run. Add an entry only for
 * something those do not say.
 */
import type { SourceHit } from "./api";
import { readableDate } from "./readableDate";
import { documentsCutNote } from "./registerDocuments";

/** Always true of the source, so written once, above what the rows add. */
export const SOURCE_NOTES: Record<string, { heading: string; text: string }[]> = {
  openaleph: [
    {
      heading: "How to read it",
      text: "A document that mentions the name is not a match on identifiers.",
    },
  ],
  gleif: [
    {
      heading: "How to read it",
      text: "A parent here means accounting consolidation, not shareholding.",
    },
  ],
};

/** Sources whose rows link each record they list, so the card needs no link of
 *  its own: the address OpenCheck has for them is the first contract's. */
export const LISTS_OWN_LINKS: ReadonlySet<string> = new Set([
  "ted_eu",
  "chilecompra",
  "find_tender_uk",
  "austender",
  "mtender_moldova",
  "prozorro_ukraine",
  "kimdis_greece",
  "dgcp_dominican",
  "bg_ppa",
  "compras_gov_br",
  "seao_quebec",
  "grants_canada",
]);

/** What a value is not, where the finding above it states a total. */
const VALUE_LIMIT: Record<string, string> = {
  bg_ppa: "Contract values, not money paid.",
  compras_gov_br: "Award values, not money paid.",
  seao_quebec: "Award values, not money paid.",
  grants_canada: "Agreement values, not money paid.",
  mtender_moldova: "Awards, not contracts.",
};

/** The limits that stay under a row's finding. */
export function rowLimits(hit: SourceHit): string[] {
  if (hit.is_stub) return [];
  const raw = (hit.raw ?? {}) as Record<string, unknown>;
  const out: string[] = [];
  const value = VALUE_LIMIT[hit.source_id];
  if (value) out.push(value);
  switch (hit.source_id) {
    case "find_tender_uk":
      out.push("Awards before Feb 2025 are under-counted.");
      break;
    case "ted_eu":
      out.push("Awards before about 2024 are not covered.");
      break;
    case "prozorro_ukraine": {
      const since = readableDate(raw.harvest_started_from as string | null | undefined);
      if (since) out.push(`Only contracts changed on Prozorro since ${since}.`);
      break;
    }
    case "kimdis_greece": {
      const gaps = (raw.gaps ?? []) as { from: string; to: string }[];
      if (gaps.length) {
        const spans = gaps.map((g) => `${readableDate(g.from)} to ${readableDate(g.to)}`).join(", ");
        out.push(`ΚΗΜΔΗΣ did not answer for ${spans}; contracts posted then are not counted.`);
      }
      break;
    }
    case "ur_latvia": {
      // The daily names file did not answer, so an older copy stood in.
      const asOf = readableDate(raw.former_names_as_of as string | null | undefined);
      if (asOf) out.push(`Former names are from an older copy, dated ${asOf}. Later name changes were not read.`);
      break;
    }
    case "dgcp_dominican":
      if (raw.truncated) out.push("Older contracts may not be counted.");
      break;
    case "grants_canada": {
      // The only link is a number a department typed: a different name beside
      // it is doubt about whose money this is, so it is never behind a click.
      const names = ((raw.recipient ?? {}) as { names?: string[] }).names ?? [];
      if (raw.names_agree === false && names.length) {
        out.push(`Entered with this number under other names: ${names.join("; ")}.`);
      }
      break;
    }
  }
  const cut = documentsCutNote(hit);
  if (cut) out.push(cut);
  return out;
}

const fold = (name: string) => name.toLowerCase().replace(/[\s.,]+/g, " ").trim();

/** The same name but for case, spacing and full stops. "Ltd" and "Limited"
 *  are not the same name: the difference is what a register filed. */
export function sameName(a: string, b: string | null | undefined): boolean {
  return Boolean(b) && fold(a) === fold(b as string);
}

/** "Find a Tender (UK public procurement)" is "Find a Tender" on a button. */
export function shortSourceName(name: string): string {
  return name.replace(/\s*\([^)]*\)\s*$/, "") || name;
}
