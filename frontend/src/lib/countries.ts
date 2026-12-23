/**
 * The Knowability list's own logic: which rows a filter and a search show.
 * The words about a country are the server's (`GET /jurisdictions`).
 */

import type { CountryRow } from "./api";
import { readableDate } from "./readableDate";
import { KNOWABILITY_PATH } from "./views";

export type CountryFilter = "all" | CountryRow["group"];

const FILTER_LABELS: [CountryFilter, string][] = [
  ["all", "All recorded"],
  ["anyone", "Anyone"],
  ["legitimate_interest", "Legitimate interest"],
  ["authorities", "Authorities and obliged entities"],
  ["in_progress", "Being set up"],
  ["no_register", "No register"],
  ["not_recorded", "Not recorded yet"],
];

/** Rows shown before "Show all": enough to see how the list reads. */
export const FIRST_ROWS = 18;

function inFilter(row: CountryRow, filter: CountryFilter): boolean {
  return filter === "all" ? row.recorded : row.group === filter;
}

/** Each filter with its count; one that would show nothing is left out. */
export function countryFilters(rows: CountryRow[]): { id: CountryFilter; label: string; count: number }[] {
  return FILTER_LABELS.map(([id, label]) => ({
    id,
    label,
    count: rows.filter((r) => inFilter(r, id)).length,
  })).filter((f) => f.id === "all" || f.count > 0);
}

/** Lower case, no accents: "Curacao" finds Curaçao. */
export function foldName(text: string): string {
  return text
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .trim();
}

/** The rows to show. A search under "All recorded" looks at every country, so
 *  one not recorded yet is found and says so instead of seeming to be absent.
 *  Two letters match a code first ("us" is the United States, then Cyprus). */
export function visibleCountries(rows: CountryRow[], filter: CountryFilter, query: string): CountryRow[] {
  const q = foldName(query);
  if (!q) return rows.filter((r) => inFilter(r, filter));
  const pool = filter === "all" ? rows : rows.filter((r) => inFilter(r, filter));
  const isCode = (r: CountryRow) => r.code.toLowerCase() === q;
  return pool
    .filter((r) => isCode(r) || foldName(r.name).includes(q))
    .sort((a, b) => Number(isCode(b)) - Number(isCode(a)));
}

/** "21 Oct 2026", "Draft" for a row not checked by hand, nothing when the
 *  country is not recorded. */
export function checkedLabel(row: CountryRow): string {
  if (!row.recorded) return "";
  return row.last_checked ? readableDate(row.last_checked) : "Draft";
}

export function changeNote(row: CountryRow): string | null {
  return row.next_change ? `A change is announced for ${readableDate(row.next_change)}.` : null;
}

export function countryPath(slug: string): string {
  return `${KNOWABILITY_PATH}/${slug}`;
}

/** What follows `/knowability/` in an address, or null on the list. */
export function countryKey(path: string): string | null {
  const rest = path.slice(KNOWABILITY_PATH.length).replace(/^\/+|\/+$/g, "");
  if (!rest) return null;
  try {
    return decodeURIComponent(rest);
  } catch {
    return rest;
  }
}

/** The words Stephen chose for the link to the form (23 Dec 2026). */
export const SUBMIT_DETAILS = "Know more? Submit details to help us keep OpenCheck up to date";

/** The GitHub issue form, `.github/ISSUE_TEMPLATE/country-details.yml`, with
 *  the country filled in when the reader comes from its page. */
export function submitDetailsUrl(name?: string): string {
  const params = new URLSearchParams({ template: "country-details.yml" });
  if (name) {
    params.set("title", `Country details: ${name}`);
    params.set("country", name);
  }
  return `https://github.com/StephenAbbott/opencheck/issues/new?${params.toString()}`;
}
