/**
 * A sanctions listing's dates as rows: first listed, last changed, how many
 * listings. The backend writes them as sentences at the end of the signal's
 * summary (`sanction_dates.dates_summary`) and as `designation_dates` /
 * `undated_listings` in its evidence. The rows are read from the evidence, and
 * a sentence leaves the text only when it is word for word what a row says, so
 * a change of wording in the backend shows the sentence and loses nothing.
 */

import type { RiskSignal } from "./api";
import { humanDate } from "./identityVerification";

export interface ListingRow {
  label: string;
  value: string;
}

interface Listing {
  authority?: string;
  listing_date?: string;
  start_date?: string;
  modified_at?: string;
}

function listings(value: unknown): Listing[] {
  return Array.isArray(value) ? value.filter((x): x is Listing => Boolean(x) && typeof x === "object") : [];
}

type DateKey = "listing_date" | "start_date" | "modified_at";

function edge(rows: Listing[], key: DateKey, last = false): Listing | null {
  let best: Listing | null = null;
  for (const row of rows) {
    const at = row[key];
    if (!at) continue;
    const held = best?.[key];
    if (!held || (last ? at > held : at < held)) best = row;
  }
  return best;
}

function countSentence(dated: number, undated: number): string {
  if (undated === 0) return dated > 1 ? `Dates for all ${dated} listings are in the evidence.` : "";
  const total = dated + undated;
  const rest = undated === 1 ? "1 carries" : `${undated} carry`;
  if (dated === 0) {
    return undated === 1
      ? "Its one listing carries no date at the source."
      : `None of its ${undated} listings carries a date at the source.`;
  }
  return dated === 1
    ? `1 of ${total} listings is dated, and its dates are in the evidence; ${rest} no date at the source.`
    : `${dated} of ${total} listings are dated, and their dates are in the evidence; ${rest} no date at the source.`;
}

export function sanctionListing(signal: RiskSignal): { text: string; rows: ListingRow[] } {
  const e = (signal.evidence ?? {}) as Record<string, unknown>;
  const dated = listings(e.designation_dates);
  const undated = listings(e.undated_listings);
  const total = dated.length + undated.length;
  if (total === 0) return { text: signal.summary, rows: [] };

  let text = signal.summary;
  const rows: ListingRow[] = [];
  const take = (sentence: string) => {
    if (sentence) text = text.replace(` ${sentence}`, "");
  };
  const add = (label: string, row: Listing | null, key: DateKey, words: string) => {
    const at = row?.[key];
    if (!row || !at) return;
    const day = humanDate(at);
    rows.push({ label, value: row.authority ? `${day} (${row.authority})` : day });
    take(`${words} ${day}${row.authority ? ` (${row.authority})` : ""}.`);
  };
  const first = edge(dated, "listing_date");
  if (first) add("First listed", first, "listing_date", "First listed on");
  else add("In effect since", edge(dated, "start_date"), "start_date", "In effect since");
  add("Last changed", edge(dated, "modified_at", true), "modified_at", "The source last changed its record on");
  rows.push({
    label: "Listings",
    value: undated.length === 0 ? String(total) : dated.length === 0 ? `${total}, none with a date` : `${total}, of which ${dated.length} ${dated.length === 1 ? "has" : "have"} a date`,
  });
  take(countSentence(dated.length, undated.length));
  return { text, rows };
}
