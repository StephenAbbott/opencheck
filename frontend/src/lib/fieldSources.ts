/**
 * The values layer for the Sources page's "By country" view: which source
 * supplies which field, per jurisdiction (the field-sources ticket).
 *
 * The table itself is the server's (`GET /field-sources`, derived from the
 * adapter registry); this file only orders the picker and words each
 * source's terms. The notes mirror `_cell` in
 * `backend/opencheck/field_sources.py`, which writes the same words on
 * `docs/sources-by-country.md`; `test_field_sources.py` parses this file.
 */

import type { FieldSource } from "./api";

/** The code the view opens on. */
export const DEFAULT_PLACE = "GB";

/** The place the view opens on: `?country=` when a link names one (the
 *  FullCheck "Beneficial ownership registers along the path" panel links here
 *  with the subject's country), else `DEFAULT_PLACE`. Whether the table holds
 *  the code is checked once the list of covered codes has loaded. */
export function initialPlace(search: string): string {
  const raw = new URLSearchParams(search).get("country");
  const code = (raw ?? "").trim().toUpperCase();
  return /^[A-Z]{2}(-[A-Z0-9]{1,3})?$/.test(code) ? code : DEFAULT_PLACE;
}

/** What an empty cell says: absence in the same voice as presence. */
export const NO_SOURCE = "No OpenCheck source";

/** The note for each commercial-use answer. */
export const COMMERCIAL_USE_NOTES: Record<FieldSource["commercial_use"], string | null> = {
  yes: null,
  no: "non-commercial",
  conditional: "commercial use on conditions",
};

export const SHARE_ALIKE_NOTE = "share-alike";
export const API_KEY_NOTE = "needs an API key";
export const REPUBLISHES_NOTE = "republishes registers";

export interface PlaceOption {
  code: string;
  label: string;
}

/** Countries first, each followed by its states, ordered by name. */
export function placeOptions(codes: string[], names: Record<string, string>): PlaceOption[] {
  const label = (code: string) => names[code] ?? code;
  const countries = codes.filter((c) => !c.includes("-"));
  const subdivisions = codes.filter((c) => c.includes("-"));
  const out: PlaceOption[] = [];
  const byName = (a: string, b: string) => label(a).localeCompare(label(b));
  for (const country of [...countries].sort(byName)) {
    out.push({ code: country, label: `${label(country)} (${country})` });
    for (const sub of subdivisions.filter((s) => s.startsWith(`${country}-`)).sort(byName)) {
      // "New York, United States" → "New York": the country is the line above.
      const subName = label(sub).split(", ")[0];
      out.push({ code: sub, label: ` ${subName} (${sub})` });
    }
  }
  // A state whose country has no table of its own still appears.
  for (const sub of subdivisions.sort(byName)) {
    if (!out.some((o) => o.code === sub)) out.push({ code: sub, label: `${label(sub)} (${sub})` });
  }
  return out;
}

/** The notes after a source's licence, in the generated page's order. */
export function sourceNotes(s: FieldSource): string[] {
  const notes: string[] = [];
  const commercial = COMMERCIAL_USE_NOTES[s.commercial_use];
  if (commercial) notes.push(commercial);
  if (s.share_alike) notes.push(SHARE_ALIKE_NOTE);
  if (s.requires_api_key) notes.push(API_KEY_NOTE);
  if (s.derived_from.length > 0) notes.push(REPUBLISHES_NOTE);
  return notes;
}

/** True when a licence note should read as a condition (the export panel's
 *  rule: a licence condition is `warn`, never `risk`). */
export function hasLicenceCondition(s: FieldSource): boolean {
  return s.commercial_use !== "yes" || s.share_alike;
}
