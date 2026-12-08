/**
 * Production locations on Open Supply Hub, from GLEIF's OS ID to LEI file
 * (the Open Supply Hub ticket, 8 Dec 2026). The values layer for
 * `components/cdd/ProductionLocationsCard.tsx`.
 *
 * Context only: a "parent" link says Open Supply Hub names the company as
 * the location's parent company — never that it owns or runs it. The words
 * mirror `backend/opencheck/production_locations.py` and are parsed by
 * `backend/tests/test_production_locations.py`.
 */
import type { ProductionLocation, ProductionLocationsPayload } from "./api";
import { readableDate } from "./readableDate";

export const HEADING = "Production locations (Open Supply Hub)";
export const NOTE =
  "Open Supply Hub and GLEIF link these locations to the LEI. A parent " +
  "company link names this company as the location's parent on Open Supply " +
  "Hub; it is not a statement of ownership. The locations' names, addresses " +
  "and sectors are on Open Supply Hub.";
export const ATTRIBUTION = "OS ID to LEI mapping by GLEIF and Open Supply Hub";
export const LEVEL_WORDS: Record<ProductionLocation["level"], string> = {
  site: "the location's own legal entity",
  parent: "named as the location's parent company",
};

/** Short labels for the list's level chip. */
export const LEVEL_LABEL: Record<ProductionLocation["level"], string> = {
  site: "Own location",
  parent: "Parent company link",
};

/** How many OS IDs show before "Show all". */
export const COLLAPSED_ROWS = 20;

export interface ProductionLocationsView {
  summary: string;
  asOf: string | null;
  sourceUrl: string;
  groups: { level: ProductionLocation["level"]; label: string; words: string; locations: ProductionLocation[] }[];
  total: number;
}

function plural(n: number, word: string): string {
  return `${n.toLocaleString("en-GB")} ${word}${n === 1 ? "" : "s"}`;
}

/** The fallback sentence, for a payload recorded without `summary`. */
export function summaryLine(p: ProductionLocationsPayload): string {
  const head = `Open Supply Hub links ${plural(p.total, "production location")} to this LEI`;
  if (p.site && p.parent) {
    return `${head}: ${p.site.toLocaleString("en-GB")} as ${LEVEL_WORDS.site}, ${p.parent.toLocaleString("en-GB")} where the company is named as the parent company.`;
  }
  if (p.parent) return `${head}, naming the company as the parent company of ${p.total === 1 ? "it" : "each"}.`;
  return `${head}, as ${LEVEL_WORDS.site}.`;
}

/** The card's view, or null — no payload or no location says nothing. */
export function productionLocationsView(
  p: ProductionLocationsPayload | null | undefined,
): ProductionLocationsView | null {
  if (!p || !Array.isArray(p.locations) || p.locations.length === 0) return null;
  const levels: ProductionLocation["level"][] = ["site", "parent"];
  const groups = levels
    .map((level) => ({
      level,
      label: LEVEL_LABEL[level],
      words: LEVEL_WORDS[level],
      locations: p.locations.filter((l) => l.level === level),
    }))
    .filter((g) => g.locations.length > 0);
  return {
    summary: p.summary || summaryLine(p),
    asOf: p.as_of ? `File of ${readableDate(p.as_of)}` : null,
    sourceUrl: p.source_url,
    groups,
    total: p.locations.length,
  };
}

/** The first `rows` locations across the groups, keeping group order. */
export function visibleGroups(
  view: ProductionLocationsView,
  open: boolean,
): ProductionLocationsView["groups"] {
  if (open) return view.groups;
  let left = COLLAPSED_ROWS;
  const out: ProductionLocationsView["groups"] = [];
  for (const g of view.groups) {
    if (left <= 0) break;
    out.push({ ...g, locations: g.locations.slice(0, left) });
    left -= g.locations.length;
  }
  return out;
}

export function hiddenCount(view: ProductionLocationsView): number {
  return Math.max(view.total - COLLAPSED_ROWS, 0);
}

export function toggleLabel(open: boolean, view: ProductionLocationsView): string {
  return open ? "Show fewer" : `Show all ${view.total.toLocaleString("en-GB")} locations`;
}
