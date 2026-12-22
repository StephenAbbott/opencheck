/**
 * Links to country-by-country tax reports on Taxplorer (the Taxplorer
 * ticket, 22 Dec 2026). The values layer for
 * `components/cdd/TaxReportsCard.tsx`.
 *
 * Links only: Taxplorer's terms do not let its figures be copied here. The
 * match is OpenCheck's, on legal name and country, and the card says so. The
 * words mirror `backend/opencheck/tax_reports.py` and are parsed by
 * `backend/tests/test_tax_reports.py`.
 */
import type { TaxReport, TaxReportsPayload } from "./api";
import { readableDate } from "./readableDate";

export const HEADING = "Country-by-country tax reports (Taxplorer)";
export const MATCH_BASIS = "legal name and country";
export const NOTE =
  "Taxplorer publishes no LEI. OpenCheck matched the parent company's legal " +
  "name and country to this LEI record, so check that the page is about the " +
  "right group. The figures are on Taxplorer and are not copied here. A " +
  "parent company named there is not a statement of ownership.";
export const ATTRIBUTION = "Public country-by-country reports collected by Taxplorer";

export interface TaxReportsView {
  summary: string | null;
  matchedOn: string | null;
  basis: string;
  sourceUrl: string;
  reports: TaxReport[];
}

/** The link's text: what is behind it, and for which group. */
export function linkLabel(r: TaxReport): string {
  return `${r.group}: revenue, profit, tax and employees by country`;
}

/** The card's view, or null: no payload or no report says nothing. */
export function taxReportsView(p: TaxReportsPayload | null | undefined): TaxReportsView | null {
  if (!p || !Array.isArray(p.reports) || p.reports.length === 0) return null;
  return {
    summary: p.summary,
    matchedOn: p.matched_on ? `Matched ${readableDate(p.matched_on)}` : null,
    basis: p.match_basis || MATCH_BASIS,
    sourceUrl: p.source_url,
    reports: p.reports,
  };
}
