/**
 * NRGI National Oil Company Database (`nrgi_noc`) — national oil companies'
 * finances, production and transfers to government, from the Natural
 * Resource Governance Institute. The values behind its card and tile.
 *
 * Rules the card leans on, kept here where they can be tested:
 *
 * - **No ownership.** NRGI lists a company because it is a national oil
 *   company and publishes no state share or owner. Nothing here says "owned"
 *   or "state-owned".
 * - **The figures are NRGI's.** USD amounts are mostly NRGI's conversion of
 *   the reporting currency at World Bank exchange rates, and some are NRGI's
 *   own derivations, so they can differ from the company's accounts. They
 *   are shown as published, never summed or compared with EITI or ESTMA.
 * - **Every figure's source is said.** Where the company's reports and the
 *   country's EITI report (or Ghana's PIAC) disagree, the builder takes the
 *   company's; a figure from another source than the year's carries its name.
 * - **A blank is not zero.** An indicator NRGI left empty is not shown.
 * - **The LEI is a reviewed name match**; NRGI's file carries no identifier.
 */

export type NrgiFigureKey =
  | "total_revenue"
  | "net_income"
  | "transfers_total"
  | "royalties"
  | "income_tax"
  | "dividends"
  | "bonus_payments"
  | "profit_petroleum"
  | "other_transfers"
  | "transfers_share_of_revenue"
  | "total_assets"
  | "total_liabilities"
  | "production_boe_d"
  | "reserves_boe"
  | "employees";

export type NrgiAnswerKey = "audited" | "ifrs" | "qualified_opinion" | "shares_traded";

export interface NrgiYear {
  year: string;
  figures: Partial<Record<NrgiFigureKey, number>>;
  answers: Partial<Record<NrgiAnswerKey, boolean>>;
  data_source: string | null;
  /** Figures taken from a source other than `data_source`, by key. */
  figure_sources?: Partial<Record<NrgiFigureKey, string>>;
  converted: boolean;
  documents: string[];
}

export interface NrgiCompany {
  name: string;
  nrgi_id: string;
  country: string;
  country_iso3: string;
  region: string;
  production_level: string;
  production_group: string;
  years: NrgiYear[];
  match: { method: string; basis: string; gleif_name: string; note: string };
}

export interface NrgiNocBundle {
  lei: string;
  gleif_legal_name: string;
  companies: NrgiCompany[];
  latest_year: string | null;
  edition?: string | null;
  homepage?: string;
  terms_url?: string;
  licence_url?: string;
  citation?: string;
  not_for_investment?: string;
}

/** The transfers to government NRGI breaks out, in its words. */
export const TRANSFER_LABELS: [NrgiFigureKey, string][] = [
  ["royalties", "Royalties"],
  ["income_tax", "Income tax"],
  ["dividends", "Dividends"],
  ["bonus_payments", "Bonus payments"],
  ["profit_petroleum", "Profit petroleum"],
  ["other_transfers", "Other transfers"],
];

/** NRGI's reporting questions, phrased as statements: [yes, no]. */
export const ANSWER_WORDS: Record<NrgiAnswerKey, [string, string]> = {
  audited: ["Audited by an independent external auditor", "Not audited by an independent external auditor"],
  ifrs: ["Presented under IFRS", "Not presented under IFRS"],
  qualified_opinion: ["Auditor's opinion qualified", "Auditor's opinion not qualified"],
  shares_traded: ["Some shares publicly traded", "No shares publicly traded"],
};

/** Where NRGI took a year's figures from, in words. */
export function dataSourceWords(source: string | null): string | null {
  if (source === "Company Reporting") return "the company's own reports";
  if (source === "EITI") return "the country's EITI report";
  if (source === "PIAC") return "Ghana's Public Interest and Accountability Committee (PIAC)";
  return null;
}

/** A figure's own source, in short, when it is not the year's — else null. */
export function figureSourceLabel(y: NrgiYear, key: NrgiFigureKey): string | null {
  const source = y.figure_sources?.[key];
  if (!source) return null;
  return source === "Company Reporting" ? "company report" : source;
}

/** US dollars from a figure in USD million — `US$42.9bn`, `US$312.4m`. */
export function formatUsdMillion(v: number): string {
  const a = Math.abs(v);
  const sign = v < 0 ? "−" : "";
  if (a >= 1000) return `${sign}US$${(a / 1000).toFixed(1)}bn`;
  if (a >= 1) return `${sign}US$${a.toFixed(1)}m`;
  return `${sign}US$${Math.round(a * 1000).toLocaleString("en-GB")}k`;
}

/** A large count, compact — `1.94m`, `5.57bn`, `25,155`. */
export function formatCount(v: number): string {
  const a = Math.abs(v);
  const sign = v < 0 ? "−" : "";
  if (a >= 1e9) return `${sign}${(a / 1e9).toFixed(2)}bn`;
  if (a >= 1e6) return `${sign}${(a / 1e6).toFixed(2)}m`;
  return `${sign}${Math.round(a).toLocaleString("en-GB")}`;
}

/** `2012–2024`, or one year. */
export function yearSpan(years: NrgiYear[]): string {
  const ys = [...new Set(years.map((y) => y.year))].sort();
  if (ys.length === 0) return "";
  return ys.length === 1 ? ys[0] : `${ys[0]}–${ys[ys.length - 1]}`;
}

/** The summary tile: the latest year's transfers to government, else its
 *  revenue, else the years NRGI covers. */
export function nrgiTile(bundle: NrgiNocBundle): { stat: string; unit: string; sub: string } {
  const company = bundle.companies[0];
  const latest = company?.years[0];
  if (!company || !latest) return { stat: "—", unit: "NRGI figures", sub: "" };
  const f = latest.figures;
  if (f.transfers_total !== undefined) {
    return { stat: formatUsdMillion(f.transfers_total), unit: "to government", sub: `${latest.year} · as NRGI publishes it` };
  }
  if (f.total_revenue !== undefined) {
    return { stat: formatUsdMillion(f.total_revenue), unit: "revenue", sub: `${latest.year} · as NRGI publishes it` };
  }
  return { stat: yearSpan(company.years), unit: "years in NRGI's database", sub: "" };
}

/**
 * Said once above the ESG tiles when NRGI's card sits beside an EITI or
 * ESTMA card: three accounts of payments to governments that overlap in
 * subject, not in figures. Null when NRGI's is the only one.
 */
export function nrgiAndOtherPaymentsNote(sourceIds: readonly string[]): string | null {
  const ids = new Set(sourceIds);
  if (!ids.has("nrgi_noc")) return null;
  const others = ["eiti", "eiti_zambia", "estma"].filter((id) => ids.has(id));
  if (others.length === 0) return null;
  return (
    "NRGI's National Oil Company Database also states this company's transfers to government. " +
    "NRGI's figures are its own compilation, mostly converted to US dollars, from the company's " +
    "reports or the country's EITI report, so they are not added to or compared line by line with " +
    "the other payment figures here."
  );
}
