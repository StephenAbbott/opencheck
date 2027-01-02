/**
 * What each source says about the owners, side by side — the `comparison`
 * part of the `ownership_answer` event (backend `opencheck/owner_comparison.py`).
 *
 * Every word, figure and judgement here is the backend's: which figures
 * differ, which rows are one owner, and what a source that names nobody said.
 * This module only puts the table's rows beside the bar's, so an owner wears
 * one colour in both.
 */

import { countryName, sanctionedIds, type AnswerRow } from "./ownershipAnswer";
import type { RiskSignal } from "./api";

export interface ComparisonColumn {
  id: string;
  label: string;
  /** The name a column heading has room for. */
  short: string;
  official: boolean;
  dated: string;
}

export interface ComparisonCell {
  source_id: string;
  named: boolean;
  /** "31.9%", "20% of votes", "not named", "named higher up the chain". */
  text: string;
  /** The rest only on a cell whose source names the owner. */
  name?: string;
  sentence?: string;
  since?: string | null;
  record_date?: string | null;
  statement_ids?: string[];
  cites?: string[];
}

export interface ComparisonRow {
  key: string;
  party: string | null;
  kind: string;
  label: string;
  country: string | null;
  nominee: string | null;
  /** How two sources' records were read as one owner, when no identifier did it. */
  matched_by: "name" | "state" | null;
  /** A source gives it 25% or more: never folded away. Absent from a report
   *  saved before 1 Jan 2027. */
  large?: boolean;
  differs: boolean;
  ids: string[];
  cells: ComparisonCell[];
}

export interface OwnerComparison {
  columns: ComparisonColumn[];
  rows: ComparisonRow[];
  more_rows: number;
  /** Sources that are not columns: they name nobody, or copy one that is. */
  others: { source_id: string; label: string; text: string }[];
  summary: string | null;
  difference: { text: string; cells: [string, string][] } | null;
  why: string | null;
  /** The BODS statements behind the cells, by `statementId`. */
  statements: Record<string, unknown>;
}

export interface TableRow extends Omit<AnswerRow, "text" | "width"> {
  /** The comparison's row, or null for a part of the bar only its own source has. */
  row: ComparisonRow | null;
  cells: { sourceId: string; text: string; named: boolean; differs: boolean }[];
}

/** The table's rows: the bar's, in the bar's order, then owners only another
 *  source names. One of those with 25% or more goes in the first rows, after
 *  the bar's own holders. */
export function tableRows(
  comparison: OwnerComparison,
  bar: readonly AnswerRow[],
  signals: readonly RiskSignal[],
): { rows: TableRow[]; more: TableRow[] } {
  const flagged = sanctionedIds(signals);
  const left = new Map(comparison.rows.map((r) => [r.key, r]));
  const cellsOf = (row: ComparisonRow) =>
    row.cells.map((c) => ({ sourceId: c.source_id, text: c.text, named: c.named, differs: row.differs && c.named }));
  const rows = bar.map((b): TableRow => {
    const key = b.key.startsWith("holder:") ? b.key.slice("holder:".length) : `unnamed:${b.label}`;
    const row = left.get(key) ?? null;
    if (row) left.delete(key);
    return {
      ...b,
      row,
      cells: row
        ? cellsOf(row)
        : comparison.columns.map((c, i) => ({ sourceId: c.id, text: i === 0 ? b.text : "", named: false, differs: false })),
    };
  });
  const others = [...left.values()].map(
    (row): TableRow => ({
      key: row.key,
      label: row.label,
      fill: "",
      country: countryName(row.country),
      detail: row.nominee ?? "",
      sanctioned: row.ids.some((id) => flagged.has(id)),
      holder: row.kind !== "unnamed",
      row,
      cells: cellsOf(row),
    }),
  );
  const large = others.filter((r) => r.row?.large);
  const end = rows.reduce((at, r, i) => (r.holder ? i + 1 : at), 0);
  return {
    rows: [...rows.slice(0, end), ...large, ...rows.slice(end)],
    more: others.filter((r) => !r.row?.large),
  };
}

/** "3 more owners named only by Wikidata", or "3 more owners" when more than
 *  one source names them. */
export function moreOwnersLabel(comparison: OwnerComparison, more: readonly TableRow[]): string {
  const n = more.length + comparison.more_rows;
  const by = new Set(more.flatMap((r) => r.cells.filter((c) => c.named).map((c) => c.sourceId)));
  const only = by.size === 1 ? comparison.columns.find((c) => by.has(c.id)) : undefined;
  return `${n} more ${n === 1 ? "owner" : "owners"}${only ? ` named only by ${only.short}` : ""}`;
}

export interface OpenedCell {
  column: ComparisonColumn;
  cell: ComparisonCell;
  row: ComparisonRow;
}

/** The cells a press opens, in column order. */
export function openedCells(comparison: OwnerComparison, pairs: readonly (readonly [string, string])[]): OpenedCell[] {
  return pairs.flatMap(([key, sourceId]) => {
    const row = comparison.rows.find((r) => r.key === key);
    const cell = row?.cells.find((c) => c.source_id === sourceId && c.named);
    const column = comparison.columns.find((c) => c.id === sourceId);
    return row && cell && column ? [{ row, cell, column }] : [];
  });
}

/** Every source's cell of one owner. */
export function cellsOfRow(row: ComparisonRow): [string, string][] {
  return row.cells.filter((c) => c.named).map((c) => [row.key, c.source_id]);
}

/** "annualreport2025.volkswagen-group.com" for a cited document. */
export function citedHost(url: string): string {
  try {
    return new URL(url).hostname.replace(/^www\./, "");
  } catch {
    return url;
  }
}
