import type { ReactNode } from "react";

import {
  cellsOfRow,
  citedHost,
  moreOwnersLabel,
  openedCells,
  type OwnerComparison,
  type TableRow,
} from "../../lib/ownerComparison";
import { readableDate } from "../../lib/readableDate";
import { Button, Icon } from "../ui";

export type OpenedPairs = [string, string][] | null;

/**
 * A source's name, going down to that source's own card. Plain text when the
 * report has no card for it (a source left out of a saved copy, say): a link
 * that does nothing is worse than none.
 */
export function SourceLink({
  id,
  children,
  hasCard,
  onShowSource,
  className = "",
}: {
  id: string;
  children: ReactNode;
  hasCard: (id: string) => boolean;
  onShowSource?: (id: string) => void;
  className?: string;
}) {
  if (!onShowSource || !hasCard(id)) return <span className={className}>{children}</span>;
  return (
    <a
      href={`#source-${id}`}
      onClick={(e) => {
        e.preventDefault();
        onShowSource(id);
      }}
      className={`text-oo-blue underline underline-offset-2 hover:no-underline ${className}`.trim()}
    >
      {children}
      <span className="sr-only"> (goes to what this source said)</span>
      <Icon name="chevronDown" size={12} className="ml-0.5 inline-block align-[-2px]" />
    </a>
  );
}

/**
 * One row per owner, one column per source (the side-by-side ticket, option A,
 * Stephen, 23 Dec 2026). Two figures that differ are marked and neither is
 * chosen; a press on any figure opens the record behind it.
 */
export function OwnerComparisonTable({
  comparison,
  rows,
  more,
  swatches,
  moreOpen,
  onMore,
  opened,
  onOpen,
  renderOwner,
  hasCard,
  onShowSource,
}: {
  comparison: OwnerComparison;
  rows: TableRow[];
  more: TableRow[];
  swatches: boolean;
  moreOpen: boolean;
  onMore: () => void;
  opened: OpenedPairs;
  onOpen: (pairs: OpenedPairs) => void;
  renderOwner: (row: TableRow, swatch: boolean) => ReactNode;
  hasCard: (id: string) => boolean;
  onShowSource?: (id: string) => void;
}) {
  // One extra owner is shown, not folded: the control would take its place.
  const fold = more.length + comparison.more_rows > 1;
  const shown = fold && !moreOpen ? rows : [...rows, ...more];
  const label = moreOwnersLabel(comparison, more);
  const short = new Map(comparison.columns.map((c) => [c.id, c.short]));

  return (
    <div className="flex flex-col gap-2" data-testid="owner-comparison">
      {/* Three sources and a long name do not fit a small phone: the table
          scrolls inside its own box, never the page. */}
      <div className="overflow-x-auto">
        <table className="w-full border-collapse text-left">
          <caption className="sr-only">What each source says about the owners</caption>
          <thead>
            <tr className="align-bottom text-oo-meta text-oo-muted">
              <th scope="col" className="pb-1.5 pr-2 font-normal">
                Owner
              </th>
              {comparison.columns.map((c) => (
                <th key={c.id} scope="col" className="w-[6.25rem] pb-1.5 pl-2 text-right font-normal sm:w-[8rem]">
                  <SourceLink id={c.id} hasCard={hasCard} onShowSource={onShowSource} className="font-semibold">
                    {c.short}
                  </SourceLink>
                  <span className="block">{c.dated}</span>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.map((r) => (
              <tr key={r.key} className="align-top">
                <th scope="row" className="py-1 pr-2 font-normal">
                  {renderOwner(r, swatches)}
                </th>
                {r.cells.map((c) => (
                  <td key={c.sourceId} className="py-1 pl-2 text-right text-oo-small tabular-nums">
                    {c.named && r.row ? (
                      <a
                        href="#owner-records"
                        role="button"
                        aria-expanded={Boolean(opened?.some(([key, s]) => key === r.row?.key && s === c.sourceId))}
                        aria-label={`${r.label}, ${short.get(c.sourceId)}: ${c.text}${c.differs ? ", figures differ" : ""}. Show the record`}
                        onClick={(e) => {
                          e.preventDefault();
                          onOpen(r.row ? cellsOfRow(r.row) : null);
                        }}
                        className={
                          c.differs
                            ? "-mr-1 rounded bg-oo-warn-bg px-1 font-semibold text-oo-warn-text underline decoration-dotted underline-offset-4"
                            : "font-semibold text-oo-ink underline-offset-4 hover:underline"
                        }
                      >
                        {c.text}
                      </a>
                    ) : (
                      <span className={r.row ? "text-oo-meta text-oo-muted" : "font-semibold"}>{c.text}</span>
                    )}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {fold && (
        <Button variant="ghost" size="sm" aria-expanded={moreOpen} onClick={onMore} className="self-start !px-0 text-left font-semibold sm:ml-[22px]">
          {moreOpen ? "Show fewer owners" : label}
          <Icon name="chevronDown" size={14} className={`shrink-0 ${moreOpen ? "rotate-180" : ""}`} />
        </Button>
      )}
      {fold && moreOpen && comparison.more_rows > 0 && (
        <p className="text-oo-meta text-oo-muted">
          {comparison.more_rows} smaller {comparison.more_rows === 1 ? "owner is" : "owners are"} not listed here.
        </p>
      )}
      {comparison.difference && (
        <p className="flex items-start gap-2 text-oo-small text-oo-ink">
          <Icon name="warning" size={15} className="mt-0.5 shrink-0 text-oo-warn-text" />
          <span>
            {comparison.difference.text}{" "}
            <a
              href="#owner-records"
              role="button"
              aria-expanded={opened !== null}
              onClick={(e) => {
                e.preventDefault();
                onOpen(comparison.difference?.cells ?? null);
              }}
              className="font-semibold text-oo-blue underline underline-offset-2 hover:no-underline"
            >
              Compare them
            </a>
          </span>
        </p>
      )}
      {opened && (
        <OwnerRecords
          comparison={comparison}
          pairs={opened}
          onClose={() => onOpen(null)}
          hasCard={hasCard}
          onShowSource={onShowSource}
        />
      )}
    </div>
  );
}

/** The records behind the pressed figures: each source's claim in words, its
 *  dates, what it cites, and the BODS statement it became. */
function OwnerRecords({
  comparison,
  pairs,
  onClose,
  hasCard,
  onShowSource,
}: {
  comparison: OwnerComparison;
  pairs: [string, string][];
  onClose: () => void;
  hasCard: (id: string) => boolean;
  onShowSource?: (id: string) => void;
}) {
  const cells = openedCells(comparison, pairs);
  if (cells.length === 0) return null;
  const rows = [...new Set(cells.map((c) => c.row))];
  const differs = rows.some((r) => r.differs);
  const byName = rows.some((r) => r.matched_by === "name");
  const byState = rows.some((r) => r.matched_by === "state");
  const heading = rows.length === 1 ? `${rows[0].label}: ${cells.map((c) => c.cell.text).join(" and ")}` : "What each source says";
  return (
    <section
      id="owner-records"
      aria-label={heading}
      className={`flex flex-col gap-3 rounded-oo border px-3.5 py-3 ${differs ? "border-oo-warn-border" : "border-oo-rule"}`}
    >
      <div className="flex items-start justify-between gap-2">
        <h3 className="text-oo-small font-semibold text-oo-ink">{heading}</h3>
        <Button variant="ghost" size="sm" aria-label="Close the records" onClick={onClose} className="-mr-2 -mt-1.5 !px-2">
          <Icon name="close" size={15} />
        </Button>
      </div>
      <div className={`grid gap-4 ${cells.length > 1 ? "sm:grid-cols-2" : ""}`}>
        {cells.map(({ column, cell, row }) => (
          <div key={`${row.key}:${column.id}`} className="flex min-w-0 flex-col gap-1.5 text-oo-meta">
            <p>
              <SourceLink id={column.id} hasCard={hasCard} onShowSource={onShowSource} className="font-semibold">
                {column.short}
              </SourceLink>
            </p>
            <p className="text-oo-small font-semibold text-oo-ink">{cell.sentence}</p>
            <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 text-oo-ink">
              <dt className="text-oo-muted">Holding</dt>
              <dd>{cell.since ? `since ${readableDate(cell.since)}` : "no date given"}</dd>
              {cell.record_date && (
                <>
                  <dt className="text-oo-muted">Statement dated</dt>
                  <dd>{readableDate(cell.record_date)}</dd>
                </>
              )}
              {(cell.cites ?? []).length > 0 && (
                <>
                  <dt className="text-oo-muted">It cites</dt>
                  <dd className="flex flex-col">
                    {(cell.cites ?? []).map((url) => (
                      <a key={url} href={url} target="_blank" rel="noopener noreferrer" className="break-words text-oo-blue underline underline-offset-2">
                        {citedHost(url)}
                        <span className="sr-only"> (opens in new tab)</span>
                      </a>
                    ))}
                  </dd>
                </>
              )}
            </dl>
            {(cell.statement_ids ?? [])
              .filter((id) => comparison.statements[id])
              .map((id) => (
                <details key={id}>
                  <summary className="cursor-pointer font-semibold text-oo-blue">BODS statement</summary>
                  <pre className="mt-1 max-h-64 overflow-auto rounded-oo border border-oo-rule bg-oo-bg p-2 font-mono text-oo-meta">
                    {JSON.stringify(comparison.statements[id], null, 2)}
                  </pre>
                </details>
              ))}
          </div>
        ))}
      </div>
      {(differs || byName || byState) && cells.length > 1 && (
        <p className="border-t border-oo-rule pt-2 text-oo-meta text-oo-muted">
          {[
            differs && comparison.why,
            byName && "Matched by name: the records share no identifier.",
            byState && "Matched as bodies of one state.",
          ]
            .filter(Boolean)
            .join(" ")}
        </p>
      )}
    </section>
  );
}
