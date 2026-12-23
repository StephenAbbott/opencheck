/**
 * RowList — the list that stays on the row (Phase 129).
 *
 * Most sources answer with a fact about the subject, and the finding sentence
 * is the whole answer; their records belong behind the `Data` disclosure. A
 * few answer with a *list* — TED's award notices, the OpenAleph collections a
 * name appears in — and for those the list **is** the finding. Putting it in
 * the drawer hides the answer behind a click and leaves the row saying only
 * that there is one.
 *
 * So: title on the left, its own metadata on the right, thin rules between,
 * a few rows and then a count. Deliberately not a table — these are not
 * columns of comparable values, and a table header over two cells is chrome
 * that says nothing.
 *
 * The cap is the point. An unbounded list on a row buries every source below
 * it, which is what a person-heavy graph did to the OpenAleph card before the
 * preview cap existed.
 *
 * There is no `footnote` prop, on purpose. It was the paragraph under every
 * list; what a list covers and leaves out is a `NoteRow` beside it, which
 * opens in the card's note. A limit the finding needs goes in
 * `lib/sourceNotes.ts`.
 */

import type { ReactNode } from "react";
import { ActionChip } from "./ActionChip";

export interface RowListItem {
  key: string;
  /** The thing itself — usually a link to the record. */
  title: ReactNode;
  /** What it is: a date, a buyer, a count. Right-aligned, never wrapped
   *  below the title on wide viewports, so the column scans. */
  meta?: ReactNode;
}

export function RowList({
  items,
  total,
  expanded,
  onToggle,
  controls,
  moreLabel,
}: {
  items: RowListItem[];
  /** How many there are in all — the "+N more" is computed from this, so a
   *  caller that shows everything cannot accidentally offer to show more. */
  total: number;
  expanded: boolean;
  onToggle: () => void;
  controls: string;
  /** Noun for the count: "notice", "collection". Pluralised here. */
  moreLabel: string;
}) {
  if (items.length === 0) return null;
  const hidden = Math.max(0, total - items.length);
  return (
    <div className="mt-3 border-t border-oo-rule pt-2.5">
      <ul id={controls} className="flex flex-col">
        {items.map((item) => (
          // Two columns on a wide viewport, stacked on a phone. The meta was
          // `shrink-0` at every width, which on a TED row — buyer, country,
          // value, date and a status chip — is far wider than a 375px screen:
          // it pushed itself off the right edge and crushed the title column
          // to about one word per line. A phone gets the title on its own
          // line and the metadata under it, which is the order they are read
          // in anyway. On a wide viewport the meta keeps its natural width but
          // never more than 55% of the row, and wraps inside it: an AusTender
          // or ΚΗΜΔΗΣ row's meta (authority, value, dates, procedure, id) is
          // wider than the card, and uncapped it crushed the title to one
          // word per line and drew over it (post-deploy check, 13 Nov 2026).
          <li
            key={item.key}
            className="flex flex-col gap-1 border-b border-oo-bg py-1.5 text-oo-small sm:flex-row sm:items-baseline sm:justify-between sm:gap-4"
          >
            <span className="min-w-0 sm:flex-1">{item.title}</span>
            {item.meta ? (
              <span className="min-w-0 text-oo-muted sm:max-w-[55%] sm:shrink-0">
                {item.meta}
              </span>
            ) : null}
          </li>
        ))}
      </ul>
      {(hidden > 0 || expanded) && (
        <div className="mt-2.5">
          <ActionChip onClick={onToggle} expanded={expanded} controls={controls}>
            {expanded
              ? "Show fewer"
              : `+${hidden} more ${moreLabel}${hidden === 1 ? "" : "s"}`}
          </ActionChip>
        </div>
      )}
    </div>
  );
}
