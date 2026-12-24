/**
 * BodsTree — the text equivalent of the ownership graph (Phase 124).
 *
 * The Cytoscape canvas in BODSGraph is `role="img"`: a screen-reader user
 * perceives only its accessible name, and nodes and edges are pointer-only.
 * This is the same structure as a WAI-ARIA `tree` whose rows are laid out as a
 * table (indented name + signals + interest + jurisdiction), keyboard-navigable
 * throughout, satisfying WCAG 2.1 SC 1.1.1 / 1.3.1 / 2.1.1 for every mount of
 * the graph. It shares `collapsed` and `selectedId` with the canvas, so
 * expanding or selecting in one is reflected in the other.
 *
 * **It is the only text equivalent.** Phase 124 retired
 * `BodsRelationshipTable`, which rendered the same GraphModel as a flat
 * relationship table from inside BODSGraph's own "View as table" toggle. With
 * the explorer's Split/Graph/Tree switch on top of that, one report could show
 * two different tables of the same statements side by side plus a children list
 * underneath. The tree won because it is navigable and it nests, which is the
 * shape of the data; the two things the table did better — risk-signal labels
 * per party, and naming parties with no reported relationships — moved here
 * rather than being dropped with it.
 */

import { useEffect, useRef, useState } from "react";
import type { TreeRow } from "../lib/bodsGraph";
import type { RiskSignal } from "../lib/api";
import { associateLabel } from "../lib/pepRelation";
import { RISK_PRESENTATION } from "./risk/RiskChip";
import { IdentityTick } from "./ui/IdentityTick";
import { IDENTITY_VERIFIED_LABEL } from "../lib/identityVerification";
import { interestCellText } from "../lib/relationshipStatus";

function typeLabel(recordType: string): string {
  return recordType === "person" || recordType === "personStatement" ? "Person" : "Entity";
}

/** Country code as text from the flag URL ("/flags/gb.svg" → "GB") — the tree
 *  row only carries the flag image URL (see flagUrl() in lib/bodsGraph.ts). */
function jurisdictionCode(flagUrl: string): string {
  const m = flagUrl.match(/\/([a-z0-9]{2,3})\.svg$/i);
  return m ? m[1].toUpperCase() : "";
}

/** Human label for a risk-signal code, falling back to the code de-underscored.
 *  Carried over from BodsRelationshipTable: the canvas draws 1–3 character
 *  badges ("RSC", "EU!"), which are unreadable as text, so the equivalent must
 *  spell the signal out. */
function signalLabel(signal: RiskSignal): string {
  const { code } = signal;
  return associateLabel([signal]) ?? RISK_PRESENTATION[code]?.label ?? code.replace(/_/g, " ");
}

/** For each row, the names between its card's party (the depth-0 row above
 *  it) and the row itself — the phone layout's "through A → B". A depth-0 or
 *  depth-1 row has none. Exported for the tests. */
export function treePaths(rows: TreeRow[]): string[][] {
  const stack: string[] = [];
  return rows.map((row) => {
    stack.length = row.depth;
    const path = stack.slice(1);
    stack.push(row.label);
    return path;
  });
}

export default function BodsTree({
  rows,
  selectedId,
  onSelect,
  onToggleCollapse,
  entityName,
  signalsByNode,
  ownershipByNode,
}: {
  rows: TreeRow[];
  selectedId: string | null;
  onSelect: (id: string) => void;
  onToggleCollapse: (id: string) => void;
  entityName?: string;
  /** Node id → signals scoped to that node (`buildSignalMap`, the same map the
   *  canvas badges read). Without it a row would say nothing about a party the
   *  graph has drawn a risk badge on — the equivalent would be incomplete. */
  signalsByNode?: Map<string, RiskSignal[]>;
  /** Phase 339 (FullCheck only): node id → its integrated ownership of the
   *  subject in words, per source. Context, never a signal. */
  ownershipByNode?: Map<string, string>;
}) {
  const [active, setActive] = useState(0);
  const rowEls = useRef<(HTMLDivElement | null)[]>([]);
  const wantFocus = useRef(false);

  // Keep `active` in range as the visible rows change (expand/collapse).
  useEffect(() => {
    if (active > rows.length - 1) setActive(Math.max(0, rows.length - 1));
  }, [rows.length, active]);

  // Reflect an external selection (e.g. a graph node click): move the active
  // row to the first occurrence of that node and scroll it into view.
  useEffect(() => {
    if (!selectedId) return;
    const idx = rows.findIndex((r) => r.id === selectedId);
    if (idx >= 0) setActive(idx);
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedId]);

  // Move focus / scroll the active row into view after it changes.
  useEffect(() => {
    const el = rowEls.current[active];
    if (!el) return;
    if (wantFocus.current) { el.focus(); wantFocus.current = false; }
    else el.scrollIntoView({ block: "nearest" });
  }, [active, rows]);

  function moveTo(idx: number) {
    wantFocus.current = true;
    setActive(Math.max(0, Math.min(rows.length - 1, idx)));
  }

  function onKeyDown(e: React.KeyboardEvent, i: number) {
    const row = rows[i];
    switch (e.key) {
      case "ArrowDown": e.preventDefault(); moveTo(i + 1); break;
      case "ArrowUp":   e.preventDefault(); moveTo(i - 1); break;
      case "Home":      e.preventDefault(); moveTo(0); break;
      case "End":       e.preventDefault(); moveTo(rows.length - 1); break;
      case "ArrowRight":
        e.preventDefault();
        if (row.hasChildren && !row.isRepeat && row.collapsed) onToggleCollapse(row.id);
        else moveTo(i + 1);
        break;
      case "ArrowLeft":
        e.preventDefault();
        if (row.hasChildren && !row.isRepeat && !row.collapsed) onToggleCollapse(row.id);
        else {
          // move to the parent: nearest previous row at a shallower depth
          for (let j = i - 1; j >= 0; j--) {
            if (rows[j].depth < row.depth) { moveTo(j); break; }
          }
        }
        break;
      case "Enter":
      case " ":
        e.preventDefault();
        onSelect(row.id);
        break;
    }
  }

  // The phone layout (below `sm`, 640px). A row in one line cannot fit a
  // phone: the signal chips and the kind column took the width first and a
  // company's name shrank to nothing (INEOS Grangemouth, 6 Dec 2026). Below
  // `sm` the same rows read as a card per top-level party: each card opens on
  // the party's row, and every row under it wraps into a path ("through A →
  // B", instead of an indent), its relationship, its name in full, and its
  // chips. One DOM for both widths, so the tree roles, the roving tabindex and
  // the arrow keys are the desktop ones; every phone-only element is
  // `sm:hidden` and every phone-only style a `max-sm:` variant, so nothing
  // changes at 640px and wider (Stephen, 6 Dec 2026: option B).
  const paths = treePaths(rows);

  // `relative` is load-bearing. A row is wider than a phone (the name, the
  // signal chips and the kind column), so the tree scrolls sideways inside
  // itself — but its `sr-only` spans are `position: absolute`, and with no
  // positioned ancestor here their containing block is outside the tree:
  // each was laid out at its row's far end and escaped this box's clip.
  // Rosneft's FullCheck at 390px scrolled the whole page to 1,050px wide
  // (12 Nov 2026). Positioned, the tree is their containing block and clips
  // them; `e2e/smoke.spec.ts` measures the outcome at phone width.
  return (
    <div
      role="tree"
      aria-label={entityName ? `Ownership tree for ${entityName}` : "Ownership tree"}
      className="relative text-oo-meta border border-oo-rule rounded-oo overflow-auto bg-white max-sm:border-0 max-sm:rounded-none max-sm:bg-transparent"
      style={{ maxHeight: 460 }}
    >
      {rows.map((row, i) => {
        const expandable = row.hasChildren && !row.isRepeat;
        const isSelected = row.id === selectedId;
        const isRoot = row.depth === 0;
        const lastInCard = i === rows.length - 1 || rows[i + 1].depth === 0;
        const path = paths[i];
        const interest = row.interestLabel
          ? interestCellText(row.interestLabel, row.interestEnded, row.interestEndedOn, row.interestUndated)
          : "";
        return (
          <div
            key={row.rowKey}
            ref={(el) => { rowEls.current[i] = el; }}
            role="treeitem"
            aria-level={row.depth + 1}
            aria-selected={isSelected}
            aria-expanded={expandable ? !row.collapsed : undefined}
            tabIndex={i === active ? 0 : -1}
            onKeyDown={(e) => onKeyDown(e, i)}
            onClick={() => { setActive(i); onSelect(row.id); }}
            className={`flex items-center gap-1.5 px-2 py-1 border-b border-oo-rule/60 cursor-pointer outline-none focus-visible:outline focus-visible:outline-2 focus-visible:outline-oo-blue focus-visible:-outline-offset-2 ${
              isSelected ? "bg-oo-soft" : "hover:bg-oo-bg max-sm:bg-white"
            } max-sm:flex-wrap max-sm:items-start max-sm:gap-x-2 max-sm:gap-y-1 max-sm:px-3 max-sm:py-2.5 max-sm:border-x max-sm:border-oo-rule ${
              isRoot ? `max-sm:border-t max-sm:rounded-t-oo ${i > 0 ? "max-sm:mt-2.5" : ""}` : ""
            } ${lastInCard ? "max-sm:rounded-b-oo max-sm:border-b-oo-rule" : ""}`}
          >
            {/* Phone only: where this row sits, said as a path from the
                card's party rather than drawn as an indent. */}
            {path.length > 0 && (
              <span data-testid="tree-path" className="sm:hidden basis-full order-first text-oo-meta text-oo-muted break-words">
                through{" "}
                {path.map((name, k) => (
                  <span key={k}>
                    {k > 0 && (
                      <>
                        <span aria-hidden="true"> → </span>
                        <span className="sr-only">, then </span>
                      </>
                    )}
                    <span className="font-medium text-oo-burst">{name}</span>
                  </span>
                ))}
              </span>
            )}
            {/* Phone only: the relationship above the name it leads to — the
                interest cell below is the desktop column. */}
            {interest && (
              <span
                data-testid="tree-relationship"
                className={`sm:hidden basis-full order-first text-oo-meta font-semibold ${
                  row.interestEnded ? "text-oo-warn-text" : "text-oo-blue"
                }`}
              >
                {interest}
              </span>
            )}
            {/* Name cell — indentation + caret + icon + label */}
            <span
              className={`flex items-center gap-1 min-w-0 flex-1 max-sm:!pl-0 max-sm:basis-full max-sm:flex-wrap max-sm:text-oo-body ${
                isRoot ? "max-sm:font-semibold" : "max-sm:font-medium"
              }`}
              style={{ paddingLeft: row.depth * 14 }}
            >
              {expandable ? (
                <button
                  type="button"
                  tabIndex={-1}
                  aria-label={row.collapsed ? "Expand" : "Collapse"}
                  className="font-mono w-4 flex-shrink-0 text-oo-blue"
                  onClick={(e) => { e.stopPropagation(); onToggleCollapse(row.id); }}
                >
                  {row.collapsed ? "▸" : "▾"}
                </button>
              ) : (
                <span className="w-4 flex-shrink-0" />
              )}
              <span className="truncate max-sm:whitespace-normal max-sm:break-words max-sm:min-w-0">{row.label}</span>
              {/* Phase 203 — the canvas tick, in words for a screen reader.
                  Sighted readers get the same words from the legend chip. */}
              {row.identityVerified && (
                <span className="flex-shrink-0 inline-flex items-center">
                  <IdentityTick />
                  <span className="sr-only">{IDENTITY_VERIFIED_LABEL}</span>
                </span>
              )}
              {/* Identifiers (LEI etc.) — `title` alone is mouse-only; expose
                  the same text to screen readers (WCAG 1.1.1). */}
              {row.identifiers.length > 0 && (
                <span className="sr-only">{row.identifiers.join(" · ")}</span>
              )}
              {row.isRepeat && (
                <span className="flex-shrink-0 text-oo-muted">
                  <span aria-hidden="true">↑</span>
                  <span className="sr-only">shown in full above</span>
                </span>
              )}
              {expandable && row.collapsed && (
                <span className="flex-shrink-0 text-oo-muted">({row.childCount})</span>
              )}
              {/* Without this an unconnected party renders at depth 0 with no
                  caret and no interest — identical to a genuine ultimate
                  parent. The table this replaced named them in their own
                  block; the marker is how that survives the move. */}
              {row.isolated && (
                <span className="flex-shrink-0 text-oo-muted italic">
                  no reported relationships
                </span>
              )}
            </span>

            {/* Signal cell — the text equivalent of the canvas risk badges.
                Spelled out, not the badge's 1–3 character abbreviation. */}
            {(signalsByNode?.get(row.id)?.length ?? 0) > 0 && (
              <span className="flex-shrink-0 flex flex-wrap items-center gap-1 max-sm:order-last max-sm:basis-full">
                {[...new Set(signalsByNode!.get(row.id)!.map(signalLabel))].map(
                  (l) => (
                    <span
                      key={l}
                      className="text-oo-meta font-medium text-oo-ink border border-oo-rule rounded-full px-1.5"
                    >
                      {l}
                    </span>
                  )
                )}
              </span>
            )}

            {/* Interest cell. An ended edge (Phase 219) says so in words: the
                canvas draws it lighter with a hollow arrowhead, which has no
                text equivalent, and only
                the label's first line is shown here. */}
            {row.interestLabel && (
              <span className="flex-shrink-0 text-oo-meta text-oo-muted truncate max-w-[40%] max-sm:hidden">
                {interestCellText(row.interestLabel, row.interestEnded, row.interestEndedOn, row.interestUndated)}
              </span>
            )}

            {/* Phase 339: integrated ownership of the subject, per source —
                the band under the graph in a few words, so the figure is not
                only in a table the tree reader has to find. */}
            {ownershipByNode?.get(row.id) && (
              <span
                data-testid="tree-integrated-ownership"
                className="flex-shrink-0 text-oo-meta text-oo-muted truncate max-w-[30%] max-sm:order-last max-sm:basis-full max-sm:max-w-none max-sm:whitespace-normal"
              >
                <span className="sr-only">Integrated ownership: </span>
                {ownershipByNode.get(row.id)}
              </span>
            )}

            {/* Jurisdiction cell — flag is decorative; the code is the text
                equivalent (the model only carries the flag URL, whose filename
                is the lowercased jurisdiction code). */}
            <span className={`flex-shrink-0 flex items-center gap-1 min-w-[1.25rem] max-sm:min-w-0 ${row.flagUrl ? "" : "max-sm:hidden"}`}>
              {row.flagUrl && (
                <>
                  <img src={row.flagUrl} alt="" className="inline-block w-4 h-3 object-cover align-middle border border-black/10" />
                  <span className="text-oo-meta text-oo-muted">{jurisdictionCode(row.flagUrl)}</span>
                </>
              )}
            </span>

            {/* Type cell */}
            <span className="flex-shrink-0 w-14 text-oo-meta text-oo-muted uppercase tracking-wide text-right max-sm:w-auto max-sm:text-left max-sm:normal-case max-sm:tracking-normal">
              {typeLabel(row.recordType)}
            </span>
          </div>
        );
      })}
    </div>
  );
}
