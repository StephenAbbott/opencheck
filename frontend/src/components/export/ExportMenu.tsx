import { forwardRef, type ReactNode, useCallback, useEffect, useId, useRef, useState } from "react";
import { scrollBehavior } from "../../lib/motion";
import { useInstance } from "../../lib/instance";
import { keepLine } from "../../lib/savedReport";
import { Icon } from "../ui";

/**
 * The report's one "Share and export" control (Phase 128).
 *
 * It began as an "Export" button in the AI summary card header, because the
 * PDF and Markdown routes post that card's narrative and dispositions. That
 * put the report's export affordance halfway down the page, under a heading
 * about something else, while "Copy share link" — the thing most readers
 * actually want — sat in a third place on the subject card. Three entry
 * points for one intention.
 *
 * It now lives on the subject, as the primary control there, and carries all
 * of it: **Share** copies the link, **Report** downloads (PDF / Markdown, both
 * carrying whatever narrative and dispositions the summary card currently
 * holds), and **Data** is an honest jump down to the "Download data" section
 * rather than a fake download. On small viewports the same items render as a
 * bottom sheet.
 *
 * The share item is optional so the menu still renders where there is nothing
 * to share; the index bookkeeping for roving focus follows the items that are
 * actually present, never a fixed count.
 */

/** DOM id of the "Download data" section this menu's Data item jumps to. */
export const DATA_SECTION_ID = "download-data";

/**
 * Roving-focus keyboard navigation for a vertical menu. Pure so it can be
 * unit-tested: returns the next focus index for a key, or null when the key
 * is not a navigation key.
 */
export function nextMenuIndex(
  current: number,
  key: string,
  count: number
): number | null {
  if (count <= 0) return null;
  switch (key) {
    case "ArrowDown":
      return (current + 1) % count;
    case "ArrowUp":
      return (current - 1 + count) % count;
    case "Home":
      return 0;
    case "End":
      return count - 1;
    default:
      return null;
  }
}

/** Scroll to the Download data section and move focus to its heading. */
export function jumpToDataSection(): void {
  const target = document.getElementById(DATA_SECTION_ID);
  if (!target) return;
  target.scrollIntoView({ behavior: scrollBehavior() });
  const heading = target.querySelector<HTMLElement>("[data-export-target]");
  heading?.focus({ preventScroll: true });
}

const ITEM_CLASSES =
  "w-full flex items-start gap-2.5 text-left rounded-oo px-3 py-2.5 text-oo-small text-oo-ink hover:bg-[#eef1fb] focus:bg-[#eef1fb] focus:outline-none disabled:opacity-60";

function GroupHeading({ children }: { children: string }) {
  return (
    <div
      role="presentation"
      className="px-3 pt-2 pb-1 text-[10px] font-semibold uppercase tracking-oo-eyebrow text-oo-muted"
    >
      {children}
    </div>
  );
}

/**
 * One download item of the Report group. `busy` disables it while a
 * download is being prepared; `unavailable` keeps it in the roving focus
 * with `aria-disabled` and its reason in the description (the Keep item's
 * rule) — a greyed-out control that does not say why is a dead end.
 */
const ReportItem = forwardRef<
  HTMLButtonElement,
  {
    busy?: boolean;
    unavailable?: boolean;
    /** Given, the item is a switch for the downloads beside it. */
    checked?: boolean;
    describedBy?: string;
    onSelect: () => void;
    children: ReactNode;
  }
>(function ReportItem({ busy = false, unavailable = false, checked, describedBy, onSelect, children }, ref) {
  return (
    <button
      ref={ref}
      type="button"
      role={checked === undefined ? "menuitem" : "menuitemcheckbox"}
      aria-checked={checked}
      disabled={busy}
      aria-disabled={unavailable || undefined}
      aria-describedby={describedBy}
      onClick={() => {
        if (unavailable) return;
        onSelect();
      }}
      className={`${ITEM_CLASSES} ${unavailable ? "cursor-default" : ""}`}
    >
      <span aria-hidden="true" className="text-oo-blue mt-px">
        {checked === undefined ? "⬇" : checked ? "☑" : "☐"}
      </span>
      <span className={unavailable ? "text-oo-muted" : undefined}>{children}</span>
    </button>
  );
});

export function ExportMenu({
  pdfBusy,
  mdBusy,
  onPdf,
  onMarkdown,
  onShare,
  shareCopied = false,
  label = "Export",
  variant = "secondary",
  iconOnPhone = false,
  shareLabel = "Copy share link",
  shareDescription = "Its preview shows a live summary card for this entity",
  save,
  note,
  records,
  review,
  worksheet,
  savedExpiresAt,
}: {
  pdfBusy: boolean;
  mdBusy: boolean;
  onPdf: () => void;
  onMarkdown: () => void;
  /** Copy the shareable report URL. Omitted where there is no link yet. */
  onShare?: () => void;
  /** The copy just succeeded — the item says so for ~1.5s. */
  shareCopied?: boolean;
  label?: string;
  /** `primary` is the subject card's filled button; `secondary` the outline
   *  one this control wore when it lived in a section header. */
  variant?: "primary" | "secondary";
  /** On a phone the trigger is its icon alone, named by `label`. */
  iconOnPhone?: boolean;
  /** Phase 217: the share item's words. A saved report copies its own link,
   *  which opens the saved page rather than a new check. */
  shareLabel?: string;
  shareDescription?: string;
  /** Phase 217: "Save this report" (or, once saved, "Copy saved-report
   *  link"). Disabled items carry their reason as the description — a
   *  greyed-out control that does not say why is a dead end. */
  save?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The discrepancy-report ticket: "Discrepancy note" under Report —
   *  one page per register whose record differs. Disabled, with the reason
   *  as its description, when the run found no disagreement
   *  (`lib/discrepancyNote.ts` decides). */
  note?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The Article 77 ticket: one ZIP of a saved report to file away, first
   *  under Report. Disabled, with the reason, until the report is saved
   *  (`lib/savedReport.ts` `recordsItem`). */
  records?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The blank review page: a switch for the downloads beside it, which
   *  never closes the menu. */
  review?: { label: string; description: string; checked: boolean; onToggle: () => void };
  /** The beneficial ownership discrepancy worksheet (`lib/firmRecords.ts`). */
  worksheet?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** On a saved report, when it is deleted unless extended. */
  savedExpiresAt?: string;
}) {
  const keepId = useId();
  const { name } = useInstance();
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const itemRefs = useRef<(HTMLButtonElement | null)[]>([]);

  const close = useCallback((refocus = true) => {
    setOpen(false);
    if (refocus) triggerRef.current?.focus();
  }, []);

  // Close on click/tap outside (the trigger and menu are both "inside").
  useEffect(() => {
    if (!open) return;
    const onDown = (e: PointerEvent) => {
      const t = e.target as Node;
      if (menuRef.current?.contains(t) || triggerRef.current?.contains(t))
        return;
      close(false);
    };
    document.addEventListener("pointerdown", onDown);
    return () => document.removeEventListener("pointerdown", onDown);
  }, [open, close]);

  // Focus the first item when the menu opens.
  useEffect(() => {
    if (open) itemRefs.current[0]?.focus();
  }, [open]);

  function onMenuKeyDown(e: React.KeyboardEvent) {
    if (e.key === "Escape") {
      e.preventDefault();
      close();
      return;
    }
    if (e.key === "Tab") {
      close(false); // let focus move on naturally
      return;
    }
    const items = itemRefs.current.filter(Boolean) as HTMLButtonElement[];
    const current = items.findIndex((el) => el === document.activeElement);
    const next = nextMenuIndex(current, e.key, items.length);
    if (next !== null) {
      e.preventDefault();
      items[next]?.focus();
    }
  }

  // The share item, when present, is index 0 and pushes the rest down. Roving
  // focus indexes the items that exist, never a fixed count — the menu is
  // rendered without a share item on surfaces that have no link to copy.
  const saveIndex = onShare ? 1 : 0;
  const reviewIndex = saveIndex + (save ? 1 : 0);
  const recordsIndex = reviewIndex + (review ? 1 : 0);
  const reportIndex = recordsIndex + (records ? 1 : 0);
  const worksheetIndex = reportIndex + 2 + (note ? 1 : 0);

  function item(index: number) {
    return (el: HTMLButtonElement | null) => {
      itemRefs.current[index] = el;
    };
  }

  return (
    <div className="relative shrink-0">
      <button
        ref={triggerRef}
        type="button"
        aria-haspopup="menu"
        aria-expanded={open}
        onClick={() => setOpen((o) => !o)}
        onKeyDown={(e) => {
          if (e.key === "ArrowDown" && !open) {
            e.preventDefault();
            setOpen(true);
          }
        }}
        className={
          variant === "primary"
            ? "whitespace-nowrap inline-flex items-center gap-1.5 rounded-oo bg-oo-blue text-white text-oo-small font-bold px-3.5 min-h-[44px] sm:min-h-[36px] hover:bg-oo-burst transition-colors"
            : "whitespace-nowrap inline-flex items-center gap-1.5 rounded-oo border border-oo-blue text-oo-blue text-oo-small font-medium px-3 py-1.5 hover:bg-oo-soft"
        }
      >
        {iconOnPhone && <Icon name="shareUp" size={17} />}
        <span className={iconOnPhone ? "sr-only sm:not-sr-only" : undefined}>{label}</span>
        <svg
          xmlns="http://www.w3.org/2000/svg"
          viewBox="0 0 16 16"
          fill="currentColor"
          className={`w-3.5 h-3.5 ${iconOnPhone ? "hidden sm:block" : ""}`}
          aria-hidden="true"
        >
          <path
            fillRule="evenodd"
            d="M4.22 6.22a.75.75 0 0 1 1.06 0L8 8.94l2.72-2.72a.75.75 0 1 1 1.06 1.06l-3.25 3.25a.75.75 0 0 1-1.06 0L4.22 7.28a.75.75 0 0 1 0-1.06Z"
            clipRule="evenodd"
          />
        </svg>
      </button>

      {open && (
        <>
          {/* Mobile-only scrim behind the bottom sheet. */}
          <div
            className="sm:hidden fixed inset-0 bg-oo-navy/35 z-40"
            aria-hidden="true"
            onClick={() => close(false)}
          />
          <div
            ref={menuRef}
            role="menu"
            aria-label={label}
            onKeyDown={onMenuKeyDown}
            className={
              // <sm: bottom sheet. sm+: dropdown anchored to the trigger.
              "z-50 bg-white border border-oo-rule shadow-oo-card " +
              "fixed inset-x-0 bottom-0 max-h-[85vh] overflow-y-auto rounded-t-xl p-2 pb-4 sm:max-h-none sm:overflow-visible " +
              "sm:absolute sm:inset-x-auto sm:bottom-auto sm:right-0 sm:top-full sm:mt-1.5 sm:w-80 sm:rounded-oo sm:p-1.5"
            }
          >
            <div
              className="sm:hidden mx-auto mt-1 mb-2 h-1 w-9 rounded-full bg-oo-rule"
              aria-hidden="true"
            />
            {onShare && (
              <>
                <GroupHeading>Share</GroupHeading>
                <button
                  ref={item(0)}
                  type="button"
                  role="menuitem"
                  onClick={() => {
                    onShare();
                  }}
                  className={ITEM_CLASSES}
                >
                  <span aria-hidden="true" className="text-oo-blue mt-px">
                    🔗
                  </span>
                  <span>
                    {shareCopied ? "Link copied" : shareLabel}
                    <span className="block text-oo-meta text-oo-muted">
                      {shareDescription}
                    </span>
                  </span>
                </button>
                <div className="my-1.5 border-t border-oo-rule" role="presentation" />
              </>
            )}
            {save && (
              <>
                <GroupHeading>Keep</GroupHeading>
                <button
                  ref={item(saveIndex)}
                  type="button"
                  role="menuitem"
                  aria-disabled={save.disabled || undefined}
                  onClick={() => {
                    // aria-disabled rather than disabled, so the reason stays
                    // reachable by keyboard: a disabled button drops out of the
                    // roving focus and its explanation with it.
                    if (save.disabled) return;
                    close(false);
                    save.onSelect();
                  }}
                  className={`${ITEM_CLASSES} ${save.disabled ? "cursor-default" : ""}`}
                >
                  <span aria-hidden="true" className="text-oo-blue mt-px">
                    ⧉
                  </span>
                  <span className={save.disabled ? "text-oo-muted" : undefined}>
                    {save.label}
                    <span className="block text-oo-meta text-oo-muted">{save.description}</span>
                  </span>
                </button>
                <div className="my-1.5 border-t border-oo-rule" role="presentation" />
              </>
            )}
            <GroupHeading>Report</GroupHeading>
            {review && (
              <ReportItem ref={item(reviewIndex)} checked={review.checked} onSelect={review.onToggle}>
                {review.label}
                <span className="block text-oo-meta text-oo-muted">{review.description}</span>
              </ReportItem>
            )}
            {records && (
              <ReportItem
                ref={item(recordsIndex)}
                unavailable={records.disabled}
                describedBy={keepId}
                onSelect={() => {
                  close(false);
                  records.onSelect();
                }}
              >
                {records.label}
                <span className="block text-oo-meta text-oo-muted">{records.description}</span>
              </ReportItem>
            )}
            <ReportItem
              ref={item(reportIndex)}
              busy={pdfBusy}
              describedBy={keepId}
              onSelect={() => {
                close(false);
                onPdf();
              }}
            >
              {pdfBusy ? "Preparing PDF…" : "Report as PDF"}
              <span className="sr-only"> — an accessible PDF of these findings</span>
            </ReportItem>
            <ReportItem
              ref={item(reportIndex + 1)}
              busy={mdBusy}
              describedBy={keepId}
              onSelect={() => {
                close(false);
                onMarkdown();
              }}
            >
              {mdBusy ? "Preparing Markdown…" : "Report as Markdown"}
              <span className="sr-only"> — the report as portable Markdown</span>
            </ReportItem>
            {note && (
              <ReportItem
                ref={item(reportIndex + 2)}
                unavailable={note.disabled}
                onSelect={() => {
                  close(false);
                  note.onSelect();
                }}
              >
                {note.label}
                <span className="block text-oo-meta text-oo-muted">{note.description}</span>
              </ReportItem>
            )}
            {worksheet && (
              <ReportItem
                ref={item(worksheetIndex)}
                unavailable={worksheet.disabled}
                onSelect={() => {
                  close(false);
                  worksheet.onSelect();
                }}
              >
                {worksheet.label}
                <span className="block text-oo-meta text-oo-muted">{worksheet.description}</span>
              </ReportItem>
            )}
            <p id={keepId} role="presentation" className="px-3 pt-1 pb-1.5 text-oo-meta text-oo-muted">
              {keepLine(name, savedExpiresAt)}
            </p>
            <div
              className="my-1.5 border-t border-oo-rule"
              role="presentation"
            />
            <GroupHeading>Data</GroupHeading>
            <button
              ref={item(worksheetIndex + (worksheet ? 1 : 0))}
              type="button"
              role="menuitem"
              onClick={() => {
                close(false);
                jumpToDataSection();
              }}
              className={ITEM_CLASSES}
            >
              <span aria-hidden="true" className="text-oo-blue mt-px">
                ↓
              </span>
              <span className="text-oo-blue">
                Download data
                <span className="block text-[11px] text-oo-muted">
                  Jump to the data section
                </span>
              </span>
            </button>
          </div>
        </>
      )}
    </div>
  );
}
