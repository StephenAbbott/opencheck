import { useState } from "react";

import { Button } from "../ui";

import type { DegradedSource } from "../../lib/api";
import { panelLabel, type PanelError } from "../../lib/panelErrors";
import { RISK_PRESENTATION } from "../risk/RiskChip";
import { shortSourceName } from "./CrossSourceIdentifiersTable";

/*
 * The two "part of this report did not run" notices that sit above the mode
 * panels. Moved out of App.tsx in Phase 246, unchanged.
 */

/**
 * Failures in the panels that fetch outside the lookup pipeline.
 *
 * Separate from DegradedScreensNotice on purpose — see lib/panelErrors.ts for
 * why these must not be merged into `degraded_sources`. Same amber, same
 * closing principle, different sentence: a section that is not on screen
 * because its fetch failed must not be read as a section with nothing in it.
 */
export function PanelErrorsNotice({
  errors,
  attached = false,
}: {
  errors: PanelError[];
  /** Drawn as a strip along the bottom of the card it sits in (the subject
   *  and verdict card) rather than as a box of its own. See
   *  `DegradedScreensNotice`'s `attached`. */
  attached?: boolean;
}) {
  if (errors.length === 0) return null;
  return (
    <section
      role="status"
      aria-label="Part of this report could not be loaded"
      className={
        attached
          ? "border-t border-oo-warn-border bg-oo-warn-bg p-5"
          : "mt-6 mb-8 rounded-oo border border-oo-warn-border bg-oo-warn-bg p-5"
      }
    >
      <h2 className="font-head font-bold text-oo-body text-oo-warn-text">
        Part of this report could not be loaded
      </h2>
      <ul className="mt-2 space-y-1.5">
        {errors.map((e) => (
          <li key={e.panel} className="text-oo-meta text-oo-warn-text leading-[1.6]">
            <span className="font-semibold">{panelLabel(e.panel)}</span> — {e.detail}. You
            are not seeing {e.missing}.
          </li>
        ))}
      </ul>
      <p className="mt-2 text-oo-meta text-oo-warn-text">
        These sections are missing from the page, not empty. Their absence is not
        evidence of absence.
      </p>
    </section>
  );
}

/** Human phrasing for the closed degradation-reason vocabulary. */
const DEGRADED_REASON_LABELS: Record<string, string> = {
  upstream_error: "the upstream service errored",
  timeout: "the upstream service timed out",
  not_configured: "the required API credential is not configured",
  rate_limited: "the upstream service rate-limited the request",
  truncated: "OpenCheck's per-lookup limit on related parties was reached",
  budget_spent: "this instance's allowance of calls to the source is used up",
  pending: "the source's report was ordered and is not ready yet",
};

/**
 * Warning box for degraded upstream screens (issue #50). Sits above the
 * risk panel and renders whenever the backend reports that a derived
 * check (related-party sanctions/PEP screening, ICIJ offshore-leaks
 * reconciliation) did not fully run — including when there are zero risk
 * signals, which is precisely the case that must not pass for a clean
 * screen. Details are counts only; the backend never sends the
 * related-party names that were being screened.
 *
 * Collapsed by default to one thin amber bar. A multi-source subject (Ørsted,
 * two gaps with signal chips and a re-run) filled a screen with the box,
 * pushing the report itself below the fold. The bar keeps the one sentence
 * that must not be missed — the count of checks that did not run — always
 * visible, in the same place and the same amber; the per-check detail, the
 * closing principle and the re-run sit behind "Show more", the same
 * disclosure pattern as the "Is this the right company?" band.
 *
 * `attached` (the report's own notice): drawn as the bottom strip of the
 * subject-and-verdict card, under the verdict's "see which" link, instead of
 * as a box between the mode tabs and the panel they control. As a box there it
 * cut the active tab off from its content (the Ørsted FullCheck screenshot,
 * 5 Nov 2026), and the gap is report-wide, not about one tab.
 *
 * Uncontrolled unless `open` is passed. The report controls it so the verdict
 * strip's "see which" link can open it on the way there — a link promising
 * "which" must not land on a bar that hides which.
 */
export function DegradedScreensNotice({
  degraded,
  sourceNames = {},
  onRetry,
  title = "Screening incomplete",
  id = "screening-incomplete",
  className = "mt-6 mb-8",
  open,
  onToggle,
  attached = false,
}: {
  degraded: DegradedSource[];
  sourceNames?: Record<string, string>;
  /** Re-runs the lookup bypassing the replay cache; absent while streaming. */
  onRetry?: () => void;
  /** Phase 283: the FullCheck explorer reuses this notice for its expanded
   *  layers, under its own heading and id (the report's notice keeps
   *  `#screening-incomplete`, which the verdict links to). */
  title?: string;
  id?: string;
  /** Outer spacing, so the explorer can sit it inside its own panel. */
  className?: string;
  /** Controlled disclosure state. Omit to let the notice manage its own. */
  open?: boolean;
  onToggle?: (open: boolean) => void;
  /** A strip along the bottom of its card, not a box: no outer margin, no
   *  rounding, a top rule only. `className` is ignored when set. */
  attached?: boolean;
}) {
  const [ownOpen, setOwnOpen] = useState(false);
  if (degraded.length === 0) return null;
  const expanded = open ?? ownOpen;
  const toggle = () => {
    if (open === undefined) setOwnOpen(!expanded);
    onToggle?.(!expanded);
  };
  const bodyId = `${id}-detail`;
  const canRetry = onRetry && degraded.some((d) => d.reason !== "truncated");
  return (
    <section
      id={id}
      role="status"
      aria-label={title}
      className={
        attached
          ? "scroll-mt-4 border-t border-oo-warn-border bg-oo-warn-bg"
          : `scroll-mt-4 ${className} rounded-oo border border-oo-warn-border bg-oo-warn-bg`
      }
    >
      <div className="flex items-center justify-between gap-3 py-0.5 pl-4 pr-1">
        <div className="flex items-center gap-2.5 min-w-0">
          <svg
            xmlns="http://www.w3.org/2000/svg"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            strokeWidth="1.75"
            strokeLinecap="round"
            strokeLinejoin="round"
            className="h-4 w-4 shrink-0 text-amber-600"
            aria-hidden="true"
          >
            <path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z" />
            <path d="M12 9v4" />
            <path d="M12 17h.01" />
          </svg>
          <p className="font-head font-bold text-oo-small text-amber-900 min-w-0">
            {title} — {degraded.length} check
            {degraded.length === 1 ? "" : "s"} did not fully run
          </p>
        </div>
        <Button
          variant="warnGhost"
          size="sm"
          aria-expanded={expanded}
          aria-controls={bodyId}
          onClick={toggle}
          className="shrink-0 gap-1"
        >
          {expanded ? "Show less" : "Show more"}
          <svg
            width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor"
            strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round"
            aria-hidden="true"
            className={`shrink-0 transition-transform ${expanded ? "rotate-180" : ""}`}
          >
            <path d="m6 9 6 6 6-6" />
          </svg>
        </Button>
      </div>
      {expanded && (
        <div
          id={bodyId}
          className="flex items-start justify-between gap-4 flex-wrap border-t border-oo-warn-border px-4 pb-4 pt-3 sm:pl-[42px]"
        >
          <div className="min-w-0 flex-1">
            <ul className="space-y-1.5 text-[12.5px] leading-[1.6] text-amber-900">
              {degraded.map((d, i) => (
                <li key={`${d.source_id}:${d.check}:${i}`}>
                  <span className="font-semibold">
                    {d.source_id === "opencheck"
                      ? "OpenCheck"
                      : shortSourceName(d.source_id, sourceNames)}
                  </span>{" "}
                  — {d.detail}{" "}
                  <span className="text-amber-800">
                    ({DEGRADED_REASON_LABELS[d.reason] ?? d.reason})
                  </span>
                  {d.affected_signals.length > 0 && (
                    <span className="ml-1.5 inline-flex flex-wrap gap-1 align-middle">
                      {d.affected_signals.map((code) => (
                        <span
                          key={code}
                          className="text-[10px] font-semibold uppercase tracking-wide bg-white/70 border border-amber-300 rounded px-1.5 py-0.5 text-amber-900"
                        >
                          {RISK_PRESENTATION[code]?.label ??
                            code.replace(/_/g, " ")}
                        </span>
                      ))}
                    </span>
                  )}
                </li>
              ))}
            </ul>
            <p className="mt-2 text-oo-meta text-amber-800">
              The absence of the signals above is not evidence of absence —
              an empty result here is not a clean screen.
            </p>
          </div>
          {/* Phase 279: a truncated screen selects the same parties on a
              re-run, so the button is offered only when re-running could help. */}
          {canRetry && (
            <Button variant="warn" size="sm" onClick={onRetry} className="shrink-0">
              Re-run screening
            </Button>
          )}
        </div>
      )}
    </section>
  );
}
