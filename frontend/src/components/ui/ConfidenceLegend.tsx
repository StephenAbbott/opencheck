/**
 * ConfidenceLegend — what ●, ◐ and ○ mean, on screen (Phase 124).
 *
 * The three glyphs appear on risk chips, citation chips and the verdict strip.
 * Their meaning was written down in exactly one place — `CONFIDENCE_LABEL` in
 * `Chip.tsx` — and that string was only ever emitted `sr-only`. A sighted user
 * had no way to learn what ◐ and ● meant. They are the rule's confidence
 * level, not a count of sources (the words said "two or more sources" until
 * 30 Nov 2026, which was false for every single-source high signal).
 *
 * It opens in the Risk signals section's own note ("How to read these"), beside
 * the chips it explains, since the notes moved behind a click (23 Dec 2026).
 * Never a page-level key: a legend the reader has to go and find is a legend
 * they will not read. Each chip still carries its level in words for a screen
 * reader, and an opened signal says it in full.
 */

import { CONFIDENCE_GLYPH, CONFIDENCE_LABEL } from "./Chip";

/** The levels, strongest first — the order the glyphs rank in. */
export const CONFIDENCE_ORDER = ["high", "medium", "low"] as const;

export default function ConfidenceLegend({ className = "" }: { className?: string }) {
  return (
    <dl className={`flex flex-wrap items-center gap-x-3 gap-y-0.5 text-oo-meta text-oo-muted ${className}`}>
      {CONFIDENCE_ORDER.map((level) => (
        <div key={level} className="flex items-center gap-1">
          <dt aria-hidden="true">{CONFIDENCE_GLYPH[level]}</dt>
          <dd>{CONFIDENCE_LABEL[level]}</dd>
        </div>
      ))}
    </dl>
  );
}
