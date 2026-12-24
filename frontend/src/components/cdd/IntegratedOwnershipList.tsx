/**
 * IntegratedOwnershipList — the FullCheck "Integrated ownership" band
 * (Phase 339).
 *
 * Every party above the subject, person or company, with how much of the
 * subject it holds directly and through the companies it holds — one figure
 * per source, side by side, never added (`lib/integratedOwnership.ts`). The
 * figure is context: no threshold, no highlighting, nothing here feeds a risk
 * signal or the verdict. The method is named in plain words beneath the
 * table; the credit to T-Rank is in the annotation and the docs.
 *
 * Live, the panel recomputes the payload as the network expands. On a saved
 * report it shows the payload frozen with the run, and reads no clock.
 *
 * `sanctionsNote` (Phase 342) is the lookup's computed sanctions 50% rule,
 * one line per regime, read from its signal — said here because the reader
 * of a shareholding table asks it, and said as a different computation: the
 * rule counts a caught company's holding in full, these figures multiply.
 */

import type { Holder, IntegratedOwnershipPayload } from "../../lib/integratedOwnership";
import {
  METHOD_DESCRIPTION,
  UNDATED_MARK,
  UNDATED_MARK_SPOKEN,
  routeWords,
} from "../../lib/integratedOwnership";
import { readableDate } from "../../lib/readableDate";

const TH = "text-left text-oo-meta font-medium tracking-wide uppercase text-oo-muted pb-2 pr-3";

function rowsOf(h: Holder, read: (name: string) => string): { figure: string; undated: boolean; source: string; route: string }[] {
  if (h.status !== "current") return [{ figure: h.note ?? "", undated: false, source: h.sources.join("; "), route: "" }];
  return h.figures.map((f) => ({ figure: f.text, undated: Boolean(f.undated), source: f.source, route: routeWords(f, read) }));
}

export function IntegratedOwnershipList({
  payload,
  expanding = false,
  readOnly = false,
  sanctionsNote = "",
  read = (name) => name,
}: {
  payload: IntegratedOwnershipPayload | null;
  expanding?: boolean;
  readOnly?: boolean;
  sanctionsNote?: string;
  /** Adds the Latin form to a name filed in another script. */
  read?: (name: string) => string;
}) {
  const holders = payload?.holders ?? [];
  return (
    <div data-testid="integrated-ownership">
      {holders.length === 0 ? (
        <p className="text-oo-small text-oo-muted">
          No shareholding is stated on any path to this company in the network as drawn.
        </p>
      ) : (
        <div className="relative overflow-x-auto">
          <table className="w-full text-oo-small border-collapse">
            <caption className="sr-only">Integrated ownership of the company, by holder and source</caption>
            <thead>
              <tr>
                <th scope="col" className={TH}>Holder</th>
                <th scope="col" className={TH}>Integrated ownership</th>
                <th scope="col" className={TH}>Source</th>
                <th scope="col" className={`${TH} pr-0`}>Route</th>
              </tr>
            </thead>
            <tbody>
              {holders.flatMap((h) =>
                rowsOf(h, read).map((r, i) => (
                  <tr key={`${h.party}:${i}`} className="border-t border-oo-rule align-top">
                    <td className="py-2 pr-3 text-oo-ink">
                      {i === 0 ? (
                        <>
                          {read(h.name)}
                          {h.kind === "person" && <span className="text-oo-muted"> · person</span>}
                        </>
                      ) : (
                        <span className="sr-only">{read(h.name)}</span>
                      )}
                    </td>
                    <td className={`py-2 pr-3 ${h.status === "current" ? "text-oo-ink tabular-nums" : "text-oo-muted italic"}`}>
                      {r.figure}
                      {r.undated && (
                        <>
                          <span aria-hidden="true" data-testid="integrated-ownership-undated-mark">{UNDATED_MARK}</span>
                          <span className="sr-only"> ({UNDATED_MARK_SPOKEN})</span>
                        </>
                      )}
                    </td>
                    <td className="py-2 pr-3 text-oo-muted">{r.source}</td>
                    <td className="py-2 text-oo-muted">{r.route}</td>
                  </tr>
                )),
              )}
            </tbody>
          </table>
        </div>
      )}
      <p className="mt-3 text-oo-meta text-oo-muted leading-[1.6] max-w-[82ch]">
        {payload?.description ?? METHOD_DESCRIPTION}
        {payload?.as_of && readOnly ? ` Computed from the sources as they stood on ${readableDate(payload.as_of)}.` : ""}
      </p>
      {payload?.undated_note && (
        <p data-testid="integrated-ownership-undated" className="mt-2 text-oo-meta text-oo-ink leading-[1.6] max-w-[82ch]">
          <span aria-hidden="true">{UNDATED_MARK} </span>
          {payload.undated_note}
        </p>
      )}
      {sanctionsNote && (
        <p data-testid="sanctions-ownership-note" className="mt-2 text-oo-meta text-oo-ink leading-[1.6] max-w-[82ch]">
          {sanctionsNote}
        </p>
      )}
      {expanding && (
        <p role="status" className="mt-1 text-oo-meta text-oo-muted italic">
          Updating as the network expands…
        </p>
      )}
    </div>
  );
}
