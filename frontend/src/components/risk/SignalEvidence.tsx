/**
 * One signal's evidence, said out loud (Phase 129, generalised in Phase 131).
 *
 * The Risk signals section used to be a row of chips and a caption asking the
 * reader to select one. That is a menu, not a finding: the most serious thing
 * the check turned up was a word in a pill, and the sentence explaining it —
 * which the chip has always carried — appeared only after a click. This box
 * puts that sentence on the page.
 *
 * It began as the *lead's* box and only ever showed the worst signal, which
 * left the section with two ways of saying one thing: this box in the v2
 * style, and, if the reader then selected a chip, that chip's own expansion
 * underneath in the v1 style — a second box, differently styled, saying the
 * same kind of sentence. Raised from production, and correctly: the box also
 * gave no sign of *why* it was open, so a reader who had clicked nothing read
 * it as an expansion that had opened itself. The section now owns the
 * selection and renders exactly one of these, for the lead until the reader
 * picks another chip; the chip that is being explained is marked selected.
 *
 * It states three things and no more: what the signal says, how many distinct
 * sources asserted it about the same party and when they were last read, and
 * where the records are. The link scrolls to the source card that produced it
 * rather than duplicating the evidence here, because a second copy of a record
 * is a second thing that can go stale.
 *
 * **Only sources that have a card get a link.** Not every source_id on a
 * signal produces one: `icij` is not a registered adapter, so `OFFSHORE_LEAKS`
 * carries its name but the report has no `#source-icij` to scroll to. Rendered
 * as a button anyway, it looked exactly like the working one beside it and did
 * nothing at all — on a live BP lookup that was the headline finding's own
 * evidence link. Sources without a card are named in one sentence, which is
 * what they are: the attribution, not a place to go.
 *
 * **Shape (the ownership-answer ticket, 23 Dec 2026).** The box wears the
 * signal's own colour on its edge and is headed by its name and confidence.
 * A sanctions listing's dates are rows, a signal about several related parties
 * names every one of them, and the sanctions 50% test gives its result first,
 * with the method and the limits behind two headings. No text was dropped.
 *
 * `hasCard` / `onShowSource` are optional because the chips outside this
 * section — the verdict strip, a source card, the graph legend — render the
 * same box with no report body to scroll to.
 */

import { useState, type ReactNode } from "react";
import { chipConfidence } from "../../lib/signalKind";
import { associateLabel } from "../../lib/pepRelation";
import { RISK_PRESENTATION } from "./RiskChip";
import {
  attributionSentence,
  evidenceFooter,
  partyName,
  splitEvidenceSources,
  type SignalEvidenceData,
} from "../../lib/signalEvidence";
import { DISCREPANCY_NOTE_LINK, discrepancyNoteAvailable } from "../../lib/discrepancyNote";
import { recordConsistencyRows } from "../../lib/recordConsistency";
import { sanctionListing } from "../../lib/sanctionListing";
import { RESULT_SHORT, sanctionsOwnershipRows, sanctionsOwnershipText, splitUnsized } from "../../lib/sanctionsOwnership";
import { sourceLabel } from "../../lib/vocab";
import { Button, Icon } from "../ui";

/** Parties shown before "Show the other N". */
const PARTIES_SHOWN = 3;

const CONFIDENCE_WORDS: Record<string, string> = {
  high: "High confidence",
  medium: "Medium confidence",
  low: "Low confidence",
};

interface RecordLinks {
  sourceNames?: Record<string, string>;
  /** Which source ids actually have a card on this report. */
  hasCard?: (sourceId: string) => boolean;
  /** Scroll to (and flash) a source card. */
  onShowSource?: (sourceId: string) => void;
}

export function SignalEvidence({
  lead,
  parties = [],
  sourceNames,
  hasCard,
  onShowSource,
  onDiscrepancyNote,
  onClose,
}: {
  lead: SignalEvidenceData;
  /** Everyone the signal is about, when more than one (`evidenceByParty`). */
  parties?: SignalEvidenceData[];
  /** The discrepancy-report ticket: download the register notes for this
   *  run's disagreements. Rendered under the Records compared table only
   *  when a shown disagreement exists and a handler is given — a saved
   *  report's page passes none. */
  onDiscrepancyNote?: () => void;
  /** Closes the box, where one place owns it (Risk signals). */
  onClose?: () => void;
} & RecordLinks) {
  const [allParties, setAllParties] = useState(false);
  const presentation = RISK_PRESENTATION[lead.signal.code];
  const about = parties.length > 0 ? parties.map((p) => p.signal) : [lead.signal];
  const label = associateLabel(about) ?? presentation?.label ?? lead.signal.code;
  // The chip's own border and text colours, so the box and the chip match.
  const tone = (presentation?.classes ?? "text-oo-burst border-oo-rule")
    .split(" ")
    .filter((c) => c.startsWith("text-") || c.startsWith("border-"))
    .join(" ");
  const confidence = parties.length > 0 ? null : chipConfidence(lead.signal);
  const links = { sourceNames, hasCard, onShowSource };
  const shown = allParties ? parties : parties.slice(0, PARTIES_SHOWN);

  return (
    <div className={`rounded-oo border border-l-4 border-l-current bg-white text-oo-small leading-[1.6] ${tone}`}>
      <div className="flex flex-col gap-2.5 px-3.5 py-3 text-oo-ink">
        <div className="flex items-start justify-between gap-3">
          <p className="flex flex-wrap items-baseline gap-x-2">
            <span className="text-oo-lead font-bold">{label}</span>
            {confidence && <span className="text-oo-meta text-oo-muted">{CONFIDENCE_WORDS[confidence]}</span>}
            {parties.length > 0 && <span className="text-oo-meta text-oo-muted">{parties.length} related parties</span>}
          </p>
          {onClose && (
            <Button variant="ghost" size="sm" className="-mr-2 -mt-1.5 !px-2" aria-label={`Close ${label}`} onClick={onClose}>
              <Icon name="close" size={16} />
            </Button>
          )}
        </div>
        {parties.length > 0 ? (
          <>
            <ul className="flex flex-col">
              {shown.map((party, i) => (
                <li key={i} className={`flex flex-col gap-1.5 py-2.5 ${i === 0 ? "pt-0" : "border-t border-oo-rule"}`}>
                  <p className="flex flex-wrap items-baseline gap-x-2">
                    <span className="font-semibold">{partyName(party.signal)}</span>
                    <span className="text-oo-meta text-oo-muted">
                      {CONFIDENCE_WORDS[chipConfidence(party.signal) ?? ""]}
                    </span>
                  </p>
                  <Finding data={party} {...links} />
                </li>
              ))}
            </ul>
            {parties.length > PARTIES_SHOWN && (
              <Button variant="ghost" size="sm" className="-ml-3 self-start" aria-expanded={allParties} onClick={() => setAllParties((v) => !v)}>
                {allParties ? "Show fewer" : `Show the other ${parties.length - PARTIES_SHOWN}`}
              </Button>
            )}
          </>
        ) : (
          <Finding data={lead} {...links} />
        )}
        <RecordConsistencyTable lead={lead} sourceNames={sourceNames} />
        {onDiscrepancyNote && discrepancyNoteAvailable([lead.signal]) && (
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <Button variant="secondary" size="sm" onClick={onDiscrepancyNote}>
              {DISCREPANCY_NOTE_LINK}
            </Button>
            <span className="text-oo-muted">
              One page per register whose record differs, with where to send it.
            </span>
          </div>
        )}
        <SanctionsOwnershipDetail lead={lead} />
      </div>
    </div>
  );
}

/** What one signal says: its sentence, a listing's dates as rows, who said it
 *  and where the record is. */
function Finding({
  data,
  sourceNames,
  hasCard = () => false,
  onShowSource,
}: { data: SignalEvidenceData } & RecordLinks) {
  const { text, rows } = sanctionListing(data.signal);
  const test = sanctionsOwnershipText(data.signal);
  const headline = test?.headline ?? text;
  // OpenCheck's own arithmetic: its table names the sources the holdings came
  // from, and "reported by one source" would be a claim nobody made.
  const footer = test ? "" : evidenceFooter(data);
  const { linked, named } = splitEvidenceSources(
    data.sourceIds,
    (id) => Boolean(onShowSource) && hasCard(id)
  );
  const attribution = test ? "" : attributionSentence(named, sourceNames);
  return (
    <>
      <p>{headline}</p>
      {rows.length > 0 && (
        <dl className="grid grid-cols-[104px_1fr] gap-x-3 gap-y-1 sm:grid-cols-[150px_1fr]">
          {rows.map((row) => (
            <div key={row.label} className="contents">
              <dt className="text-oo-muted">{row.label}</dt>
              <dd className="m-0 min-w-0 break-words">{row.value}</dd>
            </div>
          ))}
        </dl>
      )}
      {(footer || attribution || linked.length > 0) && (
        <p className="text-oo-muted">
          {[footer, attribution].filter(Boolean).join(" ")}
          {/* One control per source that has a card, rather than one "Show the
              records" that has to guess which of several to open. Each says
              what it does in its own text, so a screen reader announcing the
              buttons alone still gets two actions, not two source names. */}
          {linked.map((id) => (
            <span key={id}>
              {" "}
              <button
                type="button"
                onClick={() => onShowSource?.(id)}
                className="font-medium text-oo-blue underline underline-offset-2 hover:no-underline"
              >
                Show the {sourceLabel(id, sourceNames)} record
              </button>
            </span>
          ))}
        </p>
      )}
    </>
  );
}

/**
 * The per-field table behind a "Records compared" chip (Phase 337).
 *
 * One row per comparison the signal says — field, source A and its value,
 * source B and its value — so a reader can see which two records the
 * sentence is about. Renders nothing for any other signal, and nothing when
 * the evidence carries no rows (two sources, nothing comparable between
 * them: the sentence already says so). Agreements are listed with the
 * disagreements, in the same voice: the table says what was compared, not
 * only what differed.
 */
function RecordConsistencyTable({
  lead,
  sourceNames,
}: {
  lead: SignalEvidenceData;
  sourceNames?: Record<string, string>;
}) {
  const rows = recordConsistencyRows(lead.signal);
  if (rows.length === 0) return null;
  return (
    <table className="mt-2.5 w-full text-oo-meta leading-snug">
      <caption className="sr-only">Records compared, by field</caption>
      <thead>
        <tr className="text-left text-oo-muted">
          <th scope="col" className="pr-3 pb-1 font-medium">Field</th>
          <th scope="col" className="pr-3 pb-1 font-medium">Source</th>
          <th scope="col" className="pr-3 pb-1 font-medium">Value</th>
          <th scope="col" className="pr-3 pb-1 font-medium">Source</th>
          <th scope="col" className="pb-1 font-medium">Value</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr
            key={row.key}
            className={`border-t border-oo-rule align-top ${row.relation === "disagree" ? "font-medium" : ""}`}
          >
            <td className="pr-3 py-1">{row.fieldLabel}</td>
            <td className="pr-3 py-1">{sourceLabel(row.sourceA, sourceNames)}</td>
            <td className="pr-3 py-1">{row.valueA}</td>
            <td className="pr-3 py-1">{sourceLabel(row.sourceB, sourceNames)}</td>
            <td className="py-1">
              {row.valueB}
              {row.relation === "disagree" && (
                <span className="sr-only"> (the two sources differ)</span>
              )}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/**
 * The sanctions 50% test, regime by regime (Phase 342; laid out result first
 * since the ownership-answer ticket).
 *
 * One row per regime and source: the result, the holding, who holds it and the
 * rule applied. Then that this is arithmetic, and the method and the limits
 * behind two headings. Renders nothing for any other signal.
 */
function SanctionsOwnershipDetail({ lead }: { lead: SignalEvidenceData }) {
  const { rows, unsized } = splitUnsized(sanctionsOwnershipRows(lead.signal));
  const text = sanctionsOwnershipText(lead.signal);
  if (rows.length === 0 || !text) return null;
  const sources = [...new Set(rows.map((r) => r.source).filter(Boolean))];
  const single = sources.length === 1;
  // On a phone each row is a block with its own labels; from `sm` a table.
  const cell = "block py-0.5 sm:table-cell sm:border-t sm:border-oo-rule sm:py-1.5 sm:pr-4";
  const heading = "pb-1 pr-4 font-medium";
  return (
    <>
      <table className="block w-full text-oo-small leading-snug sm:table">
        <caption className="sr-only">Sanctions ownership test, by regime and source</caption>
        <thead className="sr-only sm:not-sr-only sm:table-header-group">
          <tr className="text-left text-oo-muted">
            <th scope="col" className={heading}>Regime</th>
            <th scope="col" className={heading}>Result</th>
            <th scope="col" className={heading}>Held by sanctioned parties</th>
            <th scope="col" className={heading}>Who</th>
            <th scope="col" className={heading}>Rule</th>
          </tr>
        </thead>
        <tbody className="block sm:table-row-group">
          {rows.map((row) => (
            <tr key={row.key} className="block border-t border-oo-rule py-1.5 align-top sm:table-row sm:border-0 sm:py-0">
              <td className={`${cell} mr-3 !inline-block font-semibold sm:mr-0 sm:!table-cell`}>{row.regime}</td>
              <td className={`${cell} !inline-block font-semibold sm:!table-cell ${row.result === "meets" ? "text-oo-risk-text" : ""}`}>
                {RESULT_SHORT[row.result] ?? row.resultWords}
                {row.control && (
                  <span className="block font-normal text-oo-muted">
                    Through control, as context only
                  </span>
                )}
                {row.ifConfirmed && (
                  <span className="block font-normal text-oo-muted">
                    Would meet it if a name-only match were confirmed
                  </span>
                )}
              </td>
              <td className={cell}>
                {row.holding}
                {!single && row.source && <span className="block text-oo-muted">{row.source}</span>}
              </td>
              <td className={cell}>{row.holders}</td>
              <td className={`${cell} text-oo-muted`}>
                <span className="sm:hidden">Rule: </span>
                {row.rule}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {(single || unsized.length > 0) && (
        <p className="text-oo-muted">
          {single && `Holdings from ${sources[0]}. `}
          {unsized.map((s) => `${s} also names sanctioned holders but states no share, so on its record alone the test may be met. `)}
        </p>
      )}
      <p>
        This is arithmetic on the records. It does not decide that the company is sanctioned, blocked or frozen.
      </p>
      <div>
        <More title="How the test is worked out">
          {text.method.map((m) => (
            <p key={m}>{m}</p>
          ))}
        </More>
        {text.limits && (
          <More title="What the test does not cover">
            <p>{text.limits}</p>
          </More>
        )}
      </div>
    </>
  );
}

function More({ title, children }: { title: string; children: ReactNode }) {
  return (
    <details className="group border-t border-oo-rule">
      <summary className="flex min-h-[40px] cursor-pointer list-none items-center justify-between gap-2 font-semibold [&::-webkit-details-marker]:hidden">
        {title}
        <Icon name="chevronDown" size={16} className="shrink-0 transition-transform group-open:rotate-180" />
      </summary>
      <div className="flex flex-col gap-2 pb-3 text-oo-muted">{children}</div>
    </details>
  );
}
