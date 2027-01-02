import { useState, type ReactNode } from "react";
import type { DegradedSource, GraphShape, KnowabilityChain, KnowabilityStatement, RiskSignal } from "../../lib/api";
import { networkSummary } from "../../lib/graphShape";
import { coverageCopy } from "../../lib/lookupProgress";
import { answerRows, riskBox, sourceLine, type AnswerRow, type OwnershipAnswer } from "../../lib/ownershipAnswer";
import { tableRows } from "../../lib/ownerComparison";
import { leadPhrase } from "../../lib/signalTally";
import { associateLabel } from "../../lib/pepRelation";
import { RISK_PRESENTATION } from "../risk/RiskChip";
import { Button, Icon, SectionLabel } from "../ui";
import { gapCopy } from "../../lib/gapCopy";
import { useIsPhone } from "../../lib/viewport";
import { KnowabilityBand } from "./KnowabilityBand";
import { OwnerComparisonTable, SourceLink, type OpenedPairs } from "./OwnerComparisonTable";

/**
 * The top of every report: "Who owns and controls it?" (the ownership-answer
 * ticket, 23 Dec 2026; option A of its designs).
 *
 * One sentence, a bar with its key, the source and its date, then how far the
 * chain goes. Every word of it is the backend's (`ownership_answer.py`): fixed
 * templates filled from one named source, never a model. Under it, what the
 * country's register publishes and to whom (`KnowabilityBand`), so the answer
 * is never read without its limits. When a second source names owners, the
 * list is a table with a column for each (`OwnerComparisonTable`); on a phone
 * one line says how they compare and opens it. Beside it, one line
 * each for risk signals and coverage, which are read in full further down.
 * The verdict sentence and the structural signals moved to the start of Risk
 * signals. A report saved before the answer existed has none, and keeps
 * `VerdictStrip` in this place.
 */
export function OwnershipAnswerTop({
  answer,
  riskSignals,
  riskCodes,
  leadParties = 0,
  leadSubject = false,
  degraded,
  sourcesAnswered,
  sourcesApplicable,
  graphShape,
  knowability = null,
  knowabilityChain = null,
  onOpenNetwork,
  onShowSignals,
  onShowDegraded,
  onShowSource,
  sourceCards,
  screening = false,
  gleifAnchor = true,
}: {
  /** Null while the sources are still answering. */
  answer: OwnershipAnswer | null;
  riskSignals: RiskSignal[];
  /** One signal per risk code, in the order Risk signals lists them. */
  riskCodes: RiskSignal[];
  /** Related parties with a possible name-only match: never counted as risk
   *  signals, but said here when there is none, so "no risk signals" does not
   *  hide that there is something to review. */
  leadParties?: number;
  /** One of those parties is the looked-up company, on its own name. */
  leadSubject?: boolean;
  degraded: DegradedSource[];
  sourcesAnswered: number;
  sourcesApplicable: number;
  graphShape?: GraphShape | null;
  /** What the country's register publishes, and to whom: the limits the
   *  answer is given within. Null when the run had no jurisdiction. */
  knowability?: KnowabilityStatement | null;
  knowabilityChain?: KnowabilityChain | null;
  /** Absent on the FullCheck tab: a link to the page the reader is on. */
  onOpenNetwork?: () => void;
  onShowSignals: () => void;
  onShowDegraded: () => void;
  /** Goes to a source's own card, on whichever tab it is. */
  onShowSource?: (sourceId: string) => void;
  /** The sources that have a card to go to. */
  sourceCards?: ReadonlySet<string>;
  screening?: boolean;
  gleifAnchor?: boolean;
}) {
  const rows = answer ? answerRows(answer, riskSignals) : [];
  const barred = rows.some((r) => r.width > 0);
  // What another source says is in its column; the note would say it twice.
  const columns = new Set((answer?.comparison?.columns ?? []).slice(1).map((c) => c.id));
  const notes = (answer?.notes ?? []).filter((n) => !n.source_id || !columns.has(n.source_id));
  const gap = gapCopy(
    new Set(degraded.filter((d) => d.reason !== "truncated").map((d) => d.source_id)).size,
    new Set(degraded.filter((d) => d.reason === "truncated").map((d) => d.check)).size,
  );
  const coverage = coverageCopy({
    answered: sourcesAnswered,
    applicable: sourcesApplicable,
    total: null,
    jurisdiction: null,
    screening,
    anchorAnswered: gleifAnchor,
  });
  const network = onOpenNetwork && networkSummary(graphShape);

  return (
    <section
      id="ownership-answer"
      aria-label="What this check found"
      className="grid scroll-mt-4 grid-cols-1 border-t border-oo-rule lg:grid-cols-[minmax(0,5fr)_minmax(0,3fr)]"
    >
      <div className="flex min-w-0 flex-col gap-2.5 px-4 pt-4 sm:px-7 sm:py-5">
        <SectionLabel as="h2" tone="accent">
          Who owns and controls it?
        </SectionLabel>
        {answer ? (
          <>
            <p className="max-w-[60ch] text-oo-stat font-semibold leading-snug text-oo-ink">{answer.sentence}</p>
            {barred && (
              <div aria-hidden="true" className="flex h-6 gap-0.5 overflow-hidden rounded-oo border border-oo-rule" data-testid="ownership-bar">
                {rows.map((r) => (
                  <span key={r.key} className={`h-full min-w-[3px] ${r.fill}`} style={{ flexGrow: r.width, flexBasis: 0 }} />
                ))}
              </div>
            )}
            <Holders
              answer={answer}
              rows={rows}
              barred={barred}
              riskSignals={riskSignals}
              hasCard={(id) => sourceCards?.has(id) ?? false}
              onShowSource={onShowSource}
            />
            {notes.map((note) => (
              <p key={note.text} className="flex items-start gap-2 text-oo-meta text-oo-muted">
                <Icon name="warning" size={15} className="mt-px shrink-0 text-oo-warn-text" />
                <span>{note.text}</span>
              </p>
            ))}
            {answer.latin_note && <p className="text-oo-meta text-oo-muted">{answer.latin_note}</p>}
          </>
        ) : (
          <p className="text-oo-small text-oo-muted" role="status">
            Reading the ownership records. The answer appears when the sources have replied.
          </p>
        )}
        {knowability && (
          <KnowabilityBand statement={knowability} chain={knowabilityChain} onOpenNetwork={onOpenNetwork} className="mt-1" />
        )}
      </div>

      <div className="flex min-w-0 flex-col gap-3 px-4 pb-4 pt-2.5 sm:px-7 sm:py-5 lg:border-l lg:border-oo-rule lg:px-6">
        {answer && (answer.people || answer.reach?.text || network) && (
          <div className="flex flex-col items-start gap-1">
            <SectionLabel as="h2" className="sr-only sm:not-sr-only">
              How far this goes
            </SectionLabel>
            <p className="text-oo-small text-oo-ink">
              {[answer.people, answer.reach?.text].filter(Boolean).join(" ")}{" "}
              {/* In the sentence on a phone, where a row of its own would push
                  the tabs off the first screen; under it from `sm` up. */}
              {network && (
                <a
                  href="?mode=full"
                  onClick={(e) => {
                    e.preventDefault();
                    onOpenNetwork();
                  }}
                  className="whitespace-nowrap font-semibold text-oo-blue underline underline-offset-2 hover:no-underline sm:mt-1.5 sm:flex sm:items-center sm:gap-1.5"
                >
                  <Icon name="fullcheck" size={16} className="hidden sm:block" />
                  {!answer.reach || answer.holders.length === 0
                    ? "See the network"
                    : answer.reach.complete
                      ? "See the chain"
                      : "Follow the chain"}
                </a>
              )}
            </p>
          </div>
        )}
        <div className="flex flex-col gap-2">
          <SectionLabel as="h2" className="sr-only sm:not-sr-only">
            What else we found
          </SectionLabel>
          <RiskBox codes={riskCodes} leads={leadParties} leadSubject={leadSubject} screening={screening} onClick={onShowSignals} />
          <p className="flex flex-wrap items-center gap-x-3 gap-y-1 text-oo-meta text-oo-muted">
            <span>
              {coverage.answered} of {coverage.applicable} {coverage.applicable === 1 ? "source" : "sources"} answered
            </span>
            {gap && (
              <a
                href="#screening-incomplete"
                onClick={(e) => {
                  e.preventDefault();
                  onShowDegraded();
                }}
                className="inline-flex items-center gap-1 font-semibold text-oo-warn-text underline underline-offset-2 hover:no-underline"
              >
                <Icon name="warning" size={14} className="shrink-0" />
                {gap}
              </a>
            )}
          </p>
        </div>
      </div>
    </section>
  );
}

/**
 * The bar's key: the holders of the source that wrote the sentence, or, when
 * another source names owners too, a table with a column for each. On a phone
 * the table waits behind one line, so the tabs stay near the first screen.
 */
function Holders({
  answer,
  rows,
  barred,
  riskSignals,
  hasCard,
  onShowSource,
}: {
  answer: OwnershipAnswer;
  rows: AnswerRow[];
  barred: boolean;
  riskSignals: RiskSignal[];
  hasCard: (id: string) => boolean;
  onShowSource?: (id: string) => void;
}) {
  const phone = useIsPhone();
  const [comparing, setComparing] = useState(false);
  const [moreOpen, setMoreOpen] = useState(false);
  const [opened, setOpened] = useState<OpenedPairs>(null);
  const comparison = answer.comparison ?? null;
  const several = (comparison?.columns.length ?? 0) > 1;
  const others = comparison?.others ?? [];
  const table = comparison && several && (!phone || comparing);
  // Behind the phone's one line with the table: each line above the tabs
  // pushes them off the first screen.
  const othersShown = several && !table ? [] : others;
  const otherSources = (
    <span data-testid="other-sources">
      {othersShown.map((o) => (
        <span key={o.source_id}>
          <SourceLink id={o.source_id} hasCard={hasCard} onShowSource={onShowSource}>
            {o.label}
          </SourceLink>
          : {o.text}.{" "}
        </span>
      ))}
    </span>
  );

  return (
    <>
      {table ? (
        <OwnerComparisonTable
          comparison={comparison}
          {...tableRows(comparison, rows, riskSignals)}
          swatches={barred}
          moreOpen={moreOpen}
          onMore={() => setMoreOpen((v) => !v)}
          opened={opened}
          onOpen={(pairs) => setOpened((was) => (JSON.stringify(was) === JSON.stringify(pairs) ? null : pairs))}
          renderOwner={(r, swatch) => <HolderName row={r} swatch={swatch} />}
          hasCard={hasCard}
          onShowSource={onShowSource}
        />
      ) : (
        rows.length > 0 && (
          <ul className="flex flex-col gap-1.5">
            {rows.map((r) => (
              <HolderRow key={r.key} row={r} swatch={barred} />
            ))}
          </ul>
        )
      )}
      {!table && (answer.source || othersShown.length > 0) && (
        <p className="text-oo-meta text-oo-muted">
          {answer.source && <SourceLine answer={answer} hasCard={hasCard} onShowSource={onShowSource} />}
          {othersShown.length > 0 && <>{answer.source && ". "}{otherSources}</>}
        </p>
      )}
      {comparison && several && phone && (
        <Button
          variant="secondary"
          aria-expanded={comparing}
          onClick={() => setComparing((v) => !v)}
          className="w-full !justify-between !px-3 text-left !text-oo-small"
        >
          <span className="min-w-0 text-oo-ink">{comparing ? "Every source is shown" : comparison.summary}</span>
          <span className="flex shrink-0 items-center gap-1 font-semibold">
            {comparing ? "Show one source" : "Compare"}
            <Icon name="chevronDown" size={14} className={comparing ? "rotate-180" : ""} />
          </span>
        </Button>
      )}
      {table && othersShown.length > 0 && <p className="text-oo-meta text-oo-muted">{otherSources}</p>}
    </>
  );
}

/** "UK Companies House, record dated 16 May 2016", its name the way to its card. */
function SourceLine({
  answer,
  hasCard,
  onShowSource,
}: {
  answer: OwnershipAnswer;
  hasCard: (id: string) => boolean;
  onShowSource?: (id: string) => void;
}) {
  const src = answer.source;
  if (!src) return null;
  const [before, after] = sourceLine(answer).split(src.label);
  return (
    <>
      {before}
      <SourceLink id={src.id} hasCard={hasCard} onShowSource={onShowSource} className="font-semibold">
        {src.label}
      </SourceLink>
      {after}
    </>
  );
}

/** One line of the bar's key: the holder, what is known of them, the share. */
function HolderRow({ row, swatch }: { row: AnswerRow; swatch: boolean }) {
  return (
    <li className="flex items-start gap-2.5 text-oo-small text-oo-ink">
      <HolderName row={row} swatch={swatch} />
      {row.text && <span className="shrink-0 font-semibold tabular-nums">{row.text}</span>}
    </li>
  );
}

/** The holder and what is known of them, beside the bar's colour for them. A
 *  holder the bar does not draw has an empty square. */
function HolderName({ row, swatch }: { row: Omit<AnswerRow, "text" | "width">; swatch: boolean }): ReactNode {
  return (
    <span className="flex min-w-0 flex-1 items-start gap-2.5 text-oo-small text-oo-ink">
      {swatch && (
        <span
          aria-hidden="true"
          className={`mt-1 h-3 w-3 shrink-0 rounded-[3px] border ${row.fill ? `border-oo-ink/15 ${row.fill}` : "border-dashed border-oo-muted"}`}
        />
      )}
      <span className="flex min-w-0 flex-1 flex-wrap items-baseline gap-x-2">
        <span className={`min-w-0 break-words ${row.holder ? "font-semibold" : ""}`}>{row.label}</span>
        {row.country && <span className="text-oo-meta text-oo-muted">{row.country}</span>}
        {row.sanctioned && <SanctionedTag />}
        {row.detail && <span className="text-oo-meta text-oo-muted">{row.detail}</span>}
      </span>
    </span>
  );
}

/** A party on a sanctions list, in the Sanctioned chip's own colours. */
export function SanctionedTag({ className = "" }: { className?: string }) {
  const { label, classes } = RISK_PRESENTATION.SANCTIONED;
  return (
    <span className={`inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded-full border px-2 text-oo-meta font-medium ${classes} ${className}`.trim()}>
      <span aria-hidden="true">●</span>
      {label}
    </span>
  );
}

/** Risk signals in one line, and the way to them. */
function RiskBox({
  codes,
  leads,
  leadSubject,
  screening,
  onClick,
}: {
  codes: RiskSignal[];
  leads: number;
  leadSubject: boolean;
  screening: boolean;
  onClick: () => void;
}) {
  const box =
    screening && codes.length === 0
      ? { count: "Risk signals", detail: "Still checking" }
      : riskBox(codes.map((s) => associateLabel([s]) ?? RISK_PRESENTATION[s.code]?.label ?? s.code));
  const found = codes.length > 0;
  const count = found && screening ? `${box.count} so far` : box.count;
  const detail = !found && !screening && leads > 0 ? `${leadPhrase(leads, leadSubject)} to review` : box.detail;
  return (
    <a
      href="#risk-signals"
      onClick={(e) => {
        e.preventDefault();
        onClick();
      }}
      className={`flex min-h-[44px] items-center justify-between gap-3 rounded-oo border px-3.5 py-2 text-oo-small transition-colors ${
        found
          ? "border-oo-risk-tintBorder bg-oo-risk-bg/50 text-oo-risk-text hover:bg-oo-risk-bg"
          : "border-oo-rule bg-oo-bg text-oo-burst hover:bg-oo-soft"
      }`}
    >
      <span className="min-w-0">
        <span className="block font-bold">{count}</span>
        <span className="block">{detail}</span>
      </span>
      <Icon name="chevronRight" size={16} className="shrink-0" />
    </a>
  );
}
