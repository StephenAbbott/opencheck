import { useId, useState } from "react";
import { CONFIDENCE_GLYPH, CONFIDENCE_LABEL } from "../ui/Chip";
import { SignalEvidence } from "./SignalEvidence";
import type { RiskSignal } from "../../lib/api";
import { signalSourceIds, type SignalEvidenceData } from "../../lib/signalEvidence";
import { sourceList } from "../../lib/vocab";
import { associateLabel } from "../../lib/pepRelation";
import { chipConfidence } from "../../lib/signalKind";

/** The quiet slate every *context* chip wears (kind="context") — structural
 *  information, never a warning. One string so the three cannot drift. */
const CONTEXT_CLASSES = "bg-slate-50 text-slate-700 border-slate-200";

/** The strong rose the sanction-control family wears (Phase 342: shared, so
 *  the computed 50% test and the publisher's own control topic match). */
const SANCTION_CONTROL_CLASSES = "bg-rose-100 text-rose-800 border-rose-400 font-semibold";

/**
 * Map a risk signal code to a colour palette + short display label.
 * Codes are stable strings from the backend ``opencheck.risk`` module.
 */
export const RISK_PRESENTATION: Record<
  string,
  { label: string; classes: string }
> = {
  PEP: {
    label: "PEP",
    classes: "bg-violet-50 text-violet-700 border-violet-200",
  },
  SANCTIONED: {
    label: "Sanctioned",
    classes: "bg-rose-50 text-rose-700 border-rose-200",
  },
  // Slate, not rose and not amber. OpenSanctions' own label for the
  // `sanction.counter` topic, and deliberately outside the sanctions colour
  // ramp: a Russian MFA retaliation listing is a fact about the listing
  // regime as much as about the person, and rendering it red made a
  // counter-designation indistinguishable from an OFAC one.
  COUNTER_SANCTIONED: {
    label: "Counter-sanctioned",
    classes: "bg-slate-100 text-slate-700 border-slate-300",
  },
  SANCTIONED_SECURITY: {
    label: "Sanctioned securities",
    classes: "bg-rose-50 text-rose-700 border-rose-300 font-semibold",
  },
  // Label mirrors OpenSanctions' own display name for the `sanction.control`
  // topic, so a user cross-checking a record on opensanctions.org sees the
  // same words in both tools.
  SANCTIONS_CONTROLLED: {
    label: "Sanction ownership or control",
    classes: SANCTION_CONTROL_CLASSES,
  },
  // Phase 342: the sanctions 50% rule, computed by OpenCheck per regime from
  // designated parties' stated shareholdings. The darker sanction-control
  // rose — it is about ownership by designated parties — and a label that
  // names a test, never "Sanctioned". The context variant is slate.
  SANCTIONS_OWNERSHIP_TEST: {
    label: "Sanctions 50% test met",
    classes: SANCTION_CONTROL_CLASSES,
  },
  SANCTIONS_OWNERSHIP_TEST_POSSIBLE: {
    label: "Sanctions 50% test: may meet",
    classes: CONTEXT_CLASSES,
  },
  SANCTIONS_LINKED: {
    label: "Sanctions-linked",
    classes: "bg-amber-50 text-amber-800 border-amber-300",
  },
  DEBARMENT: {
    label: "Debarred",
    classes: "bg-orange-100 text-orange-900 border-orange-400 font-semibold",
  },
  // The subject's own OpenSanctions record, matched on its LEI (never a name
  // match, never a branch's record). A crime topic is a finding against the
  // company and wears the risk tier; a regulator's action or warning is
  // context — the record does not grade it — and wears the context slate.
  CRIME_RECORD: {
    label: "Crime record",
    classes: "bg-oo-risk-bg text-oo-risk-text border-oo-risk-border",
  },
  REGULATORY_ACTION: {
    label: "Regulatory action",
    classes: CONTEXT_CLASSES,
  },
  REGULATORY_WARNING: {
    label: "Regulator warning",
    classes: CONTEXT_CLASSES,
  },
  // Export-control family (Phase 118). Labels mirror OpenSanctions' own
  // display names for the topics ("Export controlled", "Export
  // control-linked", "Trade risk") — same cross-check rationale as
  // SANCTIONS_CONTROLLED above. No suppression within the family: upstream
  // declares no superset relationship among the export topics.
  EXPORT_CONTROLLED: {
    label: "Export controlled",
    classes: "bg-rose-100 text-rose-800 border-rose-400 font-semibold",
  },
  EXPORT_CONTROL_LINKED: {
    label: "Export control-linked",
    classes: "bg-amber-50 text-amber-800 border-amber-300",
  },
  EXPORT_RISK: {
    label: "Trade risk",
    classes: "bg-orange-50 text-orange-800 border-orange-300",
  },
  OFFSHORE_LEAKS: {
    label: "Offshore leaks",
    classes: "bg-amber-50 text-amber-800 border-amber-200",
  },
  OPAQUE_OWNERSHIP: {
    label: "Opaque ownership",
    classes: "bg-slate-100 text-slate-700 border-slate-300",
  },
  // Context, not risk (kind="context") — a *permitted* GLEIF Level 2
  // reporting exception (NATURAL_PERSONS, NO_KNOWN_PERSON, NON_CONSOLIDATING,
  // NO_LEI). Same quiet slate family as NON_EU_JURISDICTION: it must read as
  // structural information, never as a warning. The NON_PUBLIC family of
  // exceptions fires OPAQUE_OWNERSHIP instead.
  GLEIF_REPORTING_EXCEPTION: {
    label: "GLEIF parent exception",
    classes: CONTEXT_CLASSES,
  },
  TRUST_OR_ARRANGEMENT: {
    label: "Trust / arrangement",
    classes: "bg-indigo-50 text-indigo-700 border-indigo-200",
  },
  // Context, not risk (kind="context"). Deliberately slate rather than
  // orange: it must not read as a warning, and it must not share a palette
  // with STATE_CONTROLLED, which is a different kind of claim entirely.
  NON_EU_JURISDICTION: {
    label: "Outside EU/EEA",
    classes: CONTEXT_CLASSES,
  },
  // Context, not risk (Phase 337 — Phase D of the record-consistency plan).
  // "Records compared", never "Conflict": the chip names what was done, not
  // a verdict. The sentence says how many sources describe the entity, what
  // they agree on and each disagreement with both values; the expansion adds
  // the per-field table (SignalEvidence → RecordConsistencyTable). Only
  // comparisons that passed the measured /consistencystats gate are in it.
  RECORD_CONSISTENCY: {
    label: "Records compared",
    classes: CONTEXT_CLASSES,
  },
  // Context, not risk (the early-filing ticket, 16 Dec 2026): Companies House
  // shows an officer or PSC whose identity verification statement is past the
  // register's due date. Common (15% of active private limited companies had
  // a PSC in this state when measured), so never a warning colour.
  IDENTITY_VERIFICATION_OVERDUE: {
    label: "Identity verification overdue",
    classes: CONTEXT_CLASSES,
  },
  // Context, not risk (the default-address ticket, 30 Dec 2026): the registered
  // office is Companies House's own default address. Not proof of wrongdoing.
  REGISTERED_OFFICE_DEFAULT_ADDRESS: {
    label: "Registered office at default address",
    classes: CONTEXT_CLASSES,
  },
  // Context, not risk (the shared-address ticket, 30 Dec 2026): 100 or more
  // live companies on the register have this address. Common: about four in ten
  // Irish and a third of UK companies with an LEI.
  SHARED_ADDRESS: {
    label: "Shared registered address",
    classes: CONTEXT_CLASSES,
  },
  // Context, not risk (Phase 273): subsidiaries in FATF- or EU-listed
  // jurisdictions (the EU tax list too, since Phase 319). Until Phase 273 they fired the red list chips themselves,
  // worded as the company's ownership chain.
  SUBSIDIARY_LISTED_JURISDICTION: {
    label: "Subsidiaries in listed jurisdictions",
    classes: CONTEXT_CLASSES,
  },
  STATE_CONTROLLED: {
    label: "State-controlled",
    classes: "bg-orange-50 text-orange-700 border-orange-200",
  },
  // Context, not risk (the state-shareholder ticket, 24 Dec 2026): a state
  // above the company that no source shows with 50% or a control right, or
  // whose share no source states. Only STATE_CONTROLLED says "controlled".
  STATE_SHAREHOLDER: {
    label: "State shareholder",
    classes: CONTEXT_CLASSES,
  },
  STATE_OWNERSHIP_UNSTATED: {
    label: "State ownership, share not stated",
    classes: CONTEXT_CLASSES,
  },
  NOMINEE: {
    label: "Nominee",
    classes: "bg-fuchsia-50 text-fuchsia-700 border-fuchsia-200",
  },
  // Phase 272: no "≥3" in the label — the count is in the summary, and no
  // regime sets the bar. Two or more intermediate layers fire the chip.
  COMPLEX_OWNERSHIP_LAYERS: {
    label: "Layered ownership",
    classes: "bg-sky-50 text-sky-700 border-sky-200",
  },
  // Retired in Phase 272: the consultation-draft AMLA composite, dropped from
  // the final draft RTS. Never emitted now; kept so a saved report or batch
  // row from before still renders, quietly and saying what it was.
  COMPLEX_CORPORATE_STRUCTURE: {
    label: "Complex structure (withdrawn draft rule)",
    classes: CONTEXT_CLASSES,
  },
  POSSIBLE_OBFUSCATION: {
    label: "Opacity with layering (advisory)",
    classes: "bg-yellow-50 text-yellow-800 border-yellow-300",
  },
  RELATED_PEP: {
    label: "Related PEP",
    classes: "bg-violet-50 text-violet-700 border-violet-300",
  },
  // Context, not risk (Phase 247): politically exposed only by virtue of a
  // role at this company — the board of a state company screened as its own
  // PEPs. Same quiet slate as the other context chips, never the PEP violet.
  RELATED_PEP_SUBJECT_ROLE: {
    label: "PEP by virtue of this role",
    classes: CONTEXT_CLASSES,
  },
  // Context: a PEP whose role here the company's register has ended, or does
  // not name them in (backend `register_roles.py`).
  RELATED_PEP_NOT_CURRENT: {
    label: "PEP, not a current officer",
    classes: CONTEXT_CLASSES,
  },
  // Context (the AMLA joint-BO ticket): a co-owner of an entity with a
  // corroborated PEP. Quiet slate, never the PEP violet.
  JOINT_BO_WITH_PEP: {
    label: "Joint beneficial owner with a PEP",
    classes: CONTEXT_CLASSES,
  },
  // Context: an investor will not hold the company. Never the debarment orange.
  INVESTOR_EXCLUSION: {
    label: "Investor exclusion",
    classes: CONTEXT_CLASSES,
  },
  RELATED_INVESTOR_EXCLUSION: {
    label: "Related investor exclusion",
    classes: CONTEXT_CLASSES,
  },
  // Context: a campaign or research group's list. Never the trade-risk orange.
  TRADE_RISK_REPORTED: {
    label: "Reported trade risk",
    classes: CONTEXT_CLASSES,
  },
  RELATED_TRADE_RISK_REPORTED: {
    label: "Related reported trade risk",
    classes: CONTEXT_CLASSES,
  },
  RELATED_SANCTIONED: {
    label: "Related sanctioned",
    classes: "bg-rose-50 text-rose-700 border-rose-300 font-semibold",
  },
  RELATED_COUNTER_SANCTIONED: {
    label: "Related counter-sanctioned",
    classes: "bg-slate-100 text-slate-700 border-slate-300",
  },
  RELATED_SANCTIONS_CONTROLLED: {
    label: "Related sanction ownership or control",
    classes: "bg-rose-100 text-rose-800 border-rose-400 font-semibold",
  },
  RELATED_SANCTIONS_LINKED: {
    label: "Related sanctions-linked",
    classes: "bg-amber-50 text-amber-800 border-amber-300",
  },
  RELATED_DEBARMENT: {
    label: "Related debarred",
    classes: "bg-orange-50 text-orange-800 border-orange-300",
  },
  RELATED_EXPORT_CONTROLLED: {
    label: "Related export controlled",
    classes: "bg-rose-100 text-rose-800 border-rose-400 font-semibold",
  },
  RELATED_EXPORT_CONTROL_LINKED: {
    label: "Related export control-linked",
    classes: "bg-amber-50 text-amber-800 border-amber-300",
  },
  RELATED_EXPORT_RISK: {
    label: "Related trade risk",
    classes: "bg-orange-50 text-orange-800 border-orange-300",
  },
  FATF_BLACK_LIST: {
    label: "FATF black list",
    classes: "bg-red-100 text-red-800 border-red-400 font-semibold",
  },
  EU_HIGH_RISK_THIRD_COUNTRY: {
    label: "EU high-risk country",
    classes: "bg-red-50 text-red-800 border-red-300 font-semibold",
  },
  FATF_GREY_LIST: {
    label: "FATF grey list",
    classes: "bg-orange-50 text-orange-800 border-orange-400",
  },
  // Phase 319: Annex I of the EU list of non-cooperative jurisdictions for
  // tax purposes. A risk chip, but a tax-governance list with no AML
  // enhanced-due-diligence obligation — so its own cyan token tier, outside
  // the rose/red/orange ramp the AML lists wear (RiskChip.test pins that).
  EU_TAX_NON_COOPERATIVE: {
    label: "EU tax list",
    classes: "bg-oo-taxlist-bg text-oo-taxlist-text border-oo-taxlist-border",
  },
};

/** Re-export, not a second copy. Phase 122 introduced CONFIDENCE_GLYPH in
 *  `ui/Chip.tsx` while this map stayed put, so the app had two definitions of
 *  the same three glyphs and only one of them carried the prose meaning. */
export { CONFIDENCE_GLYPH as CONFIDENCE_DOT } from "../ui/Chip";

export function rank(confidence: string): number {
  return confidence === "high" ? 3 : confidence === "medium" ? 2 : 1;
}

/**
 * A chip, and — where nothing else owns the explanation — the box under it.
 *
 * Three modes, in order of preference:
 *
 * - **Selectable** (`onSelect` given). The chip is a control in a set and
 *   renders no box of its own; the section it lives in shows one
 *   `SignalEvidence` for whichever chip is selected. This is the Risk signals
 *   section, where a per-chip box meant the reader could have two boxes open
 *   saying the same kind of sentence in two different styles.
 * - **Self-expanding** (the default). For chips scattered outside a section
 *   that could hold a box — the verdict strip, a source card, the graph
 *   legend. The box is the same `SignalEvidence` component, so an expansion
 *   here and the section's box are one design rather than two.
 * - **Static** (`interactive={false}`). The summary follows the label as
 *   screen-reader-only text and there is nothing to activate.
 *
 * **Name and description are kept apart** (Phase 160). Phase 124 put the
 * summary sentence inside the button so that activating it was not the only
 * way to learn what it was about; but text inside a button *is* its
 * accessible name, so each chip announced as a 300-character paragraph —
 * "high confidence: Related PEP. Jane Holl Lute, a director, matches a
 * politically exposed person record… Source: OpenSanctions." — and the same
 * chip is rendered in the verdict strip and again in the Risk signals
 * section, so a screen-reader user tabbing the page heard every paragraph
 * twice. The name is now the glyph's confidence word and the label; the
 * sentence is an `aria-describedby` description, which assistive technology
 * reads after the name on focus and which a reader can skip. Same words,
 * same order, one level down.
 *
 * A self-expanded chip claims **no corroboration**: it knows one signal, and
 * "Reported by one source" would be a claim about the whole check made by a
 * component that has seen one row of it. It names its own source and stops.
 */
export function RiskChip({
  signal,
  compact = false,
  interactive = true,
  selected = false,
  onSelect,
  group,
}: {
  signal: RiskSignal;
  /** Phase 250: every instance of this code the chip stands for, `signal`
   *  among them. Two or more draws "×N" and opens evidence for each one. */
  group?: RiskSignal[];
  compact?: boolean;
  interactive?: boolean;
  /** Selectable mode: whether this chip is the one being explained. */
  selected?: boolean;
  /** Selectable mode: hand the selection to the section that owns the box. */
  onSelect?: (signal: RiskSignal) => void;
}) {
  const [open, setOpen] = useState(false);
  const descriptionId = useId();
  const presentation =
    RISK_PRESENTATION[signal.code] ?? {
      label: signal.code,
      classes: "bg-slate-100 text-slate-700 border-slate-200",
    };
  const padding = compact
    ? "px-2 py-0.5 text-oo-meta font-medium"
    : "px-3 py-1 text-oo-small font-semibold";
  // Phase 124: `title` is gone from both branches. It was the only carrier of
  // `signal.summary` on the interactive chip — a screen-reader user who did
  // not activate the button heard the label and nothing else — and it leaked
  // the raw `source_id/hit_id` pair as prose. Phase 160: the summary is the
  // control's *description*, not part of its name (see the component note).
  // The element it points at is `hidden` — a description is computed from a
  // referenced element whether or not it is rendered, and a visible-to-AT
  // copy in the document would be read a second time in browse mode, which
  // is the duplication this exists to remove.
  const count = group && group.length > 1 ? group.length : 1;
  const described =
    count > 1 ? `${count} instances. ${group!.map(describedText).join(" ")}` : describedText(signal);
  const description = <span id={descriptionId} hidden>{described}</span>;
  // Structural context draws no confidence glyph (`chipConfidence`).
  const confidence = chipConfidence(signal);
  const chipContent = (
    <>
      {confidence && (
        <>
          <span aria-hidden className="text-oo-meta">{CONFIDENCE_GLYPH[confidence] ?? "•"}</span>
          <span className="sr-only">{CONFIDENCE_LABEL[confidence] ?? confidence}: </span>
        </>
      )}
      <span>{associateLabel(group ?? [signal]) ?? presentation.label}</span>
      {count > 1 && (
        <>
          <span aria-hidden className="tabular-nums">×{count}</span>
          <span className="sr-only">, {count} instances</span>
        </>
      )}
    </>
  );

  if (!interactive) {
    // Not a control, so there is no name to keep short: the summary is read
    // once, in document order, after the label — unless it *is* the label
    // (the example picker passes the label as the summary), in which case
    // repeating it says nothing.
    return (
      <span
        className={`inline-flex items-center gap-1.5 border rounded-full shadow-sm ${padding} ${presentation.classes}`}
      >
        {chipContent}
        {described !== presentation.label && <span className="sr-only">{described}</span>}
      </span>
    );
  }

  // Selectable: the section owns the box, so the chip is a pressed/unpressed
  // control and nothing more. `aria-pressed` rather than `aria-expanded` —
  // there is no region under *this* control to expand, and announcing one
  // would send a screen-reader user looking for it.
  if (onSelect) {
    return (
      <>
        <button
          type="button"
          aria-pressed={selected}
          aria-describedby={descriptionId}
          onClick={() => onSelect(signal)}
          className={`inline-flex items-center gap-1.5 border rounded-full shadow-sm ${padding} ${presentation.classes} ${
            selected ? "ring-2 ring-oo-navy/40 ring-offset-1" : ""
          }`}
        >
          {chipContent}
        </button>
        {description}
      </>
    );
  }

  return (
    <>
      <button
        type="button"
        aria-expanded={open}
        aria-describedby={descriptionId}
        onClick={() => setOpen((v) => !v)}
        className={`inline-flex items-center gap-1.5 border rounded-full shadow-sm ${padding} ${presentation.classes}`}
      >
        {chipContent}
      </button>
      {/* The chip's own text is the rule that fired; the summary is why.
          Activating the control must not be the only way to learn what it
          is about — so the why is its description, reachable on focus. */}
      {description}
      {open && (
        <span className="basis-full">
          {count > 1 ? (
            group!.map((g, i) => <SignalEvidence key={i} lead={chipEvidence(g)} />)
          ) : (
            <SignalEvidence lead={chipEvidence(signal)} />
          )}
        </span>
      )}
    </>
  );
}

/**
 * What a chip says about itself beyond its label: the summary sentence and,
 * when the signal names one, its source. This is the chip's accessible
 * description — never part of its name.
 */
export function describedText(signal: RiskSignal): string {
  const ids = signalSourceIds(signal);
  if (ids.length === 0) return signal.summary;
  const label = ids.length === 1 ? "Source" : "Sources";
  return `${signal.summary} ${label}: ${sourceList(ids)}.`;
}

/**
 * The `SignalEvidenceData` shape for a chip that has only itself.
 *
 * `sourceCount: 0` on purpose — see the note on the component above. The
 * source still goes in `sourceIds`, so the box names it.
 */
export function chipEvidence(signal: RiskSignal): SignalEvidenceData {
  return {
    signal,
    sourceCount: 0,
    sourceIds: signalSourceIds(signal),
    checkedAt: null,
  };
}
