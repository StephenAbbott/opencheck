import { useCallback, useMemo } from "react";
import { isRegisterSubject } from "../../lib/registerSubject";
import { leadPhrase } from "../../lib/signalTally";
import type {
  BodsBreakdown,
  CrossSourceLink,
  OpenAlephScreeningMatch,
  PossiblySameEntity,
  Form13fPayload,
  PrimaryListing,
  RiskSignal,
  SavedReport,
  SourceHit,
  SourceInfo,
  SourceLiveness,
  SubjectProfile,
} from "../../lib/api";
import { notCoveredLine, otherTabLine, type DisclosureStatusPayload } from "../../lib/disclosureStatus";
import { identityBandContents } from "../../lib/identifierBadge";
import { coverageCopy, type SettledCount } from "../../lib/lookupProgress";
import { scrollBehavior } from "../../lib/motion";
import type { PanelError, PanelId } from "../../lib/panelErrors";
import { contributingSourceIds, evidenceByParty, evidenceForCode } from "../../lib/signalEvidence";
import { leadsEligible } from "../../lib/leads";
import { ageAndSectorRows, profileRows } from "../../lib/subjectProfile";
import type { OwnershipAnswer } from "../../lib/ownershipAnswer";
import { useIsPhone } from "../../lib/viewport";
import { sourceLabel } from "../../lib/vocab";
import { ExportPanel } from "../export/ExportPanel";
import { RiskChip } from "../risk/RiskChip";
import { SignalEvidence } from "../risk/SignalEvidence";
import { SectionHeading, SectionLabel as Eyebrow } from "../ui";
import { NoteRow, NotesProvider, ShowAllNotes } from "../ui/Note";
import ConfidenceLegend from "../ui/ConfidenceLegend";
import NotedSection from "../ui/NotedSection";
import PanelSection, { PanelCard } from "../ui/PanelSection";
import { BackToComparison, type ArrivedSource } from "./BackToComparison";
import { CrossSourceIdentifiersTable } from "./CrossSourceIdentifiersTable";
import { ModeBlurb } from "./ModeTabs";
import { NarrativePanel, type ReportExportPayload } from "./NarrativePanel";
import { AmlrSection } from "./AmlrSection";
import { OwnershipDiagram } from "./OwnershipDiagram";
import { OpenAlephArchiveMatches } from "./OpenAlephArchiveMatches";
import { PossiblySameTable } from "./PossiblySameTable";
import { RetiredLeiLeads } from "./RetiredLeiLeads";
import { SecuritiesSection } from "./SecuritiesSection";
import { InstitutionalShareholdersSection } from "./InstitutionalShareholdersSection";
import { SkeletonSourceCard, SourceBucketCard, type SourceBucket } from "./SourceBucketCard";
import { PaidSourceCards } from "./PaidSourceCards";
import type { OnDemandSource, PendingSource } from "../../lib/paidSources";

/**
 * The QuickCheck tab — the subject screened on its own: the summary, the risk
 * signals, "Is this the right company?", what each source said, securities
 * and the export panel.
 *
 * Moved out of App.tsx in Phase 246 and loaded lazily, like the other five
 * modes. Its JSX is unchanged; the memos that only it read (the identity
 * band's profile rows, GLEIF's mapped identifiers and children count, the
 * per-hit risk index, the selected signal's evidence) moved with it. The
 * state stays in App — the selected chip and the identity band's open state
 * are reset by a new lookup, and a lazy panel remounts on every mode switch.
 */
export default function QuickCheckPanel({
  lei,
  legalName,
  jurisdiction,
  streaming,
  sourceNames,
  sources = [],
  registryTotal,
  hits,
  riskSignals,
  riskCodes,
  leadCodes = [],
  leadParties = 0,
  leadSubject = false,
  contextCodes,
  sourceLiveness,
  selectedSignalCode,
  onSelectSignal,
  subjectProfile,
  crossSourceLinks,
  possiblySame,
  identityOpen,
  onIdentityToggle,
  cddBuckets,
  esgBuckets,
  pendingCddSources,
  answeredNoRecord,
  applicableCount,
  answeredApplicable,
  settled,
  bodsCountMap,
  bodsBreakdownMap,
  oaScreening,
  primaryListing,
  form13f = null,
  disclosureStatus = null,
  esgSourceIds,
  arrivedSource = null,
  onBackToOwners,
  savedReport,
  savedNarrative,
  onExportPayload,
  onRetrySource,
  retryingSources,
  onDemandSources = [],
  pendingSources = {},
  onPanelError,
  onPanelRecovered,
  onDiscrepancyNote,
  ownershipAnswer = null,
  verdict = null,
  retriedNote = null,
  screeningNote = null,
  onOpenNetwork,
}: {
  lei: string;
  legalName: string | null;
  jurisdiction: string | null;
  streaming: boolean;
  sourceNames: Record<string, string>;
  /** GET /sources: what each source is, for its card's note. */
  sources?: readonly SourceInfo[];
  registryTotal: number | null;
  hits: SourceHit[];
  riskSignals: RiskSignal[];
  riskCodes: RiskSignal[];
  /** Codes whose every instance is a name-only lead (lib/signalTally.ts). */
  leadCodes?: RiskSignal[];
  /** Related parties with a name-only lead — the verdict's count. */
  leadParties?: number;
  /** One of those parties is the looked-up company, on its own name. */
  leadSubject?: boolean;
  contextCodes: RiskSignal[];
  sourceLiveness: Record<string, SourceLiveness>;
  selectedSignalCode: string | null;
  onSelectSignal: (code: string | null) => void;
  subjectProfile: SubjectProfile | null;
  crossSourceLinks: CrossSourceLink[];
  possiblySame: PossiblySameEntity[];
  identityOpen: boolean;
  onIdentityToggle: (open: boolean) => void;
  cddBuckets: SourceBucket[];
  esgBuckets: SourceBucket[];
  pendingCddSources: string[];
  answeredNoRecord: string[];
  applicableCount: number;
  answeredApplicable: number;
  settled: SettledCount;
  bodsCountMap: Record<string, number>;
  bodsBreakdownMap: Record<string, BodsBreakdown>;
  oaScreening: OpenAlephScreeningMatch[];
  primaryListing: PrimaryListing | null;
  /** Phase 336: the frozen `form13f` event. */
  form13f?: Form13fPayload | null;
  /** What each source says about the owners: a chip per ownership source's
   *  card, and one line naming the rest. Frozen with the run. */
  disclosureStatus?: DisclosureStatusPayload | null;
  /** Sources whose card is on the Climate & ESG tab, not here. Their
   *  disclosure status is said on one line under the cards. */
  esgSourceIds?: ReadonlySet<string>;
  /** The source the owners table sent the reader to, and the way back. */
  arrivedSource?: ArrivedSource | null;
  onBackToOwners?: () => void;
  savedReport: SavedReport | null;
  savedNarrative: ReportExportPayload | null;
  onExportPayload: (payload: ReportExportPayload) => void;
  /** Absent for a company checked by its register number: /lookup-source is
   *  keyed on an LEI. */
  onRetrySource?: (sourceId: string) => void;
  retryingSources: Set<string>;
  /** Step 6 of the "OpenCheck Out" ticket: sources this instance asks only
   *  when the reader presses Fetch, and sources waiting on an order. */
  onDemandSources?: readonly OnDemandSource[];
  pendingSources?: Readonly<Record<string, PendingSource>>;
  onPanelError: (e: PanelError) => void;
  onPanelRecovered: (panel: PanelId) => void;
  /** The discrepancy-report ticket: the link under the Records compared
   *  evidence. Absent on a saved report. */
  onDiscrepancyNote?: () => void;
  /** The run's answer to "Who owns and controls it?"; its diagram is drawn
   *  here. Null on a report saved before the answer existed. */
  ownershipAnswer?: OwnershipAnswer | null;
  /** The verdict sentence, which opens Risk signals. Null where the report's
   *  top already prints it (`VerdictStrip`). */
  verdict?: string | null;
  /** Said under the verdict once a source has been retried on its own. */
  retriedNote?: string | null;
  /** Said until every screen has answered (`lib/screeningProgress.ts`). While
   *  it is set the signals are the ones found so far, and none is no result. */
  screeningNote?: string | null;
  /** Switches the report to FullCheck. */
  onOpenNetwork?: () => void;
}) {
  const phone = useIsPhone();
  // Sources whose job does not include owners, named once under the cards.
  const disclosureNotCovered = notCoveredLine(disclosureStatus, (id) =>
    sourceLabel(id, sourceNames),
  );
  // Ownership sources whose card is on the Climate & ESG tab (Climate
  // TRACE), with what each said, so QuickCheck still names every answer.
  const disclosureOtherTab = otherTabLine(
    disclosureStatus,
    new Set([...(esgSourceIds ?? []), ...esgBuckets.map((b) => b.sourceId)]),
    (id) => sourceLabel(id, sourceNames),
  );
  // The identity band's profile rows (Phase 154) — derived once per profile.
  const profileRowsForBand = useMemo(
    () => profileRows(subjectProfile, sourceNames),
    [subjectProfile, sourceNames],
  );
  // Company age, public contracts and extractives: facts AMLA's draft risk
  // factor guidelines name, shown open under Risk signals rather than in
  // the identity band, which is closed on arrival (Stephen, 19 Dec 2026).
  const ageAndSector = useMemo(
    () => ageAndSectorRows(subjectProfile, sourceNames),
    [subjectProfile, sourceNames],
  );

  // Extract GLEIF LEI Mapping identifiers from the GLEIF hit's raw attributes.
  // These are published by the GLEIF LEI Mapping programme (GODIN) and are not
  // surfaced through cross_source_links because they don't require corroboration
  // from a second source — GLEIF is the authoritative bridge.
  const gleifMappedIds = useMemo<{ scheme: string; value: string }[]>(() => {
    const gleifHit = hits.find((h) => h.source_id === "gleif");
    if (!gleifHit) return [];
    const attrs = (gleifHit.raw as Record<string, unknown>) ?? {};
    const result: { scheme: string; value: string }[] = [];
    const ocid = attrs["ocid"];
    if (ocid && typeof ocid === "string")
      result.push({ scheme: "OpenCorporates ID", value: ocid });
    const bic = attrs["bic"];
    if (bic) {
      const bicVal = Array.isArray(bic) ? bic[0] : bic;
      if (typeof bicVal === "string") result.push({ scheme: "BIC (ISO 9362)", value: bicVal });
    }
    const mic = attrs["mic"];
    if (mic) {
      const micVal = Array.isArray(mic) ? mic[0] : mic;
      if (typeof micVal === "string") result.push({ scheme: "MIC (ISO 10383)", value: micVal });
    }
    const spglobal = attrs["spglobal"];
    if (spglobal) {
      const spVal = Array.isArray(spglobal) ? spglobal[0] : spglobal;
      if (typeof spVal === "string") result.push({ scheme: "S&P CIQ Company ID", value: spVal });
    }
    return result;
  }, [hits]);

  // The worst signal, with the corroboration behind it. Derived from the
  // signals the backend already sent — see lib/signalEvidence.ts for the
  // rules that keep the sentence from claiming more than they support.
  // The signal the one evidence box is explaining — the reader's choice, and
  // nothing before they make one.
  //
  // It used to open on the worst signal, picked by a severity ordering. That
  // is OpenCheck grading findings: it put "the most serious signal is shown
  // above" on the page, and it decided which of a company's findings a reader
  // met first. The product's own rule is that a signal is a pointer to a
  // record, not a conclusion about the company, and ranking them is a
  // conclusion. The chips are the menu; the box answers whichever one is
  // asked. `leadSignal` is gone with it.
  //
  // A selection that a re-run no longer produces resolves to null, which is
  // the same state as "nothing selected yet" — not an empty box.
  const shownSignal = useMemo(
    () =>
      selectedSignalCode
        ? evidenceForCode(riskSignals, selectedSignalCode, sourceLiveness)
        : null,
    [selectedSignalCode, riskSignals, sourceLiveness]
  );
  const shownParties = useMemo(
    () => (selectedSignalCode ? evidenceByParty(riskSignals, selectedSignalCode, sourceLiveness) : []),
    [selectedSignalCode, riskSignals, sourceLiveness]
  );

  /** Scroll to a source card and flash it — the same affordance narrative
   *  citations and the identifier table already use. */
  const showSourceCard = useCallback((sourceId: string) => {
    const el = document.getElementById(`source-${sourceId}`);
    if (!el) return;
    el.scrollIntoView({ behavior: scrollBehavior(), block: "start" });
    if (el.tabIndex < 0) el.tabIndex = -1;
    el.focus({ preventScroll: true });
    el.classList.add("oc-cite-flash");
    window.setTimeout(() => el.classList.remove("oc-cite-flash"), 1600);
  }, []);

  // Extract GLEIF direct-children counts from the GLEIF hit's raw dict.
  // The adapter fetches only the first page (≤ 10) so we surface both
  // the fetched count and the total reported by GLEIF pagination.
  const gleifChildrenInfo = useMemo<{ fetched: number; total: number } | null>(() => {
    const gleifHit = hits.find((h) => h.source_id === "gleif");
    if (!gleifHit) return null;
    const raw = (gleifHit.raw as Record<string, unknown>) ?? {};
    const total = typeof raw["direct_children_total"] === "number" ? raw["direct_children_total"] : 0;
    const fetched = typeof raw["direct_children_fetched"] === "number" ? raw["direct_children_fetched"] : 0;
    return total > 0 ? { fetched, total } : null;
  }, [hits]);

  // Index risk signals by `${source_id}:${hit_id}` so hit rows can
  // pull their own chips without re-scanning the whole list.
  const riskByHit = useMemo(() => {
    const out: Record<string, RiskSignal[]> = {};
    for (const sig of riskSignals) {
      const k = `${sig.source_id}:${sig.hit_id}`;
      (out[k] = out[k] ?? []).push(sig);
    }
    return out;
  }, [riskSignals]);

  const totalHits = cddBuckets.reduce((n, b) => n + b.hits.length, 0);

  // What each source is and its licence, for the note on its card. A saved
  // report keeps the licence as it was assessed when it was saved.
  const sourceInfo = useMemo(() => {
    const saved = new Map(
      (savedReport?.payload.licensing?.per_source ?? []).map((l) => [l.source_id, l.license]),
    );
    return new Map(sources.map((i) => [i.id, { ...i, license: saved.get(i.id) ?? i.license }]));
  }, [sources, savedReport]);
  const sourcesNote = answeredNoRecord.length > 0 || disclosureOtherTab || disclosureNotCovered;

  return (
    <NotesProvider>
    <PanelCard>
      {/* The mode's own sentence, as the card's first band. The strings have
          been on MODE_TABS since Phase 122 and rendered nowhere: a tab
          labelled "QuickCheck" says what it is called, not what it does, and
          a reader arriving on a shared link has no other way to find out
          which of the four they are looking at. */}
      <ModeBlurb mode="quick" aside={<ShowAllNotes />} />
      {/* The AI summary is keyed on an LEI: a company checked by its
          register number has none (lib/registerSubject.ts). */}
      {!isRegisterSubject(lei) && (
        <NarrativePanel
          lei={lei}
          onExportPayload={onExportPayload}
          saved={savedNarrative}
        />
      )}

      {/* Risk signals, with structural context as a captioned sub-block
          inside it rather than a peer section. Two sibling sections put a
          structural observation at the same weight as an adverse finding,
          and printed the confidence legend twice on one screen. A non-EU
          jurisdiction is not a risk factor in itself, so the distinction
          still has to be made —
          it is made by the caption, in a sentence, which is what the v2
          design does. */}
      {(riskCodes.length > 0 || leadCodes.length > 0 || contextCodes.length > 0 || verdict || screeningNote) && (
        <NotedSection
          id="risk-signals"
          title="Risk signals"
          note={{
            label: "How to read these",
            title: "How to read risk signals",
            rows: (
              <>
                {riskCodes.length + leadCodes.length > 0 && (
                  <NoteRow heading="Confidence">
                    <ConfidenceLegend />
                    The rule&rsquo;s confidence, not a count of sources.
                  </NoteRow>
                )}
                <NoteRow heading="What they mean">
                  A signal is a pointer to a record, not a conclusion about the
                  company.
                </NoteRow>
                <NoteRow heading="Where they come from">
                  Fixed rules applied to open data, never a model. Structural
                  signals (layering, trusts, nominees) are read from Beneficial
                  Ownership Data Standard (BODS) records and follow the elements
                  due diligence standards use to judge ownership complexity, such
                  as those in the EU Anti-Money Laundering Authority&rsquo;s
                  customer due diligence standards. None of them asserts that a
                  legal threshold is met.
                </NoteRow>
                <NoteRow heading="Jurisdictions">
                  From the FATF (Financial Action Task Force) and EU high-risk
                  lists, and from the EU list of non-cooperative jurisdictions for
                  tax purposes, a tax list that carries no anti-money-laundering
                  obligation of its own.
                </NoteRow>
                {contextCodes.length > 0 && (
                  <NoteRow heading="Structural context">
                    How the company is put together, not a finding against it.
                  </NoteRow>
                )}
              </>
            ),
          }}
        >
          {verdict && <p className="mb-3 max-w-[76ch] text-oo-body text-oo-ink">{verdict}</p>}
          {retriedNote && (
            <p className="mb-3 max-w-[76ch] text-oo-small text-oo-muted" data-testid="retried-since-run">
              {retriedNote}
            </p>
          )}
          {screeningNote && (
            <p role="status" className="mb-3 max-w-[76ch] text-oo-small text-oo-muted" data-testid="screening-note">
              {screeningNote}
            </p>
          )}
          {riskCodes.length > 0 ? (
            <>
              {/* Above the signals, where it is read before they are met: it
                  sat below them, and an opened box pushed it off screen. */}
              <p className="mb-2.5 text-oo-small text-oo-muted">
                {phone ? "Tap" : "Click"} a signal to see the full details and its source.
              </p>
              <div className="flex flex-wrap gap-2">
                {riskCodes.map((sig) => (
                  <RiskChip
                    key={sig.code}
                    signal={sig}
                    selected={shownSignal?.signal.code === sig.code}
                    onSelect={(s) => onSelectSignal(shownSignal?.signal.code === s.code ? null : s.code)}
                  />
                ))}
              </div>
              {/* One box, not one per chip: a chip that opened its own
                  expansion left two boxes on screen saying the same kind of
                  sentence in two different styles. It shows whichever chip
                  the reader selected and nothing before that — see
                  `shownSignal` for why it no longer opens on a signal of
                  OpenCheck's choosing. */}
              {shownSignal && (
                <div className="mt-3.5">
                  <SignalEvidence
                    key={shownSignal.signal.code}
                    lead={shownSignal}
                    parties={shownParties}
                    onClose={() => onSelectSignal(null)}
                    sourceNames={sourceNames}
                    hasCard={(id: string) =>
                      cddBuckets.some((b) => b.sourceId === id)
                    }
                    onShowSource={showSourceCard}
                    onDiscrepancyNote={onDiscrepancyNote}
                  />
                </div>
              )}
            </>
          ) : (
            !verdict && !screeningNote && (
              <p className="text-oo-small text-oo-muted">
                Nothing adverse surfaced. The structural facts below describe how
                the company is put together.
              </p>
            )
          )}

          {/* Name-only leads (the risk-signal counts ticket, 7 Dec 2026): a
              name matches a record and nothing else agrees. The verdict lists them for review and
              never counts them, so they sit apart from the findings, in the
              verdict's words, counted by party. */}
          {leadCodes.length > 0 && (
            <div className="mt-5" id="name-only-leads">
              <p className="text-oo-small text-oo-muted mb-2">
                Possible name-only matches to review — {leadPhrase(leadParties, leadSubject)}.
                Nothing confirms they are the same person or company; not counted
                as risk signals.
              </p>
              <div className="flex flex-wrap gap-2">
                {leadCodes.map((sig) => (
                  <RiskChip
                    key={sig.code}
                    signal={sig}
                    group={riskSignals.filter((r) => r.code === sig.code)}
                  />
                ))}
              </div>
            </div>
          )}

          {contextCodes.length > 0 && (
            <div className="mt-5" id="structural-context">
              <p className="text-oo-small text-oo-muted mb-2">
                Structural context, not findings
              </p>
              {/* These stay self-expanding rather than driving the box
                  above them. The box sits under the risk chips, and a
                  control that updates something off-screen above it is
                  worse than one that opens in place — the styles are the
                  same either way, because the expansion is the same
                  `SignalEvidence` component. */}
              <div className="flex flex-wrap gap-2">
                {contextCodes.map((sig) => (
                  <RiskChip key={sig.code} signal={sig} />
                ))}
              </div>
            </div>
          )}
        </NotedSection>
      )}

      {ageAndSector.length > 0 && (
        <NotedSection
          id="age-and-sector"
          title="Company age and sector"
          aside="Context, not findings"
          note={{
            label: "Why this is here",
            title: "Why these facts are here",
            rows: (
              <>
                <NoteRow heading="Reason">
                  AMLA&rsquo;s draft risk factor guidelines ask a firm to weigh them.
                </NoteRow>
                <NoteRow heading="What they mean">
                  Context, not findings. They add nothing to the risk signals.
                </NoteRow>
              </>
            ),
          }}
        >
          <dl className="m-0 grid grid-cols-1 sm:grid-cols-2 gap-x-8 gap-y-3">
            {ageAndSector.map((row) => (
              <div key={row.label} className="flex flex-col gap-0.5 min-w-0">
                <dt className="font-body text-oo-meta font-bold uppercase tracking-oo-eyebrow text-oo-muted">
                  {row.label}
                </dt>
                <dd className="m-0 text-oo-small text-oo-ink break-words">{row.value}</dd>
                <dd className="m-0 text-oo-meta text-oo-muted">{row.sources}</dd>
              </div>
            ))}
          </dl>
        </NotedSection>
      )}

      {ownershipAnswer?.diagram && onOpenNetwork && (
        <OwnershipDiagram diagram={ownershipAnswer.diagram} signals={riskSignals} onOpenNetwork={onOpenNetwork} />
      )}

      {ownershipAnswer?.amlr && <AmlrSection amlr={ownershipAnswer.amlr} />}

      {/* "Archive matches — OpenAleph" (informational percolation matches,
          Phase 97) renders underneath the OpenAleph source card in the
          sources list below — see OpenAlephArchiveMatches. */}

      {/* One question, not two boxes.

          "Cross-source identifiers" and "Possibly the same entity" are the
          same enquiry from two directions — what corroborates that this is
          the right company, and what suggests the records might not all be
          it. Splitting them into two collapsibles with two eyebrow labels
          made a reader open two things to answer one question, and put the
          reassuring half and the doubtful half in separate boxes where
          neither qualified the other.

          The band keeps `id="cross-source-identifiers"` because the subject
          card's identifier badge scrolls to it by that id, and because a
          shared report link may already carry the anchor. */}
      {(crossSourceLinks.length > 0 ||
        gleifMappedIds.length > 0 ||
        possiblySame.length > 0 ||
        profileRowsForBand.length > 0) && (
          <PanelSection
            id="cross-source-identifiers"
            title="Is this the right company?"
            // Shut on arrival. Identity corroboration is reassurance, and
            // reassurance that occupies a screen before anyone doubted
            // anything is in the way of the finding. The subject card's
            // "LEI confirmed by N sources" badge is what opens it —
            // which is the moment a reader is actually asking.
            open={identityOpen}
            onToggle={onIdentityToggle}
            // Phase 245: what is inside, never a second corroboration
            // count. "2 identifiers matched across 5 independent sources"
            // sat one screen below the subject card's "LEI confirmed by 4
            // sources" — two numbers answering two questions, read as one.
            // The badge makes the claim; the band holds the evidence.
            aside={identityBandContents({
              profile: profileRowsForBand.length > 0,
              identifiers: crossSourceLinks.length + gleifMappedIds.length,
              candidatePairs: possiblySame.length,
            })
            }
          >
            {/* The profile leads the band (Phase 154): legal form,
                register status, incorporation date and registered address
                are answers to *which* company, and this is where a reader
                asking that already looks — the LEI badge on the subject
                card opens it. Each row names the sources stating it, never
                a count: two sources that copy each other would read as
                two. A fact no source stated is absent, not "unknown". */}
            {profileRowsForBand.length > 0 && (
              <div
                className={
                  crossSourceLinks.length > 0 || gleifMappedIds.length > 0
                    ? "mb-5 border-b border-oo-rule pb-4"
                    : ""
                }
              >
                <Eyebrow as="h3">Company profile — what the registers say</Eyebrow>
                <dl className="mt-2.5 grid grid-cols-1 sm:grid-cols-2 gap-x-8 gap-y-3">
                  {profileRowsForBand.map((row) => (
                    <div key={row.label} className="flex flex-col gap-0.5 min-w-0">
                      <dt className="font-body text-oo-meta font-bold uppercase tracking-oo-eyebrow text-oo-muted">
                        {row.label}
                      </dt>
                      <dd className="m-0 text-oo-small text-oo-ink break-words">
                        {row.value}
                        {row.href && (
                          <>
                            {" "}
                            <a
                              href={row.href}
                              className="font-semibold underline underline-offset-2 whitespace-nowrap"
                            >
                              {row.hrefLabel} →
                            </a>
                          </>
                        )}
                      </dd>
                      <dd className="m-0 text-oo-meta text-oo-muted">{row.sources}</dd>
                    </div>
                  ))}
                </dl>
                {/* Phase 308: an ended company GLEIF names no successor for
                    gets leads — never a successor — under its profile rows. */}
                {leadsEligible(subjectProfile) && (
                  <RetiredLeiLeads lei={lei} legalName={legalName} />
                )}
              </div>
            )}

            {(crossSourceLinks.length > 0 || gleifMappedIds.length > 0) && (
              <CrossSourceIdentifiersTable
                links={crossSourceLinks}
                gleifMapped={gleifMappedIds}
                sourceNames={sourceNames}
              />
            )}

            {possiblySame.length > 0 && (
              <div
                id="possibly-same"
                className={
                  crossSourceLinks.length > 0 || gleifMappedIds.length > 0
                    ? "mt-5 border-t border-oo-rule pt-4 scroll-mt-4"
                    : "scroll-mt-4"
                }
              >
                {/* A sub-block, not a peer section — the same treatment
                    structural context gets inside Risk signals. These pairs
                    qualify the corroboration above them, and a reader who
                    sees "2 identifiers matched across 5 sources" needs to
                    meet them in the same breath rather than in the next box
                    down. */}
                <SectionHeading as="h3">Possibly the same entity</SectionHeading>
                <p className="mt-1 text-oo-small text-oo-muted">
                  <span className="font-semibold">
                    {possiblySame.length} candidate pair
                    {possiblySame.length === 1 ? "" : "s"}
                  </span>{" "}
                  flagged for review — same name &amp; jurisdiction, no shared
                  identifier
                </p>
                <div className="mt-3">
                  <PossiblySameTable pairs={possiblySame} />
                </div>
              </div>
            )}
          </PanelSection>
        )}

      {(cddBuckets.length > 0 ||
        pendingCddSources.length > 0 ||
        answeredNoRecord.length > 0 ||
        onDemandSources.length > 0 ||
        Object.keys(pendingSources).length > 0) && (
        <NotedSection
          title="What each source said"
          note={
            sourcesNote
              ? {
                  label: "How to read these",
                  title: "How to read the sources",
                  rows: (
                    <>
                      {answeredNoRecord.length > 0 && (
                        <NoteRow heading="No record">
                          The source was asked about this company and holds nothing on it.
                        </NoteRow>
                      )}
                      {disclosureNotCovered && (
                        <NoteRow heading="Not about owners">{disclosureNotCovered}</NoteRow>
                      )}
                      {disclosureOtherTab && (
                        <NoteRow heading="On another tab">{disclosureOtherTab}</NoteRow>
                      )}
                    </>
                  ),
                }
              : undefined
          }
          // Only while sources are still answering (Phase 245). Once they
          // have, the verdict strip's Coverage column is where the count
          // lives: the same number here was the third statement of it in
          // one QuickCheck. Each card below says what its source did.
          aside={
            settled.pending > 0 ? (
              <span className="text-oo-blue">
                {coverageCopy({
                  answered: answeredApplicable,
                  applicable: applicableCount,
                  total: registryTotal,
                  jurisdiction: jurisdiction,
                  screening: true,
                  pending: settled.pending,
                  failed: settled.failed,
                  anchorAnswered: !isRegisterSubject(lei),
                }).aside}
              </span>
            ) : undefined
          }
        >
          <div className="space-y-4">
            {cddBuckets.map((b) => (
              <div key={b.sourceId} id={`source-${b.sourceId}`} className="scroll-mt-4">
                {arrivedSource?.id === b.sourceId && onBackToOwners && <BackToComparison onBack={onBackToOwners} />}
                <SourceBucketCard
                  bucket={b}
                  riskByHit={riskByHit}
                  subjectSignals={riskSignals}
                  bodsCountMap={bodsCountMap}
                  bodsBreakdownMap={bodsBreakdownMap}
                  onRetry={b.error && !savedReport && onRetrySource ? () => onRetrySource(b.sourceId) : undefined}
                  retrying={retryingSources.has(b.sourceId)}
                  liveness={sourceLiveness[b.sourceId]}
                  disclosure={disclosureStatus?.sources[b.sourceId]}
                  info={sourceInfo.get(b.sourceId)}
                  subjectName={legalName}
                  limit={
                    b.sourceId === "gleif" && gleifChildrenInfo && gleifChildrenInfo.fetched < gleifChildrenInfo.total
                      ? `The first ${gleifChildrenInfo.fetched} of ${gleifChildrenInfo.total.toLocaleString()} direct subsidiaries. The rest are in the Subsidiaries tab.`
                      : undefined
                  }
                  /* Informational percolation matches (Phase 97) sit with
                     the source they came from — inside its card, not as a
                     second card stacked underneath it. */
                  extra={
                    b.sourceId === "openaleph" && oaScreening.length > 0 ? (
                      <OpenAlephArchiveMatches matches={oaScreening} />
                    ) : undefined
                  }
                />
              </div>
            ))}
            {pendingCddSources.map((id) => (
              <SkeletonSourceCard key={id} />
            ))}
            <PaidSourceCards
              onDemand={onDemandSources}
              pending={pendingSources}
              sourceNames={sourceNames}
              busy={retryingSources}
              onAsk={!savedReport && onRetrySource ? onRetrySource : undefined}
            />
            {answeredNoRecord.length > 0 && (
              <p id="sources-no-record" className="scroll-mt-4 text-oo-small text-oo-muted">
                <strong className="text-oo-ink">
                  {answeredNoRecord.length === 1
                    ? "1 source holds no record of it:"
                    : `${answeredNoRecord.length} sources hold no record of it:`}
                </strong>{" "}
                {answeredNoRecord.map((id) => sourceLabel(id, sourceNames)).join(", ")}.
              </p>
            )}
            {/* Percolation can match related parties even when the subject
                lookup produced no OpenAleph card — keep the matches
                visible in that case rather than dropping them. */}
            {oaScreening.length > 0 &&
              !cddBuckets.some((b) => b.sourceId === "openaleph") && (
                <OpenAlephArchiveMatches matches={oaScreening} standalone />
              )}
          </div>
        </NotedSection>
      )}

      {lei && !savedReport && !isRegisterSubject(lei) && (
        <SecuritiesSection
          lei={lei}
          onError={onPanelError}
          onRecovered={onPanelRecovered}
          sourceNames={sourceNames}
          listing={primaryListing}
        />
      )}

      {/* Phase 336: institutional shareholders from Form 13F, under
          Securities. Frozen with the run, so a saved report shows it too —
          it fetches nothing. Never ownership: no graph node, no signal. */}
      {form13f && <InstitutionalShareholdersSection payload={form13f} />}

      {/* Phase 208: MEIP is a source. Its statements arrive on the source
          cards above like any other register's, and a group head's list
          lives on the Subsidiaries tab — nothing about MEIP renders here
          outside a card. */}

      {lei && !streaming && totalHits > 0 && (
        <ExportPanel
          lei={lei}
          legalName={legalName}
          contributingSourceIds={contributingSourceIds(
            [...cddBuckets, ...esgBuckets]
              .filter((b) => b.hits.some((h) => !h.is_stub))
              .map((b) => b.sourceId),
            riskSignals
          )}
          saved={
            savedReport
              ? { reportId: savedReport.report_id, licensing: savedReport.payload.licensing }
              : null
          }
        />
      )}
    </PanelCard>
    </NotesProvider>
  );
}
