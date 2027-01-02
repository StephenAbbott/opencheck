import { useState } from "react";
import { ExportMenu } from "../export/ExportMenu";
import { WatchButton } from "./WatchButton";
import { NO_LEI_SENTENCE, parseRegisterSubject, registerSubjectLabel } from "../../lib/registerSubject";
import { trackEvent } from "../../lib/analytics";
import { BASE_URL, type PrimaryListing } from "../../lib/api";
import { LISTING_EXPLANATION, LISTING_LABEL, listingView } from "../../lib/listing";
import { Explain } from "../ui/Explain";
import {
  REGISTER_RECORD_EXPLANATION,
  REGISTER_RECORD_LABEL,
  type RegisterRecord,
} from "../../lib/registerLinks";
import { type LatinName } from "../../lib/latinNames";
import type { LeiRegistrationChip, StatusChip } from "../../lib/subjectProfile";
import { countryName } from "../../lib/ownershipAnswer";
import { Button, Icon } from "../ui";
import { chipClasses } from "../ui/Chip";


/** "just now" / "1 min ago" / "12 min ago" from an ISO timestamp. */
export function replayAgeLabel(fetchedAt: string, now: Date = new Date()): string {
  const then = new Date(fetchedAt).getTime();
  if (Number.isNaN(then)) return "recently";
  const mins = Math.max(0, Math.floor((now.getTime() - then) / 60_000));
  if (mins < 1) return "just now";
  return `${mins} min ago`;
}

/**
 * SubjectCard — top-of-page summary of the LEI lookup subject: name,
 * jurisdiction flag, LEI, a compact risk-signal summary (the headline
 * finding, promoted from further down the page), and the share link.
 *
 * The signal summary mirrors the share card's hierarchy — name → count →
 * top chips — so the page and its social preview agree on what matters.
 * `signals` should be the aggregated (distinct-code) list; `screening`
 * keeps the row honest while sources are still streaming.
 */
export function SubjectCard({
  lei,
  legalName,
  legalNameLatin = null,
  jurisdiction,
  replayedAt = null,
  onRefresh,
  identifierSources = 0,
  onShowIdentifiers,
  status = null,
  leiRegistration = null,
  pdfBusy = false,
  mdBusy = false,
  onPdf,
  onMarkdown,
  exportError,
  onOpenWatchlist,
  savedShare,
  onboardingReportId = null,
  save,
  note,
  records,
  review,
  worksheet,
  notice,
  listing = null,
  registerRecord = null,
}: {
  lei: string;
  legalName: string | null;
  /** The legal name in Latin letters, when it is filed in another script. */
  legalNameLatin?: LatinName | null;
  jurisdiction?: string | null;
  /** ISO completion time of the original run when results are replayed from cache. */
  replayedAt?: string | null;
  /** Re-runs the lookup bypassing the replay cache (?refresh=true). */
  onRefresh?: () => void;
  /** Distinct sources independently publishing the subject's LEI — not
   *  sources sharing just any identifier (QID, national number, …): the
   *  badge renders beside the LEI, so its number must be scoped to the LEI
   *  (see countLeiConfirmingSources in lib/identifierBadge.ts). The badge
   *  only renders from 2 (a lone source confirms nothing). Worded
   *  "confirmed by" rather than "corroborated by" — the sources agree on the
   *  identifier, they do not corroborate each other's substance. And it
   *  names the **LEI**, not "identifier": the section this badge opens
   *  counts every identifier across every source that shares one, so on BP
   *  the two numbers sat a screen apart reading "Identifier confirmed by 6
   *  sources" and "3 identifiers matched across 8 sources". Both were
   *  right, and nothing on the page said they were answers to different
   *  questions. */
  identifierSources?: number;
  /** Goes to the "Is this the right company?" section (switching to
   *  QuickCheck first — the section only renders there). */
  onShowIdentifiers?: () => void;
  /** Register status (Phase 154), from `lib/subjectProfile.statusChip`. Of
   *  the four profile facts this is the only one promoted to the card: a
   *  dissolved company with an ACTIVE LEI has to be met before the verdict,
   *  not found on a structured-records card. Legal form, incorporation date
   *  and address live in "Is this the right company?", which the badge
   *  beside this chip opens. Null renders nothing — absence is not active. */
  status?: StatusChip | null;
  /** Phase 242: the LEI record's own status, from
   *  `lib/subjectProfile.leiRegistrationChip` — null for ISSUED and for no
   *  status, so it renders only when the LEI has lapsed, retired, merged…
   *  Its own chip, beside the LEI it qualifies, in the `context` tone: it is
   *  a different claim from register status and must not read as one. */
  leiRegistration?: LeiRegistrationChip | null;
  /** Report downloads. They live on App because the payload they embed (the
   *  narrative and its dispositions) is produced by a different card. */
  pdfBusy?: boolean;
  mdBusy?: boolean;
  onPdf: () => void;
  onMarkdown: () => void;
  /** A failed export, reported beside the control that started it. */
  exportError?: string | null;
  /** Phase 215: renders the Watch control when given — the report's second
   *  affordance, under Share and export. Opens the /watchlist view. */
  onOpenWatchlist?: () => void;
  /** Phase 217/218: on a saved report the share item copies the saved
   *  report's share link (`/share/saved/{id}`), whose preview is the record's
   *  card and which opens the saved page — instead of the live share page. */
  savedShare?: { url: string; expiresAt?: string };
  /** pKYC stage B: the saved report on the page (opened, or just saved from
   *  this run), pinned to a new watch as its onboarding record. */
  onboardingReportId?: string | null;
  /** Phase 217: the Keep item of Share and export (see `ExportMenu`). */
  save?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The discrepancy-note item of Share and export (see `ExportMenu`). */
  note?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The "Download for your records" item (see `ExportMenu`). */
  records?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** The blank review page: a switch for the downloads beside it, which
   *  never closes the menu. */
  review?: { label: string; description: string; checked: boolean; onToggle: () => void };
  /** The beneficial ownership discrepancy worksheet (`lib/firmRecords.ts`). */
  worksheet?: { label: string; description: string; disabled?: boolean; onSelect: () => void };
  /** Phase 217: a one-line outcome of a save, under the header row. */
  notice?: string | null;
  /** Phase 236: the primary stock-exchange listing from PermID, as the
   *  `listing` event carried it. Null renders nothing — OpenCheck never
   *  says a company is unlisted. */
  listing?: PrimaryListing | null;
  /** Phase 296: the subject's own page on its home register, as the anchor
   *  event carried it — built from the LEI record's registration authority and
   *  number, so it renders whether or not that register's adapter answered.
   *  Null renders nothing. */
  registerRecord?: RegisterRecord | null;
}) {
  const [copied, setCopied] = useState(false);
  const [moreOpen, setMoreOpen] = useState(false);
  const shareUrl = savedShare?.url ?? `${BASE_URL || "https://api.opencheck.world"}/share/${lei}`;
  const cc = (jurisdiction || "").trim().toLowerCase().split("-")[0];
  // A company with no LEI, checked by its register number: the identity line
  // names the number, and the live share card (keyed on an LEI) is not offered.
  const register = parseRegisterSubject(lei);
  const identity = register ? registerSubjectLabel(register) : `LEI ${lei}`;
  const canShare = !register || Boolean(savedShare);
  const listed = listingView(listing);

  // Register record and listing: one line on desktop; on a phone they sit
  // behind the arrow beside the LEI, so the ownership answer keeps its place
  // on the first screen.
  const hasMore = Boolean(registerRecord || listed);

  return (
    <section className="px-4 py-4 sm:px-7 sm:py-5">
      <div className="flex items-start justify-between gap-3 sm:gap-4">
        <div className="min-w-0">
          {/* break-words: long single words (e.g. "Aktiengesellschaft") must
              wrap inside the min-w-0 column instead of overflowing under the
              buttons. */}
          <h2 className="font-head font-bold text-oo-ink leading-tight break-words text-[clamp(1.25rem,2.5vw,1.6rem)]">
            {legalName || identity}
          </h2>
          {legalNameLatin && (
            <p className="mt-0.5 break-words text-oo-lead text-oo-ink" data-testid="legal-name-latin">
              {legalNameLatin.name}
              {legalNameLatin.basis === "transliteration" && (
                <span className="ml-1.5 text-oo-meta text-oo-muted">transliteration</span>
              )}
            </p>
          )}
        </div>
        {/* The report's one export affordance, as the subject's primary
            control. It was three: "Copy share link" here, an "Export" menu in
            the AI summary card header halfway down the page, and the Download
            data section's own button — three entry points for one intention,
            and the one most readers want was the only one not on the menu. */}
        <div className="flex shrink-0 items-start gap-2 sm:gap-2.5">
          {onOpenWatchlist && !register && (
            <WatchButton lei={lei} onOpenWatchlist={onOpenWatchlist} onboardingReportId={onboardingReportId} />
          )}
          <ExportMenu
            label="Share and export"
            variant="primary"
            iconOnPhone
            onShare={
              canShare
                ? () => {
                    navigator.clipboard?.writeText(shareUrl);
                    trackEvent("share_link");
                    setCopied(true);
                    window.setTimeout(() => setCopied(false), 1500);
                  }
                : undefined
            }
            shareCopied={copied}
            pdfBusy={pdfBusy}
            mdBusy={mdBusy}
            onPdf={onPdf}
            onMarkdown={onMarkdown}
            shareLabel={savedShare ? "Copy saved-report link" : undefined}
            shareDescription={
              savedShare ? "Opens this saved report — not a new check" : undefined
            }
            save={save}
            note={note}
            records={records}
            review={review}
            worksheet={worksheet}
            savedExpiresAt={savedShare?.expiresAt}
          />
        </div>
      </div>

      {/* Under the header row, not in the name's column: beside two buttons
          that column is ~210px wide on a phone, and every fact took a line of
          its own. */}
      <div className="mt-1.5 flex flex-wrap items-center gap-x-2 gap-y-1 text-oo-meta text-oo-muted">
        {cc && (
          <span className="inline-flex items-center gap-1.5">
            <img
              src={`/bods-dagre-images/flags/${cc}.svg`}
              alt=""
              aria-hidden="true"
              className="h-3 w-auto rounded-[2px] border border-oo-rule"
              onError={(e) => {
                (e.target as HTMLImageElement).style.display = "none";
              }}
            />
            <span>{countryName(cc) || cc.toUpperCase()}</span>
          </span>
        )}
        <RegisterStatusChip status={status} />
        <LeiRegistrationBadge chip={leiRegistration} />
        {/* A replayed run must never look live: its age is always on the
            identity line, with the way to run it again. */}
        {replayedAt && (
          <span>
            Checked {replayAgeLabel(replayedAt)}
            {onRefresh && (
              <>
                {". "}
                <button
                  type="button"
                  onClick={onRefresh}
                  className="text-oo-blue underline underline-offset-2 hover:text-oo-ink"
                >
                  Run again
                </button>
              </>
            )}
          </span>
        )}
      </div>
      <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-1 text-oo-meta text-oo-muted">
        <span className="font-mono break-all">{identity}</span>
        {register && <span>· no LEI</span>}
        <IdentifierBadge count={identifierSources} onClick={onShowIdentifiers} />
        {hasMore && (
          <Button
            variant="ghost"
            size="sm"
            aria-expanded={moreOpen}
            aria-controls="subject-more"
            aria-label="Register record and listing"
            onClick={() => setMoreOpen((v) => !v)}
            className="-my-2 -ml-1 !px-2 sm:hidden"
          >
            <Icon name="chevronDown" size={16} className={moreOpen ? "rotate-180" : ""} />
          </Button>
        )}
      </div>
      {hasMore && (
      <div
        id="subject-more"
        className={`${moreOpen ? "flex" : "hidden"} mt-1 flex-wrap items-center gap-x-4 gap-y-1 sm:flex`}
      >
      {registerRecord && (
        <p className="flex flex-wrap items-center gap-x-1.5 gap-y-1 text-oo-meta text-oo-muted">
          <span>{REGISTER_RECORD_LABEL}:</span>
          <a
            href={registerRecord.url}
            target="_blank"
            rel="noopener noreferrer"
            aria-label={`${registerRecord.register} record ${registerRecord.identifier} (opens in a new tab)`}
            className="text-oo-blue underline underline-offset-2 hover:text-oo-ink break-words"
          >
            {registerRecord.register} · <span className="font-mono">{registerRecord.identifier}</span>
          </a>
          <Explain label="About the register record">{REGISTER_RECORD_EXPLANATION}</Explain>
        </p>
      )}
      {listed && (
        <p className="flex flex-wrap items-center gap-x-1.5 gap-y-1 text-oo-meta text-oo-muted">
          <span>{LISTING_LABEL}:</span>
          {listed.href ? (
            <a
              href={listed.href}
              target="_blank"
              rel="noopener noreferrer"
              aria-label={listed.linkLabel ?? undefined}
              className="text-oo-blue underline underline-offset-2 hover:text-oo-ink break-words"
            >
              {listed.text}
            </a>
          ) : (
            <span className={listed.unavailable ? "italic" : "text-oo-ink"}>{listed.text}</span>
          )}
          {!listed.unavailable && <span>(PermID)</span>}
          <Explain label="About the primary listing">{LISTING_EXPLANATION}</Explain>
        </p>
      )}
      </div>
      )}

      {register && (
        <p className="mt-3 text-oo-small text-oo-muted max-w-prose">{NO_LEI_SENTENCE}</p>
      )}

      {/* Phase 215 shipped a sentence here saying what Watch commits to;
          Stephen removed it the same day — too much text in the subject
          card. What watching means is explained on /watchlist instead. */}

      {/* Outside the header row, not a third item inside it. The row is
          `justify-between` with no `flex-wrap`, so a sentence placed in it
          becomes a third column and crushes the `min-w-0` identity column:
          at 375px the company name went to zero width. The card's own
          comments record that this column has crushed the name once
          before. */}
      {notice && (
        <p
          role="status"
          className="mt-3 text-oo-small text-oo-ok-text bg-oo-ok-bg border border-oo-ok-border rounded-oo px-3 py-2"
        >
          {notice}
        </p>
      )}
      {exportError && (
        <p
          role="alert"
          className="mt-3 text-oo-small text-oo-warn-text bg-oo-warn-bg border border-oo-warn-border rounded-oo px-3 py-2"
        >
          {exportError}
        </p>
      )}

      <div>
        {/* Always-mounted live region so the copied confirmation is announced. */}
        <span role="status" className="sr-only">
          {copied ? "Share link copied" : ""}
        </span>
      </div>

      {/* The risk-signal summary that used to sit here was the v1 verdict:
          a count, the top chips and a "+N more" jump. `VerdictStrip` has done
          exactly that job since Phase 122 — sentence, "What we found", the same
          chips, the same overflow — and this was never removed, so a report
          rendered both, one above the other. Removed in Phase 126. The subject
          card is identity only; what was found belongs to the verdict. */}
    </section>
  );
}

/**
 * Register status chip (Phase 154). Neutral for a live status — a status is
 * a fact with no valence (`ui/Chip`) — warn while a terminal process is under
 * way, and a dark, un-tinted chip once the register says the company has
 * ended. Never the risk tone: dissolved is a fact about the company, not a
 * finding against it. The full sentence is read to assistive technology.
 */
/** The LEI record's status (Phase 242). Visible label + the full sentence
 *  for assistive technology — the same pattern as the register chip beside
 *  it; the identity band's "LEI registration" row says it in full on screen. */
function LeiRegistrationBadge({
  chip,
  className = "",
}: {
  chip: LeiRegistrationChip | null;
  className?: string;
}) {
  if (!chip) return null;
  return (
    <span className={`${chipClasses(chip.tone, "sm", className)} font-medium`.trim()}>
      <span aria-hidden="true">{chip.label}</span>
      <span className="sr-only">{chip.detail}</span>
    </span>
  );
}

function RegisterStatusChip({
  status,
  className = "",
}: {
  status: StatusChip | null;
  className?: string;
}) {
  if (!status) return null;
  if (status.tone === "neutral") {
    // A live status is a fact with no valence: a dot and the word. Which
    // source says so is in the sentence read to assistive technology, and on
    // screen under "Is this the right company?".
    return (
      <span className="inline-flex items-center gap-1.5">
        <span aria-hidden="true" className="h-[7px] w-[7px] shrink-0 rounded-full bg-oo-node-green" />
        <span aria-hidden="true">{status.label.split(" · ")[0]}</span>
        <span className="sr-only">{status.detail}</span>
      </span>
    );
  }
  const classes =
    status.tone === "terminal"
      ? `inline-flex items-center gap-1.5 rounded-full border font-body px-2.5 py-0.5 text-oo-meta bg-oo-navy border-oo-navy text-white ${className}`
      : chipClasses(status.tone, "sm", className);
  const dot = status.tone === "warn" ? "bg-oo-warn-border" : "bg-white";
  return (
    <span className={`${classes} font-medium`.trim()}>
      <span aria-hidden="true" className={`h-[7px] w-[7px] shrink-0 rounded-full ${dot}`} />
      <span aria-hidden="true">{status.label}</span>
      <span className="sr-only">{status.detail}</span>
    </span>
  );
}

/**
 * "✓ 5 sources": how many independently publish this LEI. In full to assistive
 * technology, and the way to "Is this the right company?". Renders nothing
 * below two: a lone source confirms nothing.
 */
function IdentifierBadge({ count, onClick }: { count: number; onClick?: () => void }) {
  if (count < 2 || !onClick) return null;
  return (
    <button
      type="button"
      onClick={onClick}
      className="inline-flex items-center gap-1 rounded font-semibold text-oo-ok-text hover:underline underline-offset-2"
    >
      <Icon name="check" size={12} strokeWidth={2.5} />
      <span>
        <span className="sr-only">LEI confirmed by </span>
        {count} sources
        <span className="sr-only">
          {" "}
          — this many independently publish it; goes to the &ldquo;Is this the
          right company?&rdquo; section, which covers every identifier
        </span>
      </span>
    </button>
  );
}
