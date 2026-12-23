import { useEffect, useId, useState, type ReactNode } from "react";
import { deepen } from "../../lib/api";
import type { BodsBreakdown, DeepenResponse, SourceHit } from "../../lib/api";
import { DeepenBlock, SkeletonSourceCard } from "./SourceBucketCard";
import type { SourceBucket } from "./SourceBucketCard";
import { sourceLabel } from "../../lib/vocab";
import PanelSection from "../ui/PanelSection";
import { Chip } from "../ui/Chip";
import { EitiAssessmentCard } from "./EitiAssessmentCard";
import { BackToComparison, type ArrivedSource } from "./BackToComparison";
import { ESG_SOURCE_META } from "./esgSources";
import { wikirateCardLinks } from "../../lib/wikirateLinks";
import { EitiZambiaCard } from "./EitiZambiaCard";
import { EstmaCard } from "./EstmaCard";
import { estmaAndEitiNote, estmaTile, type EstmaBundle } from "../../lib/estma";
import { NrgiNocCard } from "./NrgiNocCard";
import { nrgiAndOtherPaymentsNote, nrgiTile, type NrgiNocBundle } from "../../lib/nrgiNoc";
import {
  eitiIdentLine,
  eitiLinkNote,
  twoEitiPublishersNote,
  zambiaTile,
  type EitiZambiaBundle,
} from "../../lib/eitiZambia";
import { assessmentTile } from "../../lib/eitiAssessment";
import type { EitiAssessmentBundle } from "../../lib/eitiAssessment";
import type { PanelError, PanelId } from "../../lib/panelErrors";
import type { DisclosureStatusPayload, SourceDisclosure } from "../../lib/disclosureStatus";
import { DisclosureChips } from "./DisclosureChips";
import { gemChipHeading, gemOwnershipChips } from "../../lib/gemOwnership";
import type { GemPartyChip } from "../../lib/gemOwnership";
import {
  entityStatusBanner,
  FOLLOW_FORWARD_LABEL,
  isJointVenture,
  JOINT_VENTURE_LABEL,
} from "../../lib/entityStatus";


// ---------------------------------------------------------------------
// CO₂e formatting helpers
// ---------------------------------------------------------------------

function formatCo2e(tonnes: number): { value: string; unit: string } {
  if (tonnes >= 1_000_000) {
    return { value: (tonnes / 1_000_000).toFixed(1), unit: "Mt CO₂e" };
  }
  if (tonnes >= 1_000) {
    return { value: Math.round(tonnes / 1_000).toLocaleString(), unit: "kt CO₂e" };
  }
  return { value: Math.round(tonnes).toLocaleString(), unit: "t CO₂e" };
}

function SectorBars({
  bySector,
  totalCo2e,
}: {
  bySector: Record<string, number>;
  totalCo2e: number;
}) {
  if (!bySector || Object.keys(bySector).length === 0) return null;
  const maxVal = Math.max(...Object.values(bySector));
  const sorted = Object.entries(bySector).sort((a, b) => b[1] - a[1]);
  return (
    <div className="mt-4 space-y-2">
      {sorted.map(([sector, value]) => {
        const pct = maxVal > 0 ? (value / maxVal) * 100 : 0;
        const shareOfTotal = totalCo2e > 0 ? ((value / totalCo2e) * 100).toFixed(0) : "—";
        const fmt = formatCo2e(value);
        return (
          <div key={sector}>
            <div className="flex items-baseline justify-between mb-1">
              <span className="text-[11px] text-oo-esg-strong capitalize font-medium">
                {sector.replace(/-/g, " ")}
              </span>
              <span className="text-[11px] font-mono text-oo-esg-strong">
                {fmt.value} {fmt.unit} · {shareOfTotal}%
              </span>
            </div>
            <div className="h-1.5 rounded-full bg-oo-esg-tint overflow-hidden">
              <div
                className="h-full rounded-full bg-oo-esg-accent transition-all"
                style={{ width: `${pct}%` }}
              />
            </div>
          </div>
        );
      })}
    </div>
  );
}

// ---------------------------------------------------------------------
// GEOT project portfolio (per-tracker ownership closure)
// ---------------------------------------------------------------------

type GeotTrackerCounts = [number, number, number]; // [live, operating, ≥50% controlled]

interface GeotProjects {
  total: GeotTrackerCounts;
  statuses: Record<string, number>;
  trackers: Record<string, GeotTrackerCounts>;
  meta: { release?: string; source?: string; control_threshold_pct?: number };
}

const TRACKER_LABELS: Record<string, string> = {
  coal_plant: "Coal plants",
  gas_plant: "Oil & gas plants",
  bioenergy: "Bioenergy plants",
  coal_mine: "Coal mines",
  iron_mine: "Iron ore mines",
  gas_pipeline: "Gas pipelines",
  oil_ngl_pipeline: "Oil & NGL pipelines",
  steel_plant: "Steel plants",
  cement: "Cement & concrete",
  lng_terminal: "LNG terminals",
  chemicals: "Chemicals plants",
};

function TrackerTable({ projects }: { projects: GeotProjects }) {
  const rows = Object.entries(projects.trackers).sort((a, b) => b[1][0] - a[1][0]);
  if (rows.length === 0) return null;
  const maxLive = Math.max(...rows.map(([, v]) => v[0]));
  return (
    <div className="mt-4">
      <table className="w-full border-collapse">
        <caption className="sr-only">Asset tracker counts by status</caption>
        <thead>
          <tr>
            <th scope="col"><span className="sr-only">Tracker</span></th>
            <th scope="col" className="pl-4 text-[10px] font-semibold uppercase tracking-oo-eyebrow text-oo-esg-text text-right">
              Live
            </th>
            <th scope="col" className="pl-4 text-[10px] font-semibold uppercase tracking-oo-eyebrow text-oo-esg-text text-right">
              Operating
            </th>
            <th scope="col" className="pl-4 text-[10px] font-semibold uppercase tracking-oo-eyebrow text-oo-esg-text text-right">
              ≥50%
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map(([tracker, [live, operating, controlled]]) => (
            <TrackerRow
              key={tracker}
              label={TRACKER_LABELS[tracker] ?? tracker.replace(/_/g, " ")}
              live={live}
              operating={operating}
              controlled={controlled}
              maxLive={maxLive}
            />
          ))}
        </tbody>
      </table>
    </div>
  );
}

function TrackerRow({
  label,
  live,
  operating,
  controlled,
  maxLive,
}: {
  label: string;
  live: number;
  operating: number;
  controlled: number;
  maxLive: number;
}) {
  const pct = maxLive > 0 ? (live / maxLive) * 100 : 0;
  return (
    <tr>
      <th scope="row" className="w-full max-w-0 pt-1 align-middle text-left font-normal">
        <div className="min-w-0">
          <div className="text-[11px] text-oo-esg-strong font-medium truncate">{label}</div>
          <div className="h-1 rounded-full bg-oo-esg-tint overflow-hidden mt-0.5">
            <div
              className="h-full rounded-full bg-oo-esg-accent"
              style={{ width: `${pct}%` }}
            />
          </div>
        </div>
      </th>
      <td className="pl-4 pt-1 align-middle text-oo-meta font-mono tabular-nums text-oo-esg-strong text-right">
        {live.toLocaleString()}
      </td>
      <td className="pl-4 pt-1 align-middle text-oo-meta font-mono tabular-nums text-oo-esg-text text-right">
        {operating.toLocaleString()}
      </td>
      <td
        className={`pl-4 pt-1 align-middle text-oo-meta font-mono tabular-nums text-right ${
          controlled > 0 ? "text-oo-esg-strong font-semibold" : "text-oo-esg-text"
        }`}
      >
        {controlled.toLocaleString()}
      </td>
    </tr>
  );
}

function statusFootnote(statuses: Record<string, number>): string | null {
  const parts: string[] = [];
  for (const key of ["mothballed", "retired", "cancelled"] as const) {
    const n = statuses[key] ?? 0;
    if (n > 0) parts.push(`${n.toLocaleString()} ${key}`);
  }
  return parts.length > 0 ? `plus ${parts.join(" · ")}` : null;
}

// ---------------------------------------------------------------------
// EitiCard — payments-to-governments card for an EITI hit
// ---------------------------------------------------------------------

interface EitiRevenueYear {
  year: string | null;
  organisation_id: string;
  total_usd: number;
  rows: { label: string | null; revenue: number | null; currency: string | null; gfs_label: string | null }[];
}

interface EitiBundle {
  country: string;
  identification: string;
  entity_name: string | null;
  organisations: { id: string; year: string | null; label: string | null }[];
  revenue_years: EitiRevenueYear[];
  streams: Record<string, number>;
  total_usd: number;
  years: string[];
  /** Which key joined the subject (Phase 306); absent on a deepen read. */
  matched_via?: string | null;
}

function formatUsd(v: number): string {
  if (v >= 1_000_000_000) return `$${(v / 1_000_000_000).toFixed(1)}B`;
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(1)}M`;
  if (v >= 1_000) return `$${Math.round(v / 1_000).toLocaleString()}k`;
  return `$${Math.round(v).toLocaleString()}`;
}

function EitiCard({ hit }: { hit: SourceHit }) {
  const raw = hit.raw as unknown as EitiBundle;
  const streams = Object.entries(raw.streams ?? {}).slice(0, 6);
  const maxStream = streams.length ? Math.max(...streams.map(([, v]) => v)) : 0;
  const years = raw.years ?? [];

  return (
    <div className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 overflow-hidden">
      <div className="px-5 pt-4 pb-4 border-b border-oo-esg-border/60">
        <SourceTag sourceId="eiti" />
        <h3 className="font-head font-bold text-oo-lead text-oo-esg-strong leading-snug">
          {hit.name}
        </h3>
        <div className="text-[11px] font-mono text-oo-esg-text mt-0.5">
          {eitiIdentLine(raw.country, raw.identification)}
        </div>
        {eitiLinkNote(raw.matched_via) && (
          <p className="text-oo-meta text-oo-esg-text mt-1">{eitiLinkNote(raw.matched_via)}</p>
        )}

        <div className="mt-4">
          <div className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1">
            Payments to governments ·{" "}
            <a
              href="https://eiti.org/open-data"
              target="_blank"
              rel="noreferrer"
              className="underline underline-offset-2 hover:text-oo-esg-strong"
            >
              EITI
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          </div>
          <div className="flex items-end gap-3">
            <span className="font-head font-bold leading-none text-[2.6rem] text-oo-esg-text tabular-nums">
              {raw.total_usd > 0 ? formatUsd(raw.total_usd) : years.length.toLocaleString()}
            </span>
            <div className="pb-1">
              <div className="text-oo-small font-semibold text-oo-esg-text">
                {raw.total_usd > 0 ? "USD disclosed" : `reporting year${years.length === 1 ? "" : "s"}`}
              </div>
              <div className="text-[11px] text-oo-esg-text">
                {years.length > 0 &&
                  (years.length > 1
                    ? `${years[years.length - 1]}–${years[0]} · ${years.length} reporting years`
                    : `reported ${years[0]}`)}
              </div>
            </div>
          </div>
        </div>

        {streams.length > 0 && (
          <div className="mt-4 space-y-2">
            {streams.map(([label, value]) => (
              <div key={label}>
                <div className="flex items-baseline justify-between mb-1">
                  <span className="text-[11px] text-oo-esg-strong font-medium">{label}</span>
                  <span className="text-[11px] font-mono text-oo-esg-strong">{formatUsd(value)}</span>
                </div>
                <div className="h-1.5 rounded-full bg-oo-esg-tint overflow-hidden">
                  <div
                    className="h-full rounded-full bg-oo-esg-accent"
                    style={{ width: `${maxStream > 0 ? (value / maxStream) * 100 : 0}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        )}

        <p className="mt-3 text-[10px] text-oo-esg-text">
          GFS-classified fiscal disclosures under the EITI Standard · EITI
          International Secretariat, eiti.org
        </p>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// WikirateCard — community-researched ESG metric answers
// ---------------------------------------------------------------------

interface WikirateAnswer {
  metric_designer: string | null;
  metric_name: string | null;
  year: number | null;
  value: unknown;
  answer_url: string | null;
}

interface WikirateBundle {
  card_id: number;
  name: string;
  wikirate_url: string;
  // Wikirate 2.0 company page (same card id); absent on pre-Phase-321 runs,
  // platform.wikirate.org on runs from 10 Oct to 1 Nov 2026.
  platform_url?: string | null;
  // "rest" when Wikirate 2.0's REST API answered; absent on legacy runs.
  api?: string | null;
  matched_by: string;
  identifiers: Record<string, unknown>;
  total_answers: number;
  latest_answers: WikirateAnswer[];
}

function formatAnswerValue(value: unknown): string {
  if (value === null || value === undefined) return "—";
  if (typeof value === "number") {
    return Math.abs(value) >= 1000 ? value.toLocaleString() : String(value);
  }
  if (Array.isArray(value)) return value.slice(0, 3).join(", ");
  const text = String(value);
  return text.length > 60 ? `${text.slice(0, 57)}…` : text;
}

function WikirateCard({ hit }: { hit: SourceHit }) {
  const raw = hit.raw as unknown as WikirateBundle;
  const answers = (raw.latest_answers ?? []).slice(0, 6);
  const total = raw.total_answers ?? 0;
  const links = wikirateCardLinks(raw);
  const entityUrl = links.entity;

  return (
    <div className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 overflow-hidden">
      <div className="px-5 pt-4 pb-4">
        <SourceTag sourceId="wikirate" />
        <h3 className="font-head font-bold text-oo-lead text-oo-esg-strong leading-snug">
          {hit.name}
        </h3>
        <div className="text-[11px] font-mono text-oo-esg-text mt-0.5">
          {raw.matched_by === "wikidata_qid" ? "Wikidata match" : "LEI match"} ·
          card ~{raw.card_id}
        </div>

        <div className="mt-4">
          <div className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1">
            ESG data points ·{" "}
            <a
              href={entityUrl}
              target="_blank"
              rel="noreferrer"
              className="underline underline-offset-2 hover:text-oo-esg-strong"
            >
              Wikirate
              <span className="sr-only"> (opens in new tab)</span>
            </a>
          </div>
          <div className="flex items-end gap-3">
            <span className="font-head font-bold leading-none text-[2.6rem] text-oo-esg-text tabular-nums">
              {total.toLocaleString()}
            </span>
            <div className="pb-1">
              <div className="text-oo-small font-semibold text-oo-esg-text">
                metric answers
              </div>
              <div className="text-[11px] text-oo-esg-text">
                community-researched · latest value per metric below
              </div>
            </div>
          </div>
        </div>

        {answers.length > 0 && (
          <div className="mt-4 space-y-1.5">
            {answers.map((a, i) => (
              <div
                key={`${a.metric_name}-${i}`}
                className="flex items-baseline justify-between gap-3"
              >
                <span className="text-[11px] text-oo-esg-strong font-medium min-w-0 truncate">
                  {a.answer_url ? (
                    <a
                      href={a.answer_url}
                      target="_blank"
                      rel="noreferrer"
                      className="underline decoration-dotted underline-offset-2"
                    >
                      {a.metric_name ?? "Metric"}
                      <span className="sr-only"> (opens in new tab)</span>
                    </a>
                  ) : (
                    a.metric_name ?? "Metric"
                  )}
                  {a.metric_designer && (
                    <span className="text-oo-esg-text"> · {a.metric_designer}</span>
                  )}
                </span>
                <span className="text-[11px] font-mono text-oo-esg-strong shrink-0">
                  {a.year && <span className="text-oo-esg-text">{a.year} · </span>}
                  {formatAnswerValue(a.value)}
                </span>
              </div>
            ))}
          </div>
        )}

        {links.footer.map((link, i) => (
          <a
            key={link.href + link.label}
            href={link.href}
            target="_blank"
            rel="noreferrer"
            className={`${i === 0 ? "mt-3 inline-block" : "mt-1 block"} text-oo-meta font-semibold text-oo-esg-text underline underline-offset-2 hover:text-oo-esg-strong`}
          >
            {link.label}
            <span className="sr-only"> (opens in new tab)</span>
          </a>
        ))}

        <p className="mt-3 text-[10px] text-oo-esg-text">
          Open ESG metric answers researched by the Wikirate community ·
          Wikirate.org, CC BY 4.0
        </p>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// Source attribution — every ESG card and tile names its data origin
// ---------------------------------------------------------------------


function SourceTag({ sourceId }: { sourceId: string }) {
  const meta = ESG_SOURCE_META[sourceId];
  if (!meta) return null;
  return (
    <div className="mb-2 -mt-0.5 flex items-center gap-1.5">
      <span className="inline-block w-1.5 h-1.5 rounded-full bg-oo-esg-accent" />
      <span className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text">
        Data from{" "}
        <a
          href={meta.href}
          target="_blank"
          rel="noreferrer"
          className="underline underline-offset-2 hover:text-oo-esg-strong"
        >
          {meta.org}
          <span className="sr-only"> (opens in new tab)</span>
        </a>{" "}
        · {meta.licence}
      </span>
    </div>
  );
}

// ---------------------------------------------------------------------
// ClimateTRACECard — card for a Climate TRACE / GEM hit
// ---------------------------------------------------------------------

function GemPartyChips({ heading, chips }: { heading: string; chips: GemPartyChip[] }) {
  return (
    <div className="mt-3 pt-3 border-t border-oo-esg-border/60">
      <span className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mr-2">
        {heading}
      </span>
      {chips.map((p) => (
        <span
          key={p.id}
          className="inline-block text-[11px] font-mono text-oo-esg-strong bg-oo-esg-tint border border-oo-esg-border rounded px-1.5 py-0.5 mr-1"
        >
          {p.name}
          {p.share !== null && <span className="text-oo-esg-text"> · {p.share}%</span>}
        </span>
      ))}
    </div>
  );
}

function ClimateTRACECard({
  hit,
  preloadedStmtCount,
  preloadedBreakdown,
  disclosure,
}: {
  hit: SourceHit;
  preloadedStmtCount?: number;
  preloadedBreakdown?: BodsBreakdown;
  /** What Climate TRACE (GEM's ownership data) says about the subject's
   *  owners — the one ownership source on this tab. Same chips as a
   *  QuickCheck card. */
  disclosure?: SourceDisclosure;
}) {
  const [showDiagram,    setShowDiagram]    = useState(false);
  const [showStatements, setShowStatements] = useState(false);
  const [showJson,       setShowJson]       = useState(false);
  const [detail,     setDetail]     = useState<DeepenResponse | null>(null);
  const [loading,    setLoading]    = useState(false);
  const [fetchError, setFetchError] = useState<string | null>(null);
  const panelId = useId();

  const raw = hit.raw as Record<string, unknown>;
  const emissions = (raw.emissions ?? {}) as {
    total_co2e_tonnes?: number;
    unit?: string;
    year?: number;
    by_sector?: Record<string, number>;
  };
  // Direct owners (relationships CSV) and the parents not already among them,
  // never the entity itself — the same rules the BODS mapper applies.
  const { owners, parents } = gemOwnershipChips(raw);
  const projects = (raw.projects ?? null) as GeotProjects | null;
  const ownership = (raw.ownership ?? null) as {
    group_asset_count?: number;
    subsidiary_count?: number;
  } | null;
  const totalCo2e = emissions.total_co2e_tonnes ?? 0;
  const bySector = emissions.by_sector ?? {};
  const year = emissions.year ?? 2024;
  const formatted = totalCo2e > 0 ? formatCo2e(totalCo2e) : null;
  const [liveProjects, operatingProjects, controlledProjects] = projects?.total ?? [0, 0, 0];
  const footnote = projects ? statusFootnote(projects.statuses) : null;
  // August 2026 GEOT lifecycle fields — context, deliberately not risk.
  const statusBanner = entityStatusBanner(raw.entity_status);
  const jointVenture = isJointVenture(raw.entity_status);

  const anyOpen = showDiagram || showStatements || showJson;
  const stmtCount = detail?.bods.length ?? preloadedStmtCount ?? 0;
  const hasKnownCount = detail !== null || preloadedStmtCount !== undefined;

  // Graph-flavoured subtitle for the Visualise strip (matches the other source
  // cards): use the loaded detail, else the streamed entity/relationship split,
  // else a descriptive label.
  const breakdown: BodsBreakdown | undefined = detail
    ? {
        entities: detail.bods.filter((s) => (s as Record<string, unknown>).recordType === "entity").length,
        relationships: detail.bods.filter((s) => (s as Record<string, unknown>).recordType === "relationship").length,
      }
    : preloadedBreakdown;
  const graphMeta = breakdown
    ? `${breakdown.entities} ${breakdown.entities === 1 ? "entity" : "entities"} · ${breakdown.relationships} ${breakdown.relationships === 1 ? "relationship" : "relationships"}`
    : "Interactive ownership & control graph";
  // A single (or zero) statement is not a graph — hide the strip once known.
  const showGraphStrip = !hasKnownCount || stmtCount > 1;

  useEffect(() => {
    if (!showGraphStrip && showDiagram) setShowDiagram(false);
  }, [showGraphStrip, showDiagram]);

  async function ensureFetched() {
    if (detail || loading) return;
    setLoading(true);
    setFetchError(null);
    try {
      const data = await deepen(hit.source_id, hit.hit_id);
      setDetail(data);
    } catch (e) {
      setFetchError(String(e));
    } finally {
      setLoading(false);
    }
  }

  function toggleDiagram()    { ensureFetched(); setShowDiagram(v    => !v); }
  function toggleStatements() { ensureFetched(); setShowStatements(v => !v); }
  function toggleJson()       { ensureFetched(); setShowJson(v       => !v); }

  return (
    <div className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 overflow-hidden">
      <div className="px-5 pt-4 pb-3 border-b border-oo-esg-border/60">
        <SourceTag sourceId="climatetrace" />
        <h3 className="font-head font-bold text-oo-lead text-oo-esg-strong leading-snug">
          {hit.name}
          {hit.is_stub && (
            <span className="ml-2 text-[11px] font-mono bg-amber-50 text-amber-800 border border-amber-200 rounded px-1.5 py-0.5">
              stub
            </span>
          )}
        </h3>
        <div className="text-[11px] font-mono text-oo-esg-text mt-0.5">
          GEM entity {hit.identifiers.gem_entity_id}
          {jointVenture && (
            <Chip tone="context" className="ml-2 font-body align-middle">
              {JOINT_VENTURE_LABEL}
            </Chip>
          )}
        </div>
        <DisclosureChips disclosure={disclosure} className="mt-3" />

        {/* Entity status — dissolved / amalgamated, with the ownership trail
            forward when the successor's LEI is known. Context voice on
            purpose: the ESG card asserts structure, never risk. */}
        {statusBanner && (
          <div className="mt-3 rounded-oo border border-oo-esg-border bg-oo-esg-tint/60 px-3 py-2 text-oo-small text-oo-esg-strong">
            {statusBanner.text}
            {statusBanner.followHref && (
              <>
                {" "}
                <a
                  href={statusBanner.followHref}
                  className="font-semibold underline underline-offset-2 hover:text-oo-esg-strong whitespace-nowrap"
                >
                  {FOLLOW_FORWARD_LABEL} →
                </a>
              </>
            )}
            {statusBanner.urls.length > 0 && (
              <div className="mt-1 text-oo-meta text-oo-esg-text">
                Status source:{" "}
                {statusBanner.urls.map((u, i) => (
                  <span key={u}>
                    {i > 0 && " · "}
                    <a
                      href={u}
                      target="_blank"
                      rel="noreferrer"
                      className="underline underline-offset-2 hover:text-oo-esg-strong"
                    >
                      {new URL(u).hostname.replace(/^www\./, "")}
                      <span className="sr-only"> (opens in new tab)</span>
                    </a>
                  </span>
                ))}
              </div>
            )}
          </div>
        )}

        {/* Two-stat header: emissions | project portfolio */}
        {(formatted || liveProjects > 0) && (
          <div className="mt-4 grid grid-cols-1 sm:grid-cols-2 gap-x-6 gap-y-4">
            {formatted ? (
              <div>
                <div className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1">
                  Emissions ·{" "}
                  <a
                    href="https://climatetrace.org/"
                    target="_blank"
                    rel="noreferrer"
                    className="underline underline-offset-2 hover:text-oo-esg-strong"
                  >
                    Climate TRACE
                    <span className="sr-only"> (opens in new tab)</span>
                  </a>
                </div>
                <div className="flex items-end gap-3">
                  <span className="font-head font-bold leading-none text-[2.6rem] text-oo-esg-text tabular-nums">
                    {formatted.value}
                  </span>
                  <div className="pb-1">
                    <div className="text-oo-small font-semibold text-oo-esg-text">
                      {formatted.unit}
                    </div>
                    <div className="text-[11px] text-oo-esg-text">
                      {year} · direct assets
                    </div>
                  </div>
                </div>
              </div>
            ) : (
              <div className="hidden sm:block" />
            )}

            {liveProjects > 0 && (
              <div>
                <div className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1">
                  Projects ·{" "}
                  <a
                    href="https://globalenergymonitor.org/projects/global-energy-ownership-tracker"
                    target="_blank"
                    rel="noreferrer"
                    className="underline underline-offset-2 hover:text-oo-esg-strong"
                  >
                    GEM Ownership Tracker
                    <span className="sr-only"> (opens in new tab)</span>
                  </a>
                </div>
                <div className="flex items-end gap-3">
                  <span className="font-head font-bold leading-none text-[2.6rem] text-oo-esg-text tabular-nums">
                    {liveProjects.toLocaleString()}
                  </span>
                  <div className="pb-1">
                    <div className="text-oo-small font-semibold text-oo-esg-text">
                      live project{liveProjects === 1 ? "" : "s"}
                    </div>
                    <div className="text-[11px] text-oo-esg-text">
                      {operatingProjects.toLocaleString()} operating ·{" "}
                      {controlledProjects.toLocaleString()} ≥50% controlled
                    </div>
                  </div>
                </div>
              </div>
            )}
          </div>
        )}

        {!formatted && liveProjects === 0 && !hit.is_stub && (
          <p className="mt-3 text-oo-small text-oo-esg-text italic">
            Emissions and project data not available for this entity.
          </p>
        )}

        {projects && Object.keys(projects.trackers).length > 0 && (
          <>
            <TrackerTable projects={projects} />
            <div className="mt-1.5 flex items-baseline justify-between gap-2 flex-wrap">
              {footnote ? (
                <span className="text-[11px] text-oo-esg-text">{footnote}</span>
              ) : <span />}
              {projects.meta?.release && (
                <span className="text-[10px] text-oo-esg-text">
                  GEOT {projects.meta.release} · ≥50% effective share = controlled
                </span>
              )}
            </div>
          </>
        )}

        {ownership &&
          ((ownership.subsidiary_count ?? 0) > 0 ||
            (ownership.group_asset_count ?? 0) > 0) && (
          <div className="mt-2 text-[11px] text-oo-esg-text">
            Group reach: {(ownership.subsidiary_count ?? 0).toLocaleString()}{" "}
            subsidiaries · {(ownership.group_asset_count ?? 0).toLocaleString()}{" "}
            Climate TRACE assets group-wide
            {(ownership.subsidiary_count ?? 0) > 0 &&
              " · the directly owned entities are listed in the Subsidiaries tab"}
          </div>
        )}

        {Object.keys(bySector).length > 0 && (
          <SectorBars bySector={bySector} totalCo2e={totalCo2e} />
        )}

        {owners.length > 0 && <GemPartyChips heading={gemChipHeading("owners", owners.length)} chips={owners} />}
        {parents.length > 0 && <GemPartyChips heading={gemChipHeading("parents", parents.length)} chips={parents} />}

        {/* Visualise — primary invitation strip (the ESG teal, to match the card),
            aligned with the "Explore the ownership graph" CTA on the other source
            cards. Hidden when the source returns ≤ 1 statement. */}
        {showGraphStrip && (
        <button
          type="button"
          onClick={toggleDiagram}
          aria-expanded={showDiagram}
          aria-controls={panelId}
          className="mt-3 w-full flex items-center gap-3 rounded-oo border border-oo-esg-border bg-oo-esg-tint px-3 py-2 text-left transition-colors hover:bg-oo-esg-border/70"
        >
          <span className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md bg-oo-esg-accent text-white">
            <svg width="14" height="14" viewBox="0 0 12 12" fill="none" aria-hidden="true">
              <circle cx="6" cy="2.5" r="1.8" stroke="currentColor" strokeWidth="1.2"/>
              <circle cx="2" cy="9.5" r="1.8" stroke="currentColor" strokeWidth="1.2"/>
              <circle cx="10" cy="9.5" r="1.8" stroke="currentColor" strokeWidth="1.2"/>
              <line x1="6" y1="4.3" x2="2.8" y2="7.7" stroke="currentColor" strokeWidth="1.2" strokeLinecap="round"/>
              <line x1="6" y1="4.3" x2="9.2" y2="7.7" stroke="currentColor" strokeWidth="1.2" strokeLinecap="round"/>
            </svg>
          </span>
          <span className="min-w-0 flex-1">
            <span className="block text-oo-small font-semibold text-oo-esg-strong leading-tight">
              {showDiagram ? "Hide ownership graph" : "Explore the ownership graph"}
            </span>
            <span className="block text-[11px] font-mono text-oo-esg-text truncate">
              {graphMeta}
            </span>
          </span>
          <svg width="14" height="14" viewBox="0 0 12 12" fill="none" aria-hidden="true"
            className={`shrink-0 text-oo-esg-text transition-transform ${showDiagram ? "rotate-90" : ""}`}>
            <path d="M4.5 2.5 L8 6 L4.5 9.5" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round"/>
          </svg>
        </button>
        )}

        {/* Secondary drill-downs — quieter than the graph CTA. */}
        <div className={`flex flex-wrap gap-4 text-[11px] font-mono ${showGraphStrip ? "mt-2" : "mt-3"}`}>
          <button type="button" onClick={toggleStatements} aria-expanded={showStatements} aria-controls={panelId}
            className={`hover:underline ${showStatements ? "text-oo-esg-text" : "text-oo-esg-text hover:text-oo-esg-strong"}`}>
            {showStatements ? "Hide statements" : (
              hasKnownCount ? `${stmtCount} statement${stmtCount === 1 ? "" : "s"}` : "Statements"
            )}
          </button>
          <button type="button" onClick={toggleJson} aria-expanded={showJson} aria-controls={panelId}
            className={`hover:underline ${showJson ? "text-oo-esg-text" : "text-oo-esg-text hover:text-oo-esg-strong"}`}>
            {showJson ? "Hide JSON" : "Raw JSON"}
          </button>
        </div>
      </div>

      {anyOpen && (
        <div id={panelId} className="px-5 py-4 bg-white/60 text-oo-meta">
          {loading && <p className="text-oo-esg-text" role="status">Fetching…</p>}
          {fetchError && <p className="text-red-700" role="alert">{fetchError}</p>}
          {detail && (
            <DeepenBlock
              detail={detail}
              showDiagram={showDiagram}
              showStatements={showStatements}
              showJson={showJson}
            />
          )}
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------
// Summary tiles — one per ESG hit; the full card expands on click
// ---------------------------------------------------------------------

function tileStats(hit: SourceHit): { stat: string; unit: string; sub: string } {
  if (hit.source_id === "eiti") {
    const raw = hit.raw as unknown as EitiBundle;
    const years = raw.years ?? [];
    const span =
      years.length > 1
        ? `${years[years.length - 1]}–${years[0]}`
        : years[0] ?? "";
    if ((raw.total_usd ?? 0) > 0) {
      return {
        stat: formatUsd(raw.total_usd),
        unit: "to governments",
        sub: span ? `USD disclosed · ${span}` : "USD disclosed",
      };
    }
    return {
      stat: years.length.toLocaleString(),
      unit: `reporting year${years.length === 1 ? "" : "s"}`,
      sub: span,
    };
  }
  if (hit.source_id === "eiti_assessment") {
    // The count is the declared-subsidiary list; a company EITI assessed but
    // filed no list for still gets a tile, in the same voice, rather than
    // vanishing from a grid that is meant to show what each source published.
    return assessmentTile(hit.raw as unknown as EitiAssessmentBundle);
  }
  if (hit.source_id === "eiti_zambia") {
    return zambiaTile(hit.raw as unknown as EitiZambiaBundle);
  }
  if (hit.source_id === "estma") {
    return estmaTile(hit.raw as unknown as EstmaBundle);
  }
  if (hit.source_id === "nrgi_noc") {
    return nrgiTile(hit.raw as unknown as NrgiNocBundle);
  }
  if (hit.source_id === "wikirate") {
    const raw = hit.raw as unknown as WikirateBundle;
    return {
      stat: (raw.total_answers ?? 0).toLocaleString(),
      unit: "ESG data points",
      sub: "community-researched metrics",
    };
  }
  // climatetrace / GEM
  const raw = hit.raw as Record<string, unknown>;
  const emissions = (raw.emissions ?? {}) as { total_co2e_tonnes?: number; year?: number };
  const projects = (raw.projects ?? null) as GeotProjects | null;
  const totalCo2e = emissions.total_co2e_tonnes ?? 0;
  const [liveProjects] = projects?.total ?? [0];
  if (totalCo2e > 0) {
    const fmt = formatCo2e(totalCo2e);
    return {
      stat: fmt.value,
      unit: fmt.unit,
      sub:
        liveProjects > 0
          ? `${emissions.year ?? 2024} · ${liveProjects.toLocaleString()} live projects`
          : `${emissions.year ?? 2024} · direct assets`,
    };
  }
  if (liveProjects > 0) {
    return {
      stat: liveProjects.toLocaleString(),
      unit: `live project${liveProjects === 1 ? "" : "s"}`,
      sub: "GEM Ownership Tracker",
    };
  }
  return { stat: "—", unit: "", sub: "no emissions or project data" };
}

function EsgTile({
  hit,
  expanded,
  onToggle,
}: {
  hit: SourceHit;
  expanded: boolean;
  onToggle: () => void;
}) {
  const meta = ESG_SOURCE_META[hit.source_id];
  const { stat, unit, sub } = tileStats(hit);
  return (
    <button
      type="button"
      onClick={onToggle}
      aria-expanded={expanded}
      className={`text-left rounded-oo border px-4 py-3 transition-colors ${
        expanded
          ? "border-oo-esg-accent bg-oo-esg-tint/70"
          : "border-oo-esg-border bg-oo-esg-bg/40 hover:bg-oo-esg-tint/50"
      }`}
    >
      <div className="text-[10px] font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1.5">
        {meta?.org ?? sourceLabel(hit.source_id)}
      </div>
      <div className="flex items-baseline gap-2">
        <span className="font-head font-bold leading-none text-[1.7rem] text-oo-esg-text tabular-nums">
          {stat}
        </span>
        <span className="text-oo-meta font-semibold text-oo-esg-text">{unit}</span>
      </div>
      <div className="mt-1 flex items-center justify-between gap-2">
        <span className="text-[11px] text-oo-esg-text truncate">{sub}</span>
        <span className="flex items-center gap-1 shrink-0 text-[11px] font-mono text-oo-esg-text">
          {expanded ? "Hide" : "Detail"}
          <svg
            width="11" height="11" viewBox="0 0 12 12" fill="none" aria-hidden="true"
            className={`transition-transform ${expanded ? "rotate-90" : ""}`}
          >
            <path d="M4.5 2.5 L8 6 L4.5 9.5" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </span>
      </div>
    </button>
  );
}

// ---------------------------------------------------------------------
// EsgPanel — collapsible ESG section
// ---------------------------------------------------------------------

export function EsgPanel({
  buckets,
  pendingCount = 0,
  bodsCountMap = {},
  bodsBreakdownMap = {},
  onPanelError,
  onRecovered,
  onOpenSubsidiaries,
  disclosureStatus = null,
  arrivedSource = null,
  onBackToOwners,
}: {
  buckets: SourceBucket[];
  pendingCount?: number;
  bodsCountMap?: Record<string, number>;
  bodsBreakdownMap?: Record<string, BodsBreakdown>;
  /** Kept for the call site; since Phase 185 no card on this tab fetches
   *  outside the lookup pipeline (the EITI cross-reference moved to the
   *  Subsidiaries tab), so nothing here reports a panel error today. */
  onPanelError?: (e: PanelError) => void;
  onRecovered?: (panel: PanelId) => void;
  /** The EITI card's pointer to the Subsidiaries tab. */
  onOpenSubsidiaries?: () => void;
  /** The run's `disclosure_status`; Climate TRACE's entry is chipped on its card. */
  disclosureStatus?: DisclosureStatusPayload | null;
  /** The source the owners table sent the reader to: its card opens. */
  arrivedSource?: ArrivedSource | null;
  onBackToOwners?: () => void;
}) {
  // Per-hit expansion for the summary tiles. Unset entries fall back to the
  // default rule: a lone ESG hit shows its full card without an extra click;
  // two or more start as tiles only.
  const [expandedMap, setExpandedMap] = useState<Record<string, boolean>>({});
  const allHits = buckets.flatMap((b) => b.hits);
  const hitCount = allHits.length;
  const isExpanded = (key: string) => expandedMap[key] ?? hitCount === 1;
  const toggle = (key: string) =>
    setExpandedMap((m) => ({ ...m, [key]: !isExpanded(key) }));

  const arrivedKeys = allHits
    .filter((h) => h.source_id === arrivedSource?.id)
    .map((h) => `${h.source_id}:${h.hit_id}`)
    .join("\n");
  useEffect(() => {
    if (!arrivedKeys) return;
    setExpandedMap((m) => ({ ...m, ...Object.fromEntries(arrivedKeys.split("\n").map((k) => [k, true])) }));
  }, [arrivedKeys, arrivedSource?.visit]);

  // `#source-<id>` is the card's address here as on QuickCheck. A source with
  // several cards is addressed at its first.
  const shown = allHits.filter((hit) => isExpanded(`${hit.source_id}:${hit.hit_id}`));
  const anchored = (sourceId: string, key: string, first: boolean, card: ReactNode) => (
    <div key={key} id={first ? `source-${sourceId}` : undefined} className="scroll-mt-4">
      {first && arrivedSource?.id === sourceId && onBackToOwners && <BackToComparison onBack={onBackToOwners} />}
      {card}
    </div>
  );

  return (
    <>
      {/* No divider heading, no self-titling collapse header. Both said
          "Environmental, Social, and Governance (ESG) Data" — once above the
          card and once inside it — for a panel whose own tab already says
          Climate & ESG. A card that *is* the tabpanel does not need a control
          to hide itself, either: the way to hide it is to pick another tab. */}
      <PanelSection
        title="What was published"
        aside={`${hitCount} result${hitCount === 1 ? "" : "s"} · ${buckets.length} source${buckets.length === 1 ? "" : "s"}`}
      >
        <div className="space-y-4">
            <p className="text-oo-small leading-[1.65] text-oo-esg-text bg-oo-esg-bg border border-oo-esg-border rounded-oo px-3 py-2">
              <span className="font-semibold">ESG context only.</span> Data
              from{" "}
              <a
                href="https://globalenergymonitor.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                Global Energy Monitor
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (CC BY 4.0),{" "}
              <a
                href="https://climatetrace.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                Climate TRACE
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (CC BY 4.0), the{" "}
              <a
                href="https://eiti.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                EITI
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (open data, attribution), the{" "}
              <a
                href="https://portal.zambiaeiti.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                Zambia EITI portal
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (ZEITI open data policy),{" "}
              <a
                href="https://www150.statcan.gc.ca/n1/pub/71-607-x/71-607-x2022008-eng.htm"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                Statistics Canada's ESTMA data
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (Statistics Canada Open Licence),{" "}
              <a
                href="https://www.nationaloilcompanydata.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                NRGI's National Oil Company Database
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (CC BY-SA 4.0) and{" "}
              <a
                href="https://wikirate.org/"
                target="_blank"
                rel="noreferrer"
                className="underline underline-offset-2 hover:text-oo-esg-strong"
              >
                Wikirate
                <span className="sr-only"> (opens in new tab)</span>
              </a>{" "}
              (CC BY 4.0). Emissions are satellite-derived estimates for
              directly owned assets; payments to governments are company
              disclosures under the EITI Standard or Canada's Extractive
              Sector Transparency Measures Act; NRGI's national oil company
              figures are its own compilation; Wikirate metrics are
              community-researched — not a beneficial ownership or
              sanctions check.
            </p>

            {/* Phase 306: a Zambian company can carry both EITI cards. */}
            {twoEitiPublishersNote(allHits.map((h) => h.source_id)) && (
              <p className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 px-4 py-3 text-oo-small text-oo-esg-strong">
                {twoEitiPublishersNote(allHits.map((h) => h.source_id))}
              </p>
            )}

            {/* An ESTMA card beside an EITI one: two disclosures, never added. */}
            {estmaAndEitiNote(allHits.map((h) => h.source_id)) && (
              <p className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 px-4 py-3 text-oo-small text-oo-esg-strong">
                {estmaAndEitiNote(allHits.map((h) => h.source_id))}
              </p>
            )}

            {/* NRGI beside EITI or ESTMA: one more account, never added. */}
            {nrgiAndOtherPaymentsNote(allHits.map((h) => h.source_id)) && (
              <p className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 px-4 py-3 text-oo-small text-oo-esg-strong">
                {nrgiAndOtherPaymentsNote(allHits.map((h) => h.source_id))}
              </p>
            )}

            {/* Summary tiles — one per hit, each naming its data origin.
                Clicking a tile expands the full card below the grid. */}
            {allHits.length > 0 && (
              <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
                {allHits.map((hit) => {
                  const key = `${hit.source_id}:${hit.hit_id}`;
                  return (
                    <EsgTile
                      key={key}
                      hit={hit}
                      expanded={isExpanded(key)}
                      onToggle={() => toggle(key)}
                    />
                  );
                })}
              </div>
            )}

            {shown.map((hit, i) =>
              anchored(
                hit.source_id,
                `${hit.source_id}:${hit.hit_id}`,
                shown.findIndex((h) => h.source_id === hit.source_id) === i,
                hit.source_id === "eiti" ? (
                  <EitiCard hit={hit} />
                ) : hit.source_id === "eiti_assessment" ? (
                  <EitiAssessmentCard
                    hit={hit}
                    onPanelError={onPanelError}
                    onRecovered={onRecovered}
                    onOpenSubsidiaries={onOpenSubsidiaries}
                  />
                ) : hit.source_id === "eiti_zambia" ? (
                  <EitiZambiaCard hit={hit} />
                ) : hit.source_id === "estma" ? (
                  <EstmaCard hit={hit} />
                ) : hit.source_id === "nrgi_noc" ? (
                  <NrgiNocCard hit={hit} />
                ) : hit.source_id === "wikirate" ? (
                  <WikirateCard hit={hit} />
                ) : (
                  <ClimateTRACECard
                    hit={hit}
                    preloadedStmtCount={bodsCountMap[`${hit.source_id}:${hit.hit_id}`]}
                    preloadedBreakdown={bodsBreakdownMap[`${hit.source_id}:${hit.hit_id}`]}
                    disclosure={disclosureStatus?.sources[hit.source_id]}
                  />
                ),
              ),
            )}

            {Array.from({ length: pendingCount }).map((_, i) => (
              <SkeletonSourceCard key={`esg-pending-${i}`} />
            ))}

            {buckets
              .filter((b) => b.error && b.hits.length === 0)
              .map((b) => (
                <div
                  key={b.sourceId}
                  id={`source-${b.sourceId}`}
                  role="alert"
                  className="rounded-oo border border-oo-warn-border bg-oo-warn-bg px-4 py-3 text-oo-small text-oo-warn-text"
                >
                  <span className="font-semibold">{b.sourceName}:</span>{" "}
                  {b.error}
                </div>
              ))}
        </div>
      </PanelSection>
    </>
  );
}
