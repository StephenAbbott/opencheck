/**
 * NrgiNocCard — a national oil company's finances, production and transfers
 * to government from NRGI's National Oil Company Database, on the Climate &
 * ESG tab.
 *
 * Blocks, in the order a reader needs them: the latest year (transfers to
 * government and their breakdown, finances, operations, how the report was
 * prepared, where NRGI took the figures from); earlier years, one line each.
 *
 * ## What this card must never do
 *
 * **Say who owns the company.** NRGI lists it as a national oil company and
 * publishes no state share or owner.
 *
 * **Present NRGI's figures as the company's accounts.** They are NRGI's,
 * mostly converted to US dollars and partly derived; the card says so.
 *
 * **Show a blank as zero**, or add NRGI's figures to EITI's or ESTMA's.
 *
 * **Present the LEI as NRGI's.** The file names companies by a short name; the
 * LEI is a reviewed name match, graded on `MatchConfidenceChip`.
 */
import type { SourceHit } from "../../lib/api";
import {
  ANSWER_WORDS,
  TRANSFER_LABELS,
  dataSourceWords,
  figureSourceLabel,
  formatCount,
  formatUsdMillion,
  yearSpan,
  type NrgiAnswerKey,
  type NrgiCompany,
  type NrgiFigureKey,
  type NrgiNocBundle,
  type NrgiYear,
} from "../../lib/nrgiNoc";
import MatchConfidenceChip from "../ui/MatchConfidenceChip";
import { ESG_SOURCE_META } from "./esgSources";

function Eyebrow({ children }: { children: React.ReactNode }) {
  return (
    <div className="text-oo-meta font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text mb-1.5">
      {children}
    </div>
  );
}

function ExternalLink({ href, children }: { href: string; children: React.ReactNode }) {
  return (
    <a href={href} target="_blank" rel="noreferrer" className="underline underline-offset-2 hover:text-oo-esg-strong">
      {children}
      <span className="sr-only"> (opens in new tab)</span>
    </a>
  );
}

function Row({ label, value }: { label: string; value: string }) {
  return (
    <li className="flex items-baseline justify-between gap-3 text-oo-meta text-oo-esg-strong">
      <span>{label}</span>
      <span className="font-mono">{value}</span>
    </li>
  );
}

type Entry = [NrgiFigureKey, string, (v: number) => string];

/** One row per figure NRGI states, naming its source when it is not the year's. */
function rows(y: NrgiYear, entries: Entry[]) {
  return entries.flatMap(([key, label, fmt]) => {
    const v = y.figures[key];
    if (v === undefined) return [];
    const source = figureSourceLabel(y, key);
    return [<Row key={key} label={source ? `${label} (${source})` : label} value={fmt(v)} />];
  });
}

const pct = (v: number) => `${v.toLocaleString("en-GB", { maximumFractionDigits: 1 })}%`;

function LatestYear({ y }: { y: NrgiYear }) {
  const transfers = rows(y, [
    ["transfers_total", "Total transfers to government", formatUsdMillion],
    ...TRANSFER_LABELS.map(([key, label]): Entry => [key, label, formatUsdMillion]),
    ["transfers_share_of_revenue", "Transfers as a share of revenue", pct],
  ]);
  const finances = rows(y, [
    ["total_revenue", "Total revenue", formatUsdMillion],
    ["net_income", "Net income after taxes", formatUsdMillion],
    ["total_assets", "Total assets", formatUsdMillion],
    ["total_liabilities", "Total liabilities", formatUsdMillion],
  ]);
  const operations = rows(y, [
    ["production_boe_d", "Oil and gas production", (v) => `${formatCount(v)} boe/day`],
    ["reserves_boe", "Reserves", (v) => `${formatCount(v)} boe`],
    ["employees", "Employees", formatCount],
  ]);
  const answers = (Object.keys(ANSWER_WORDS) as NrgiAnswerKey[])
    .filter((k) => y.answers[k] !== undefined)
    .map((k) => ANSWER_WORDS[k][y.answers[k] ? 0 : 1]);
  const source = dataSourceWords(y.data_source);
  const mixed = Object.keys(y.figure_sources ?? {}).length > 0;
  return (
    <section aria-label={`NRGI figures for ${y.year}`} className="space-y-3">
      <div className="text-oo-small font-semibold text-oo-esg-strong">{y.year}</div>
      {transfers.length > 0 && (
        <div>
          <Eyebrow>Transfers to government</Eyebrow>
          <ul className="space-y-0.5">{transfers}</ul>
        </div>
      )}
      {finances.length > 0 && (
        <div>
          <Eyebrow>Finances</Eyebrow>
          <ul className="space-y-0.5">{finances}</ul>
        </div>
      )}
      {operations.length > 0 && (
        <div>
          <Eyebrow>Operations</Eyebrow>
          <ul className="space-y-0.5">{operations}</ul>
        </div>
      )}
      {answers.length > 0 && (
        <div>
          <Eyebrow>The {y.year} report</Eyebrow>
          <p className="text-oo-meta text-oo-esg-strong">{answers.join(" · ")}</p>
        </div>
      )}
      {(source || y.documents.length > 0) && (
        <p className="text-oo-meta text-oo-esg-text">
          {source ? `NRGI took ${mixed ? "the figures not marked otherwise" : "these figures"} from ${source}` : "NRGI's sources"}
          {y.documents.length > 0 ? `: ${y.documents.join("; ")}` : ""}.
          {y.converted ? " NRGI converted the amounts to US dollars at World Bank exchange rates." : ""}
        </p>
      )}
    </section>
  );
}

function CompanyBlock({ company }: { company: NrgiCompany }) {
  const [latest, ...earlier] = company.years;
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-baseline gap-2">
        <span className="text-oo-small font-semibold text-oo-esg-strong">{company.name}</span>
        <span className="text-oo-meta text-oo-esg-text">
          {[company.country, company.production_group, yearSpan(company.years)].filter(Boolean).join(" · ")}
        </span>
      </div>
      {latest && <LatestYear y={latest} />}
      {earlier.length > 0 && (
        <section aria-label="Earlier years in NRGI's database">
          <Eyebrow>Earlier years</Eyebrow>
          <ul className="space-y-1">
            {earlier.map((y) => (
              <li key={y.year} className="flex items-baseline justify-between gap-3 text-oo-meta text-oo-esg-strong">
                <span className="font-semibold">{y.year}</span>
                <span className="font-mono">
                  {([["total_revenue", "revenue"], ["transfers_total", "to government"]] as const)
                    .map(([key, words]) => {
                      const v = y.figures[key];
                      if (v === undefined) return null;
                      const own = figureSourceLabel(y, key);
                      return `${words} ${formatUsdMillion(v)}${own ? ` (${own})` : ""}`;
                    })
                    .filter(Boolean)
                    .join(" · ") || "other figures only"}
                </span>
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  );
}

export function NrgiNocCard({ hit }: { hit: SourceHit }) {
  const raw = hit.raw as unknown as NrgiNocBundle;
  const meta = ESG_SOURCE_META.nrgi_noc;
  const companies = raw.companies ?? [];
  const first = companies[0];
  const gleifName = (raw.gleif_legal_name || hit.name || "").trim();

  return (
    <div className="rounded-oo border border-oo-esg-border bg-oo-esg-bg/40 overflow-hidden">
      <div className="px-5 pt-4 pb-4 space-y-4">
        <div>
          <div className="mb-2 -mt-0.5 flex items-center gap-1.5">
            <span className="inline-block w-1.5 h-1.5 rounded-full bg-oo-esg-accent" />
            <span className="text-oo-meta font-semibold tracking-oo-eyebrow uppercase text-oo-esg-text">
              Data from <ExternalLink href={raw.homepage || meta.href}>{meta.org}</ExternalLink> ·{" "}
              <ExternalLink href={raw.licence_url || "https://creativecommons.org/licenses/by-sa/4.0/"}>
                {meta.licence}
              </ExternalLink>
            </span>
          </div>
          <h3 className="font-head font-bold text-oo-lead text-oo-esg-strong leading-snug">
            National oil company figures (NRGI)
          </h3>
          <div className="mt-1 flex flex-wrap items-center gap-2">
            <MatchConfidenceChip confidence="medium" basis={first?.match.basis} />
          </div>
        </div>

        <p className="-mt-2 text-oo-meta text-oo-esg-text">
          NRGI's database names companies by a short name and carries no LEI. OpenCheck linked it to{" "}
          {gleifName || "this LEI"} through a name crosswalk reviewed by hand. NRGI includes the company as a national
          oil company; it publishes no ownership or state share, and OpenCheck reads none into it.
        </p>

        {companies.length > 1 && (
          <p className="text-oo-meta text-oo-esg-text">
            NRGI holds {companies.length} entries linked to this LEI. Each is shown with its own figures.
          </p>
        )}

        {companies.map((c) => (
          <CompanyBlock key={c.name} company={c} />
        ))}

        <p className="text-oo-meta text-oo-esg-text">
          Source: {raw.citation || "Natural Resource Governance Institute, National Oil Company Database"}
          {raw.edition ? `, ${raw.edition} edition` : ""}. Figures are as NRGI publishes them: amounts are mostly NRGI's
          conversion to US dollars, and some are NRGI's own calculations (net income is its net income from all
          revenues less income tax), so they can differ from the company's accounts. A blank in NRGI's data is not
          shown. {raw.not_for_investment || "NRGI says the data is not intended for use in investment decisions."} Not
          a beneficial ownership or sanctions check.{" "}
          {raw.terms_url ? <ExternalLink href={raw.terms_url}>NRGI's terms of use</ExternalLink> : null}
        </p>
      </div>
    </div>
  );
}
