/**
 * `/knowability` — what can be known about owners, by country, and
 * `/knowability/{slug}` for one country (the Knowability page ticket,
 * 23 Dec 2026).
 *
 * It is where a report's "What can be known" line leads: who can see a
 * country's register of beneficial owners, what OpenCheck reads there, and
 * when a person last checked. The words about a country come from the server
 * (`opencheck/knowability_pages.py`), which also keeps the table's working
 * notes back; this file lays them out. The marks are one hue on purpose: they
 * say how widely a register is open and never rate a country.
 */

import { useQuery } from "@tanstack/react-query";
import { useEffect, useId, useState, type MouseEvent, type ReactNode } from "react";

import { countriesDownloadUrl, fetchCountries, fetchCountryPage, type CountryPage, type CountryRow } from "../lib/api";
import {
  changeNote,
  checkedLabel,
  countryFilters,
  countryKey,
  countryPath,
  FIRST_ROWS,
  SUBMIT_DETAILS,
  submitDetailsUrl,
  visibleCountries,
  type CountryFilter,
} from "../lib/countries";
import { brandTitle } from "../lib/instance";
import { byCountryHref } from "../lib/knowabilityChain";
import { readableDate } from "../lib/readableDate";
import { KNOWABILITY_PATH, type View } from "../lib/views";
import { Button, Chip } from "./ui";

type Navigate = (view: View, path?: string) => void;

const LINK = "underline underline-offset-2 text-oo-blue hover:text-oo-burst";
const CARD = "min-w-0 bg-white border border-oo-rule rounded-oo p-4 sm:p-6";
const HOUR = 60 * 60 * 1000;

const OPEN_OWNERSHIP_MAP = "https://www.openownership.org/en/map/";
const FATF_RATINGS = "https://www.fatf-gafi.org/en/publications/Mutualevaluations/Assessment-ratings.html";
const TI_EU_RULES = "https://transparency.org/en/news/countdown-to-new-eu-beneficial-ownership-rules";

function Ext({ href, children }: { href: string; children: ReactNode }) {
  return (
    <a href={href} target="_blank" rel="noopener noreferrer" className={`${LINK} [overflow-wrap:anywhere]`}>
      {children}
      <span className="sr-only"> (opens in new tab)</span>
    </a>
  );
}

/** A link between the site's own pages: a real address, opened in place. */
function PageLink({
  view,
  path,
  onNavigate,
  className = LINK,
  children,
}: {
  view: View;
  path: string;
  onNavigate: Navigate;
  className?: string;
  children: ReactNode;
}) {
  function open(e: MouseEvent) {
    if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button !== 0) return;
    e.preventDefault();
    onNavigate(view, path);
    window.scrollTo(0, 0);
  }
  return (
    <a href={path} onClick={open} className={className}>
      {children}
    </a>
  );
}

const MARKS: Record<CountryRow["group"], ReactNode> = {
  anyone: <circle cx="7" cy="7" r="6" fill="currentColor" />,
  legitimate_interest: (
    <>
      <circle cx="7" cy="7" r="5.25" fill="none" stroke="currentColor" strokeWidth="1.5" />
      <path d="M7 1.75a5.25 5.25 0 0 0 0 10.5z" fill="currentColor" />
    </>
  ),
  authorities: <circle cx="7" cy="7" r="5.25" fill="none" stroke="currentColor" strokeWidth="1.75" />,
  in_progress: (
    <circle cx="7" cy="7" r="5.25" fill="none" stroke="currentColor" strokeWidth="1.5" strokeDasharray="2.5 2" />
  ),
  no_register: <path d="M2 7h10" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />,
  not_recorded: (
    <circle cx="7" cy="7" r="5.25" fill="none" stroke="currentColor" strokeWidth="1.5" strokeDasharray="1.5 2.5" />
  ),
};

function Who({ row }: { row: CountryRow }) {
  const quiet = row.group === "no_register" || row.group === "not_recorded";
  const note = changeNote(row);
  return (
    <span className="flex items-start gap-2 min-w-0">
      <svg
        width="14"
        height="14"
        viewBox="0 0 14 14"
        aria-hidden="true"
        className={`mt-[3px] shrink-0 ${quiet ? "text-oo-muted" : "text-oo-blue"}`}
      >
        {MARKS[row.group]}
      </svg>
      <span className="min-w-0">
        {row.who}
        {note && <span className="block text-oo-meta text-oo-muted">{note}</span>}
      </span>
    </span>
  );
}

function Trail({ onNavigate, country }: { onNavigate: Navigate; country?: string }) {
  return (
    <nav aria-label="Breadcrumb" className="mb-1 text-oo-small text-oo-muted">
      <ol className="m-0 p-0 list-none flex flex-wrap items-center gap-x-2">
        <li>
          <PageLink view="sources" path="/sources" onNavigate={onNavigate}>
            Sources
          </PageLink>
        </li>
        <li aria-hidden="true">/</li>
        <li aria-current={country ? undefined : "page"}>
          {country ? (
            <PageLink view="knowability" path={KNOWABILITY_PATH} onNavigate={onNavigate}>
              What can be known
            </PageLink>
          ) : (
            "What can be known"
          )}
        </li>
        {country && (
          <>
            <li aria-hidden="true">/</li>
            <li aria-current="page">{country}</li>
          </>
        )}
      </ol>
    </nav>
  );
}

const H1 = "font-head font-bold text-[clamp(1.35rem,3vw,1.8rem)] text-oo-ink leading-tight";
const H2 = "font-head font-bold text-oo-title text-oo-ink mb-3";

export default function KnowabilityPage({ path, onNavigate }: { path: string; onNavigate: Navigate }) {
  const key = countryKey(path);
  return key ? <Country key={key} id={key} onNavigate={onNavigate} /> : <CountryList onNavigate={onNavigate} />;
}

/** The way in for a reader who knows more than the table does. */
function SubmitDetails({ name }: { name?: string }) {
  return (
    <p className="mt-6 rounded-oo border border-oo-softBorder bg-oo-soft p-4 sm:px-6 text-oo-body font-semibold text-oo-ink">
      <Ext href={submitDetailsUrl(name)}>{SUBMIT_DETAILS}</Ext>
      <span className="mt-0.5 block text-oo-small font-normal text-oo-muted">
        A short form on GitHub. You need a free GitHub account.
      </span>
    </p>
  );
}

// --- The list -----------------------------------------------------------------

const GRID = "sm:grid sm:grid-cols-[minmax(0,1.1fr)_minmax(0,2fr)_minmax(0,1.3fr)_7rem] sm:gap-x-5";

function CountryList({ onNavigate }: { onNavigate: Navigate }) {
  const [filter, setFilter] = useState<CountryFilter>("all");
  const [query, setQuery] = useState("");
  const [showAll, setShowAll] = useState(false);
  const inputId = useId();
  const { data, isError } = useQuery({ queryKey: ["countries"], queryFn: fetchCountries, staleTime: HOUR });

  const rows = data?.jurisdictions ?? [];
  const matches = visibleCountries(rows, filter, query);
  const shown = showAll || query.trim() ? matches : matches.slice(0, FIRST_ROWS);

  return (
    <section aria-labelledby="knowability-heading">
      <Trail onNavigate={onNavigate} />
      <h1 id="knowability-heading" className={`${H1} mb-2`}>
        What can be known about owners, by country
      </h1>
      <p className="text-oo-body leading-[1.75] text-oo-muted mb-6 max-w-3xl">
        In most countries listed here, the names of beneficial owners are not public. This page says, for each
        country, who can see them and what OpenCheck reads, so you can tell a register that is closed from a company
        with nothing on file.
      </p>

      <div className={`${CARD} mb-6`}>
        <label htmlFor={inputId} className="block text-oo-small font-semibold text-oo-ink mb-1.5">
          Find a country
        </label>
        <input
          id={inputId}
          type="search"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="Name or two-letter code"
          autoComplete="off"
          className="w-full sm:max-w-sm min-h-[44px] rounded-oo border border-oo-muted bg-white px-3 text-oo-body text-oo-ink placeholder:text-oo-muted"
        />
        {isError && (
          <p role="status" className="mt-4 text-oo-small text-oo-warn-text">
            The list could not be loaded. Reload the page to try again.
          </p>
        )}
        {!data && !isError && <p className="mt-4 text-oo-small text-oo-muted">Loading…</p>}
        {data && (
          <>
            <div role="group" aria-label="Who can see beneficial owners" className="mt-3 flex flex-wrap gap-2">
              {countryFilters(rows).map((f) => {
                const on = f.id === filter;
                return (
                  <Button
                    key={f.id}
                    variant={on ? "primary" : "secondary"}
                    aria-pressed={on}
                    className="!rounded-full !text-oo-small"
                    onClick={() => {
                      setFilter(f.id);
                      setShowAll(false);
                    }}
                  >
                    <span>
                      {f.label} <span className="tabular-nums">{f.count}</span>
                    </span>
                  </Button>
                );
              })}
            </div>
            <p role="status" className="mt-4 mb-2 text-oo-small text-oo-muted">
              {matches.length === 0
                ? "No country matches that search."
                : `${matches.length} ${matches.length === 1 ? "country" : "countries"}`}
            </p>
            {shown.length > 0 && (
              <>
                <div aria-hidden="true" className={`hidden ${GRID} pb-2 text-oo-meta font-semibold text-oo-muted`}>
                  <span>Country</span>
                  <span>Who can see beneficial owners</span>
                  <span>What OpenCheck reads</span>
                  <span>Last checked</span>
                </div>
                <ul className="m-0 p-0 list-none text-oo-small text-oo-ink">
                  {shown.map((row) => (
                    <li key={row.code} className={`relative border-t border-oo-rule py-3 ${GRID}`}>
                      <PageLink
                        view="knowability"
                        path={countryPath(row.slug)}
                        onNavigate={onNavigate}
                        className={`${LINK} inline-block pr-24 sm:pr-0 mb-1 sm:mb-0 text-oo-body sm:text-oo-small font-semibold`}
                      >
                        {row.name}
                      </PageLink>
                      <div className="min-w-0">
                        <span className="sr-only">Who can see beneficial owners: </span>
                        <Who row={row} />
                      </div>
                      <div className="min-w-0 pl-[22px] sm:pl-0 text-oo-muted sm:text-oo-ink">
                        <span className="sm:sr-only">OpenCheck reads: </span>
                        {row.reads}
                      </div>
                      <div className="absolute right-0 top-3.5 sm:static text-oo-meta sm:text-oo-small text-oo-muted">
                        {row.recorded && <span className="sr-only">Last checked: </span>}
                        {checkedLabel(row)}
                      </div>
                    </li>
                  ))}
                </ul>
              </>
            )}
            {shown.length < matches.length && (
              <Button variant="secondary" className="mt-3" onClick={() => setShowAll(true)}>
                Show all {matches.length}
              </Button>
            )}
          </>
        )}
      </div>

      <div className="grid gap-6 lg:grid-cols-2">
        <section className={CARD}>
          <h2 className={H2}>How this page is kept</h2>
          <p className="text-oo-small leading-relaxed text-oo-muted mb-3">
            OpenCheck keeps this table by hand. Each country shows the date it was last checked. A row marked Draft has
            not been checked yet.
          </p>
          <p className="text-oo-small leading-relaxed text-oo-ink">
            Download the table as{" "}
            <a href={countriesDownloadUrl("csv")} className={LINK}>
              CSV
            </a>{" "}
            or{" "}
            <a href={countriesDownloadUrl("json")} className={LINK}>
              JSON
            </a>
            .
          </p>
        </section>
        <section className={CARD}>
          <h2 className={H2}>Look further</h2>
          <p className="text-oo-small leading-relaxed text-oo-muted mb-3">
            Teams with more people keep fuller country guides. Use them for the law behind each register.
          </p>
          <ul className="m-0 p-0 list-none grid gap-2 text-oo-small text-oo-ink">
            <li>
              <Ext href={OPEN_OWNERSHIP_MAP}>Open Ownership map</Ext>: commitments and registers, country by country
            </li>
            <li>
              <Ext href={FATF_RATINGS}>FATF assessment ratings</Ext>: how well each country meets the global standard
            </li>
            <li>
              <Ext href={TI_EU_RULES}>Transparency International</Ext>: the new access rules in the EU
            </li>
          </ul>
        </section>
      </div>
      <SubmitDetails />
    </section>
  );
}

// --- One country --------------------------------------------------------------

function Fact({ question, children }: { question: string; children: ReactNode }) {
  return (
    <div className="border-t border-oo-rule py-3">
      <dt className="text-oo-small font-semibold text-oo-muted mb-0.5">{question}</dt>
      <dd className="m-0 text-oo-body text-oo-ink">{children}</dd>
    </div>
  );
}

function Note({ children }: { children: ReactNode }) {
  return <span className="mt-0.5 block text-oo-small text-oo-muted">{children}</span>;
}

function Country({ id, onNavigate }: { id: string; onNavigate: Navigate }) {
  const { data, isError } = useQuery({
    queryKey: ["country", id.toLowerCase()],
    queryFn: () => fetchCountryPage(id),
    staleTime: HOUR,
  });

  useEffect(() => {
    if (!data) return;
    document.title = brandTitle(`What can be known: ${data.name} — OpenCheck`);
    // A report links by code; the address a reader copies names the country.
    const path = countryPath(data.slug);
    if (window.location.pathname !== path) window.history.replaceState(window.history.state, "", path);
  }, [data]);

  if (!data) {
    const missing = data === null;
    return (
      <section>
        <Trail onNavigate={onNavigate} />
        <h1 className={`${H1} mb-3`}>{missing ? "No such country" : "What can be known"}</h1>
        <p role="status" className="text-oo-body text-oo-muted">
          {missing
            ? "OpenCheck's table has no country at this address."
            : isError
              ? "This page could not be loaded. Reload it to try again."
              : "Loading…"}
        </p>
      </section>
    );
  }
  return <CountryView c={data} onNavigate={onNavigate} />;
}

function CountryView({ c, onNavigate }: { c: CountryPage; onNavigate: Navigate }) {
  const change = changeNote(c);
  const covered = c.fields.some((f) => f.sources.length > 0);
  const limited = c.group === "authorities" || c.group === "legitimate_interest";
  return (
    <article aria-labelledby="country-heading">
      <Trail onNavigate={onNavigate} country={c.name} />
      <div className="flex items-center gap-3 mb-2">
        <img
          src={`/bods-dagre-images/flags/${c.code.toLowerCase()}.svg`}
          alt=""
          width={40}
          height={30}
          onError={(e) => {
            e.currentTarget.style.display = "none";
          }}
          className="h-[26px] w-auto border border-oo-rule"
        />
        <h1 id="country-heading" className={H1}>
          {c.name}
        </h1>
      </div>
      <p className="text-oo-lead leading-relaxed text-oo-ink mb-2 max-w-3xl">{c.summary}</p>
      <p className="flex flex-wrap items-center gap-2 text-oo-small text-oo-muted mb-6">
        {!c.recorded ? null : c.last_checked ? (
          <span>Last checked {readableDate(c.last_checked)}.</span>
        ) : (
          <>
            <Chip tone="neutral">Draft</Chip>
            <span>Not checked by hand yet.</span>
          </>
        )}
        {change && <span>{change}</span>}
      </p>

      <div className="grid gap-6 lg:grid-cols-2 lg:items-start">
        <div className="grid gap-6">
        {c.recorded && (
          <section className={CARD}>
            <h2 className={H2}>The register</h2>
            <dl className="m-0">
              <Fact question="Is there a beneficial ownership register?">
                {c.group === "no_register" ? (
                  "No central register"
                ) : c.group === "in_progress" ? (
                  "It is being set up"
                ) : c.bo_register ? (
                  <>
                    Yes:{" "}
                    {c.bo_register.url ? (
                      <Ext href={c.bo_register.url}>{c.bo_register.title}</Ext>
                    ) : (
                      c.bo_register.title
                    )}
                  </>
                ) : (
                  "Yes"
                )}
              </Fact>
              {c.group !== "no_register" && c.group !== "in_progress" && (
                <Fact question="Who can see it?">
                  {c.who}
                  {limited && <Note>Obliged entities are banks and other firms that must check their customers by law.</Note>}
                </Fact>
              )}
              {c.legitimate_interest && (
                <Fact question="Can others apply with a legitimate interest?">
                  {c.legitimate_interest}
                  {c.amld6 && (
                    <Note>EU rules on this (the 2024 directive, 6AMLD) in national law: {c.amld6.toLowerCase()}.</Note>
                  )}
                </Fact>
              )}
              {c.trust_register && (
                <Fact question="What about trusts?">
                  {c.trust_register.url ? (
                    <Ext href={c.trust_register.url}>{c.trust_register.name}</Ext>
                  ) : (
                    c.trust_register.name
                  )}
                  {c.trust_register.held_by && `, kept by ${c.trust_register.held_by}`}
                  <Note>Who can see it: {c.trust_register.who}</Note>
                </Fact>
              )}
            </dl>
          </section>
        )}

        <section className={CARD}>
          <h2 className={H2}>How to read a report on a company in {c.name_in_text}</h2>
          <p className="text-oo-body leading-relaxed text-oo-ink">{c.reading}</p>
        </section>
        </div>
        <div className="grid gap-6">
        <section className={CARD}>
          <h2 className={H2}>What OpenCheck reads</h2>
          <table className="w-full border-collapse text-left text-oo-small text-oo-ink">
            <thead>
              <tr className="text-oo-meta text-oo-muted">
                <th scope="col" className="pb-2 pr-4 font-semibold w-[45%]">
                  What a report can show
                </th>
                <th scope="col" className="pb-2 font-semibold">
                  From
                </th>
              </tr>
            </thead>
            <tbody>
              {c.fields.map((f) => (
                <tr key={f.field} className="border-t border-oo-rule align-top">
                  <th scope="row" className="py-2.5 pr-4 font-medium">
                    {f.label}
                  </th>
                  <td className="py-2.5 [overflow-wrap:anywhere]">
                    {f.sources.length === 0 ? (
                      <span className="text-oo-muted">Not available</span>
                    ) : (
                      <ul className="m-0 p-0 list-none grid gap-1.5">
                        {f.sources.map((s) => (
                          <li key={s}>{s}</li>
                        ))}
                      </ul>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {c.also_names.map((s) => (
            <p key={s} className="mt-3 text-oo-small text-oo-muted">
              {s}
            </p>
          ))}
          <p className="mt-3 text-oo-small text-oo-muted">
            GLEIF can also name a parent company where one is reported. That is accounting consolidation, not ownership.
          </p>
          {covered && (
            <p className="mt-3 text-oo-small">
              <a href={byCountryHref(c.code)} className={LINK}>
                How these sources are read, and their licences
              </a>
            </p>
          )}
        </section>

        <section className={CARD}>
          <h2 className={H2}>Look further</h2>
          <ul className="m-0 p-0 list-none grid gap-2 text-oo-small text-oo-ink">
            <li>
              <Ext href={OPEN_OWNERSHIP_MAP}>Open Ownership map</Ext>: commitments and registers, country by country
            </li>
            <li>
              <Ext href={FATF_RATINGS}>FATF assessment ratings</Ext>
              {c.next_assessment && ` (next visit planned: ${c.next_assessment})`}
            </li>
          </ul>
          {c.sources.length > 0 && (
            <>
              <h3 className="mt-5 mb-2 text-oo-small font-semibold text-oo-muted">Where these facts come from</h3>
              <ul className="m-0 p-0 list-none grid gap-1.5 text-oo-small">
                {c.sources.map((s) => (
                  <li key={s.title}>{s.url ? <Ext href={s.url}>{s.title}</Ext> : s.title}</li>
                ))}
              </ul>
            </>
          )}
        </section>
        </div>
      </div>
      <SubmitDetails name={c.name} />
    </article>
  );
}
