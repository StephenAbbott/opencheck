/**
 * "By country" on the Sources page: for one country or US state, which
 * OpenCheck source supplies which field, how it is read and on what licence
 * (the field-sources ticket, 1 Dec 2026).
 *
 * The table is the server's — `GET /field-sources`, derived from the adapter
 * registry and checked against what each mapper draws — so this view
 * composes no claim of its own. A field no source supplies says so, and the
 * sources that answer for every country are listed once, below.
 */

import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useEffect, useId, useRef, useState } from "react";

import { fetchFieldSources, type FieldRow } from "../lib/api";
import {
  DEFAULT_PLACE,
  hasLicenceCondition,
  initialPlace,
  NO_SOURCE,
  placeOptions,
  sourceNotes,
} from "../lib/fieldSources";
import { Chip, SectionLabel } from "./ui";

export function FieldSourcesByCountry() {
  const [code, setCode] = useState(() => {
    try {
      return initialPlace(window.location.search);
    } catch {
      return DEFAULT_PLACE;
    }
  });
  const sectionRef = useRef<HTMLElement>(null);
  const selectId = useId();
  const query = useQuery({
    queryKey: ["field-sources", code],
    queryFn: () => fetchFieldSources(code),
    staleTime: 60 * 60 * 1000,
    placeholderData: keepPreviousData,
  });
  const data = query.data;
  const table = data?.jurisdictions[0];
  const options = data ? placeOptions(data.covered_codes, data.place_names) : [];

  // A link may name a place the table does not cover: open on the default.
  useEffect(() => {
    if (data && !data.covered_codes.includes(code) && code !== DEFAULT_PLACE) setCode(DEFAULT_PLACE);
  }, [data, code]);

  // `#by-country` from another page: the browser's own fragment scroll can run
  // before this lazy page has drawn (the /features rule), so scroll once here.
  useEffect(() => {
    try {
      if (window.location.hash === "#by-country") sectionRef.current?.scrollIntoView();
    } catch {
      /* no window in a test renderer */
    }
  }, []);

  return (
    <section id="by-country" ref={sectionRef} aria-labelledby="by-country-heading" className="mb-10 scroll-mt-4">
      <h3 id="by-country-heading" className="font-head font-bold text-oo-title text-oo-ink mb-2">
        By country
      </h3>
      <p className="text-oo-small leading-relaxed text-oo-muted mb-4 max-w-2xl">
        Which source supplies which field in each country OpenCheck reads, how it is
        read and on what licence. Each source declares the fields it supplies, and a
        test checks that against what OpenCheck draws from it. What each country's
        registers publish about beneficial owners, and who may see it, is on{" "}
        <a
          href="https://github.com/StephenAbbott/opencheck/blob/main/docs/knowability.md"
          target="_blank"
          rel="noreferrer"
          className="text-oo-blue font-semibold hover:underline underline-offset-2"
        >
          What is knowable, per jurisdiction
        </a>
        .
      </p>

      <div className="flex flex-wrap items-center gap-3 mb-4">
        <label htmlFor={selectId} className="text-oo-small font-semibold text-oo-ink">
          Country or US state
        </label>
        <select
          id={selectId}
          value={code}
          onChange={(e) => setCode(e.target.value)}
          disabled={!data}
          className="border border-oo-rule rounded-oo px-2 min-h-[44px] text-oo-small text-oo-ink bg-white max-w-full"
        >
          {options.length === 0 && <option value={code}>{code}</option>}
          {options.map((o) => (
            <option key={o.code} value={o.code}>
              {o.label}
            </option>
          ))}
        </select>
      </div>

      {query.isError && (
        <p role="status" className="text-oo-small text-oo-warn-text">
          The table could not be loaded. The same table is on{" "}
          <a
            href="https://github.com/StephenAbbott/opencheck/blob/main/docs/sources-by-country.md"
            target="_blank"
            rel="noreferrer"
            className="text-oo-blue font-semibold hover:underline underline-offset-2"
          >
            Which source supplies which field
          </a>
          .
        </p>
      )}
      {!data && query.isPending && <p className="text-oo-muted text-oo-small">Loading…</p>}

      {table && (
        <div className="bg-white border border-oo-rule rounded-oo p-4 sm:p-5 mb-6">
          <FieldTable rows={table.rows} caption={`${table.name} (${table.code})`} />
          {table.subdivisions.length > 0 && (
            <p className="text-oo-meta text-oo-muted mt-3 mb-0">
              State registers have their own tables: {table.subdivisions.join(", ")}.
            </p>
          )}
          {table.also_names.map((sentence) => (
            <p key={sentence} className="text-oo-meta text-oo-muted mt-3 mb-0">
              {sentence}
            </p>
          ))}
        </div>
      )}

      {data && (
        <div className="bg-oo-bg border border-oo-rule rounded-oo p-4 sm:p-5">
          <SectionLabel as="h4" className="mb-1">
            Every country
          </SectionLabel>
          <p className="text-oo-meta text-oo-muted mt-0 mb-3 max-w-2xl">
            These sources supply a field wherever a company has a record in them,
            so they are listed once here rather than under each country.
          </p>
          <FieldTable rows={data.everywhere.filter((r) => r.sources.length > 0)} caption="Every country" hideCaption />
        </div>
      )}
    </section>
  );
}

function FieldTable({
  rows,
  caption,
  hideCaption = false,
}: {
  rows: FieldRow[];
  caption: string;
  hideCaption?: boolean;
}) {
  return (
    <table className="w-full text-left border-collapse text-oo-small">
      <caption
        className={
          hideCaption ? "sr-only" : "text-left font-head font-bold text-oo-head text-oo-ink mb-3"
        }
      >
        {caption}
      </caption>
      <thead className="sr-only">
        <tr>
          <th scope="col">Field</th>
          <th scope="col">Sources</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.field} className="border-t border-oo-rule align-top">
            <th scope="row" className="py-3 pr-4 font-semibold text-oo-ink w-[38%] min-w-0">
              {row.label}
              <span className="block font-normal text-oo-meta text-oo-muted mt-0.5">{row.note}</span>
            </th>
            <td className="py-3 min-w-0">
              {row.sources.length === 0 ? (
                <span className="text-oo-muted">{NO_SOURCE}</span>
              ) : (
                <ul className="m-0 p-0 list-none grid gap-2">
                  {row.sources.map((s) => {
                    const notes = sourceNotes(s);
                    return (
                      <li key={s.source_id} className="min-w-0">
                        <span className="font-semibold text-oo-ink">{s.name}</span>
                        <span className="block text-oo-meta text-oo-muted [overflow-wrap:anywhere]">
                          {s.tier_words}
                        </span>
                        <span className="flex flex-wrap items-center gap-1.5 mt-1">
                          <Chip tone={hasLicenceCondition(s) ? "warn" : "neutral"} className="font-mono">
                            {s.licence}
                          </Chip>
                          {notes.length > 0 && (
                            <span className="text-oo-meta text-oo-muted">{notes.join(", ")}</span>
                          )}
                        </span>
                      </li>
                    );
                  })}
                </ul>
              )}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
