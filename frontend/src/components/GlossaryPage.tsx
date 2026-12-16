/**
 * `/glossary` — what OpenCheck's words mean (the glossary ticket, 16 Dec 2026).
 *
 * Every definition comes from `lib/glossary.json`, generated from
 * `backend/opencheck/glossary.py`; this file only lays it out. Each term is
 * addressable (`/glossary#integrated-ownership`), and the page scrolls the
 * term into view itself once mounted, as /analyse does: the browser's own
 * fragment scroll can run before the lazy page has drawn.
 */

import { useEffect, useState, type ReactNode } from "react";

import { GLOSSARY, definitionParts, glossaryIdFromHash, type GlossaryTerm } from "../lib/glossary";
import { Chip, SectionLabel } from "./ui";

const LINK = "underline underline-offset-2 text-oo-blue hover:text-oo-burst";

function Ext({ href, children }: { href: string; children: ReactNode }) {
  return (
    <a href={href} target="_blank" rel="noreferrer" className={LINK}>
      {children}
      <span className="sr-only"> (opens in new tab)</span>
    </a>
  );
}

function Definition({ text }: { text: string }) {
  return (
    <>
      {definitionParts(text).map((part, i) =>
        part.code ? (
          <code key={i} className="font-mono text-oo-meta text-oo-ink">
            {part.text}
          </code>
        ) : (
          <span key={i}>{part.text}</span>
        ),
      )}
    </>
  );
}

function TermEntry({ term, current }: { term: GlossaryTerm; current: boolean }) {
  return (
    <div
      id={term.id}
      className={`scroll-mt-6 py-4 border-t border-oo-rule first:border-t-0 ${current ? "bg-oo-soft -mx-3 px-3 rounded-oo" : ""}`}
    >
      <dt className="font-head font-bold text-oo-lead text-oo-ink">
        <a href={`#${term.id}`} className="hover:underline underline-offset-2">
          {term.term}
        </a>
        {term.names.length > 0 && (
          <span className="ml-2 font-mono font-normal text-oo-meta text-oo-muted">
            {term.names.join(" · ")}
          </span>
        )}
      </dt>
      <dd className="mt-1 text-oo-small text-oo-muted leading-[1.65] max-w-3xl">
        <p>
          <Definition text={term.definition} />
        </p>
        <p className="mt-1.5 text-oo-meta">
          {term.seeAlso.length > 0 && (
            <>
              See also:{" "}
              {term.seeAlso.map((ref, i) => (
                <span key={ref.id}>
                  {i > 0 && ", "}
                  <a href={`#${ref.id}`} className={LINK}>
                    {ref.label}
                  </a>
                </span>
              ))}
              .{" "}
            </>
          )}
          Source: <Ext href={term.authority.url}>{term.authority.title}</Ext>
        </p>
      </dd>
    </div>
  );
}

export default function GlossaryPage() {
  const [target, setTarget] = useState<string | null>(null);

  useEffect(() => {
    const scrollToHash = () => {
      const id = glossaryIdFromHash(window.location.hash);
      if (!id) return;
      document.getElementById(id)?.scrollIntoView({ block: "start", behavior: "auto" });
      setTarget(id);
    };
    const raf =
      window.requestAnimationFrame?.bind(window) ??
      ((cb: FrameRequestCallback) => window.setTimeout(() => cb(performance.now()), 0));
    const cancel =
      window.cancelAnimationFrame?.bind(window) ?? ((h: number) => window.clearTimeout(h));
    const frame = raf(scrollToHash);
    window.addEventListener("hashchange", scrollToHash);
    return () => {
      cancel(frame);
      window.removeEventListener("hashchange", scrollToHash);
    };
  }, []);

  const { groups, signals } = GLOSSARY;
  const sections = [...groups.map((g) => ({ id: g.id, label: g.title })), { id: signals.id, label: signals.title }];

  return (
    <section aria-labelledby="glossary-heading">
      <SectionLabel as="p" className="mb-1">
        Glossary
      </SectionLabel>
      <h2
        id="glossary-heading"
        className="font-head font-bold text-[clamp(1.35rem,3vw,1.8rem)] text-oo-ink mb-2 leading-tight"
      >
        What OpenCheck&rsquo;s words mean
      </h2>
      <p className="text-oo-body leading-[1.75] text-oo-muted mb-8 max-w-3xl">
        {GLOSSARY.description} {GLOSSARY.lead}
      </p>

      <div className="lg:flex lg:gap-10 lg:items-start">
        <nav
          aria-label="Sections on this page"
          className="mb-7 lg:mb-0 lg:sticky lg:top-6 lg:w-[220px] lg:flex-shrink-0"
        >
          <SectionLabel as="h3" className="mb-3 lg:ml-2.5">
            On this page
          </SectionLabel>
          <ul className="flex gap-2.5 overflow-x-auto pb-1 -mx-1 px-1 lg:mx-0 lg:px-0 lg:flex-col lg:gap-0.5 lg:overflow-visible lg:pb-0">
            {sections.map((s) => (
              <li key={s.id} className="flex-shrink-0 lg:flex-shrink">
                <a
                  href={`#${s.id}`}
                  className="flex items-center min-h-[44px] rounded-full lg:rounded-oo px-3.5 py-1.5 lg:px-2.5 border bg-white border-oo-rule lg:bg-transparent lg:border-transparent hover:bg-oo-soft text-oo-small font-medium text-oo-ink whitespace-nowrap lg:whitespace-normal"
                >
                  {s.label}
                </a>
              </li>
            ))}
          </ul>
        </nav>

        <div className="flex-1 min-w-0 flex flex-col gap-10">
          {groups.map((group) => (
            <div key={group.id} id={group.id} className="scroll-mt-6">
              <h3 className="font-head font-bold text-oo-title text-oo-ink mb-1">{group.title}</h3>
              <p className="text-oo-small text-oo-muted mb-3">{group.lead}</p>
              <dl className="bg-white border border-oo-rule rounded-oo px-4 sm:px-5">
                {group.terms.map((term) => (
                  <TermEntry key={term.id} term={term} current={target === term.id} />
                ))}
              </dl>
            </div>
          ))}

          <div id={signals.id} className="scroll-mt-6">
            <h3 className="font-head font-bold text-oo-title text-oo-ink mb-1">{signals.title}</h3>
            <p className="text-oo-small text-oo-muted mb-3 max-w-3xl">
              {signals.lead} <Ext href={signals.authority.url}>Risk signals reference</Ext>
            </p>
            <div className="bg-white border border-oo-rule rounded-oo overflow-x-auto">
              <table className="w-full text-left text-oo-small">
                <thead>
                  <tr className="border-b border-oo-rule">
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">Signal</th>
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">Kind</th>
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">Meaning</th>
                  </tr>
                </thead>
                <tbody>
                  {signals.codes.map((s) => (
                    <tr key={s.code} className="border-t border-oo-rule first:border-t-0 align-top">
                      <th scope="row" className="px-4 py-2.5 font-normal">
                        <span className="block font-bold text-oo-ink">{s.label}</span>
                        <code className="font-mono text-oo-meta text-oo-muted break-all">{s.code}</code>
                      </th>
                      <td className="px-4 py-2.5">
                        <Chip tone={s.kind === "context" ? "context" : "neutral"}>
                          {s.retired ? "retired" : s.kind}
                        </Chip>
                      </td>
                      <td className="px-4 py-2.5 text-oo-muted leading-[1.6]">{s.meaning}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
