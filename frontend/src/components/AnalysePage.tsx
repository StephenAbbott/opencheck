/**
 * `/analyse` — which tool reads which OpenCheck file (the "Docs: analysing
 * OpenCheck data in output formats" ticket, 8 Dec 2026).
 *
 * Organised by file first, because the reader usually arrives from a
 * report's Download data section with a format already chosen: that link is
 * `/analyse#<card id>` (`analyseHref`), and the page scrolls the card into
 * view itself once mounted, as /features does (the browser's own fragment
 * scroll can run before the lazy page has drawn). The by-question table
 * follows for a reader who starts from a question instead.
 *
 * All content is in `lib/analyse.ts`, where `analyse.test.ts` pins what may
 * be called tested. This file only lays it out.
 */

import { useEffect, useState, type ReactNode } from "react";

import {
  ANALYSE_CARDS,
  ANALYSE_DOC_URL,
  ANALYSE_QUESTIONS,
  ANALYSE_RULES,
  DATA_DICTIONARY_URL,
  DATASETS_DOC_URL,
  GRAPH_QUERIES_URL,
  RELEASES_URL,
  TRAVELS,
  WHOLE_REGISTER_TOOLS,
  analyseIdFromHash,
  type AnalyseTool,
} from "../lib/analyse";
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

function ToolRow({ tool }: { tool: AnalyseTool }) {
  return (
    <li className="grid sm:grid-cols-[170px_1fr] gap-x-4 gap-y-1 py-3 border-t border-oo-rule first:border-t-0">
      <span className="text-oo-small font-bold text-oo-ink">
        {tool.url ? <Ext href={tool.url}>{tool.name}</Ext> : tool.name}
      </span>
      <span className="text-oo-small text-oo-muted leading-[1.6]">
        {tool.tested ? (
          <Chip tone="context" className="mb-1 mr-1">{tool.tested}</Chip>
        ) : tool.untested ? (
          <Chip tone="neutral" className="mb-1 mr-1">Not yet tested</Chip>
        ) : null}
        <span className="block">{tool.how}</span>
      </span>
    </li>
  );
}

const SECTIONS = [
  { id: "rules", label: "Two rules" },
  { id: "by-file", label: "Start from your file" },
  { id: "by-question", label: "Start from your question" },
  { id: "whole-registers", label: "Whole registers" },
  { id: "travels", label: "What travels with the data" },
] as const;

export default function AnalysePage() {
  const [target, setTarget] = useState<string | null>(null);

  useEffect(() => {
    const id = analyseIdFromHash(window.location.hash);
    if (!id) return;
    const raf =
      window.requestAnimationFrame?.bind(window) ??
      ((cb: FrameRequestCallback) => window.setTimeout(() => cb(performance.now()), 0));
    const cancel =
      window.cancelAnimationFrame?.bind(window) ?? ((h: number) => window.clearTimeout(h));
    const frame = raf(() => {
      document.getElementById(id)?.scrollIntoView({ block: "start", behavior: "auto" });
      setTarget(id);
    });
    return () => cancel(frame);
  }, []);

  return (
    <section aria-labelledby="analyse-heading">
      <SectionLabel as="p" className="mb-1">
        Analyse the data
      </SectionLabel>
      <h2
        id="analyse-heading"
        className="font-head font-bold text-[clamp(1.35rem,3vw,1.8rem)] text-oo-ink mb-2 leading-tight"
      >
        Take OpenCheck&rsquo;s data into the tool built for your question
      </h2>
      <p className="text-oo-body leading-[1.75] text-oo-muted mb-8 max-w-3xl">
        OpenCheck answers one company at a time. To ask a question across a network, a whole
        register or an investigation&rsquo;s hundred companies, download the data from a
        report&rsquo;s <strong className="text-oo-ink">Download data</strong> section and open it
        in a graph database, a SPARQL store, a notebook or an entity-resolution engine. This page
        says which file each tool reads, and how far each path has been tested. The{" "}
        <Ext href={ANALYSE_DOC_URL}>longer guide on GitHub</Ext> has the load commands.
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
            {SECTIONS.map((s) => (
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
          <div id="rules" className="scroll-mt-6 grid sm:grid-cols-2 gap-4">
            {ANALYSE_RULES.map((r) => (
              <div key={r.title} className="bg-white border border-oo-rule border-l-4 border-l-oo-blue rounded-oo p-4 sm:p-5">
                <h3 className="font-head font-bold text-oo-lead text-oo-ink mb-1">{r.title}</h3>
                <p className="text-oo-small text-oo-muted leading-[1.6]">{r.body}</p>
              </div>
            ))}
          </div>

          <div id="by-file" className="scroll-mt-6">
            <h3 className="font-head font-bold text-oo-title text-oo-ink mb-1">Start from your file</h3>
            <p className="text-oo-small text-oo-muted mb-4">
              Every report&rsquo;s Download data section links straight to its format here. What each
              column means is in the <Ext href={DATA_DICTIONARY_URL}>data dictionary</Ext>.
            </p>
            <div className="flex flex-col gap-4">
              {ANALYSE_CARDS.map((card) => (
                <article
                  key={card.id}
                  id={card.id}
                  aria-labelledby={`${card.id}-title`}
                  className={`scroll-mt-6 bg-white border rounded-oo p-4 sm:p-5 ${
                    target === card.id ? "border-oo-blue ring-2 ring-oo-blue" : "border-oo-rule"
                  }`}
                >
                  <div className="flex items-baseline justify-between gap-3 mb-1">
                    <h4 id={`${card.id}-title`} className="font-head font-bold text-oo-head text-oo-ink">
                      {card.title}
                    </h4>
                    <span className="font-mono text-oo-meta text-oo-muted whitespace-nowrap">
                      format={card.formats.join(" · ")}
                    </span>
                  </div>
                  <p className="text-oo-small text-oo-muted leading-[1.6] mb-2">{card.summary}</p>
                  <ul>
                    {card.tools.map((t) => (
                      <ToolRow key={t.name} tool={t} />
                    ))}
                  </ul>
                </article>
              ))}
            </div>
            <p className="text-oo-meta text-oo-muted mt-3">
              A Cypher query on OpenCheck data has to apply the reading rules itself; the{" "}
              <Ext href={GRAPH_QUERIES_URL}>graph-queries reference</Ext> shows how.
            </p>
          </div>

          <div id="by-question" className="scroll-mt-6">
            <h3 className="font-head font-bold text-oo-title text-oo-ink mb-3">Start from your question</h3>
            <div className="overflow-x-auto bg-white border border-oo-rule rounded-oo">
              <table className="w-full text-oo-small">
                <thead className="bg-oo-soft text-left">
                  <tr>
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">Question</th>
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">Tool family</th>
                    <th scope="col" className="px-4 py-2.5 font-bold text-oo-ink">File</th>
                  </tr>
                </thead>
                <tbody>
                  {ANALYSE_QUESTIONS.map((q) => (
                    <tr key={q.question} className="border-t border-oo-rule align-top">
                      <td className="px-4 py-2.5 text-oo-ink">{q.question}</td>
                      <td className="px-4 py-2.5 text-oo-muted">{q.family}</td>
                      <td className="px-4 py-2.5">
                        <a href={`#${q.card ?? "whole-registers"}`} className={LINK}>
                          {q.file}
                        </a>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div id="whole-registers" className="scroll-mt-6">
            <h3 className="font-head font-bold text-oo-title text-oo-ink mb-1">Whole registers</h3>
            <p className="text-oo-small text-oo-muted leading-[1.6] mb-3 max-w-3xl">
              For a whole register or an investigation, take a{" "}
              <Ext href={RELEASES_URL}>dataset release</Ext> rather than one check&rsquo;s export: Estonia
              (CC BY 4.0 and CC0) and the Azerbaijani Laundromat (non-commercial). The{" "}
              <Ext href={DATASETS_DOC_URL}>datasets guide</Ext> lists every file. Network measures are
              context, never a risk signal.
            </p>
            <ul className="bg-white border border-oo-rule rounded-oo px-4 sm:px-5 py-1">
              {WHOLE_REGISTER_TOOLS.map((t) => (
                <ToolRow key={t.name} tool={t} />
              ))}
            </ul>
          </div>

          <div id="travels" className="scroll-mt-6">
            <h3 className="font-head font-bold text-oo-title text-oo-ink mb-3">What travels with the data</h3>
            <div className="grid md:grid-cols-3 gap-4">
              {TRAVELS.map((t) => (
                <div key={t.title} className="bg-white border border-oo-rule rounded-oo p-4">
                  <h4 className="font-head font-bold text-oo-lead text-oo-ink mb-1">{t.title}</h4>
                  <p className="text-oo-small text-oo-muted leading-[1.6]">{t.body}</p>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
