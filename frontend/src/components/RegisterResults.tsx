import { useState } from "react";
import { formerlyMatchedLine } from "../lib/formerNames";
import {
  REGISTER_ROWS_SHOWN,
  REGISTER_SECTION_HEADING,
  noLeiRows,
  noRegisterRowsLine,
  registerProgressLine,
  registerRowLine,
  registerRowSubject,
  unansweredLine,
  type RegisterSearchState,
} from "../lib/registerSearch";
import { Button, sectionLabelClasses } from "./ui";

/**
 * "On national registers (no LEI)" — companies the national registers hold
 * under the name searched for that have no LEI, under GLEIF's results
 * (Stephen, 1 Dec 2026). Each row is a link to the report anchored on its
 * register number (`?scheme=&id=`), so it can be opened in a new tab too.
 */
export function RegisterResults({
  state,
  jurisdiction,
  onOpen,
}: {
  state: RegisterSearchState;
  /** The GLEIF search's jurisdiction filter narrows these rows too. */
  jurisdiction?: string | null;
  /** Open the register-anchored report for a subject reference. */
  onOpen: (subjectRef: string) => void;
}) {
  const [showAll, setShowAll] = useState(false);
  const rows = noLeiRows(state.rows, jurisdiction);
  const shown = showAll ? rows : rows.slice(0, REGISTER_ROWS_SHOWN);
  const progress = registerProgressLine(state);
  const unanswered = unansweredLine(state);

  return (
    <section aria-labelledby="register-results-heading" className="mt-6">
      <h3 id="register-results-heading" className={`${sectionLabelClasses()} mb-3`}>
        {REGISTER_SECTION_HEADING}
      </h3>
      {progress && (
        <p role="status" className="mb-2 text-oo-meta text-oo-muted">
          {progress}
        </p>
      )}
      {state.done && !state.failed && rows.length === 0 && (
        <p className="text-oo-meta text-oo-muted">{noRegisterRowsLine(state.query, unanswered !== null)}</p>
      )}
      {unanswered && <p className="mb-2 text-oo-meta text-oo-muted">{unanswered}</p>}
      {shown.length > 0 && (
        <ul aria-label="Companies with no LEI" className="divide-y divide-oo-rule border border-oo-rule rounded-oo overflow-hidden">
          {shown.map((r) => {
            const ref = registerRowSubject(r);
            const href = `/?${new URLSearchParams({ scheme: r.register.scheme, id: r.register.id })}`;
            return (
              <li key={ref}>
                <a
                  href={href}
                  onClick={(e) => {
                    if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
                    e.preventDefault();
                    onOpen(ref);
                  }}
                  aria-label={`Search ${r.name}, ${r.register.register_name} number ${r.register.id}, no LEI`}
                  className="block px-4 py-3 hover:bg-oo-bg transition-colors focus:outline-none focus:ring-2 focus:ring-inset focus:ring-oo-blue/40"
                >
                  <span className="block font-head font-bold text-oo-body text-oo-ink leading-snug">{r.name}</span>
                  {r.matched_former_name && (
                    <span className="block mt-0.5 text-oo-meta text-oo-muted">
                      {formerlyMatchedLine(r.matched_former_name)}
                    </span>
                  )}
                  <span className="block mt-1 text-oo-meta text-oo-muted">
                    {registerRowLine(r, state.leiChecked)}
                  </span>
                </a>
              </li>
            );
          })}
        </ul>
      )}
      {rows.length > shown.length && (
        <div className="mt-3">
          <Button variant="secondary" size="sm" onClick={() => setShowAll(true)}>
            Show all {rows.length}
          </Button>
        </div>
      )}
    </section>
  );
}
