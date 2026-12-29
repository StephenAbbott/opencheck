import type { AmlrAnswer } from "../../lib/ownershipAnswer";
import { NoteRow } from "../ui/Note";
import NotedSection from "../ui/NotedSection";

/**
 * What the EU AML Regulation's own tests find, for a company in the EU (item 7
 * of the AMLR Chapter IV ticket). The answer at the top says who holds the
 * shares; this adds the people the Regulation counts for control, votes, a
 * foundation or trust in the chain, or a position in a foundation, each under
 * its article. Every word is the backend's (`amlr_answer.py`), and so are the
 * figures `opencheck_owners` gives. Context, never a risk signal.
 */
export function AmlrSection({ amlr }: { amlr: AmlrAnswer }) {
  return (
    <NotedSection
      id="amlr-answer"
      title={amlr.heading}
      aside="Context, not findings"
      note={{
        label: "How to read it",
        title: "How to read this",
        rows: (
          <>
            <NoteRow heading="What it is">
              Chapter IV of Regulation (EU) 2024/1624 sets who counts as a beneficial owner in every EU
              member state from 10 July 2027.
            </NoteRow>
            <NoteRow heading="What it is not">{amlr.note}</NoteRow>
          </>
        ),
      }}
    >
      <p className="max-w-[70ch] text-oo-small font-semibold text-oo-ink">{amlr.sentence}</p>
      {amlr.groups.length > 0 && (
        <div className="mt-4 grid grid-cols-1 gap-x-8 gap-y-5 lg:grid-cols-2">
          {amlr.groups.map((g) => (
            <div key={`${g.key}:${g.title}`} className="min-w-0">
              <h3 className="text-oo-small font-bold text-oo-ink">
                {g.title}
                {g.article && (
                  <span className="font-normal text-oo-muted">
                    {" "}
                    ({g.article.includes(" and ") ? "Articles" : "Article"} {g.article})
                  </span>
                )}
              </h3>
              {g.people.length > 0 && (
                <ul className="mt-1.5 flex flex-col gap-1.5">
                  {g.people.map((p) => (
                    <li key={`${p.party}:${p.detail}`} className="min-w-0 break-words text-oo-small text-oo-ink">
                      <span className="font-semibold">{p.name}</span>
                      {p.uncertain && <span className="text-oo-muted"> (possible)</span>}
                      <span className="block text-oo-meta text-oo-muted">{p.detail}</span>
                    </li>
                  ))}
                  {g.more > 0 && <li className="text-oo-meta text-oo-muted">and {g.more} more</li>}
                </ul>
              )}
              {g.note && <p className="mt-1.5 text-oo-meta text-oo-muted">{g.note}</p>}
            </div>
          ))}
        </div>
      )}
    </NotedSection>
  );
}
