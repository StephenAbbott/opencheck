import type { TaxReportsPayload } from "../../lib/api";
import { ATTRIBUTION, HEADING, NOTE, linkLabel, taxReportsView } from "../../lib/taxReports";
import MatchConfidenceChip from "../ui/MatchConfidenceChip";
import PanelSection from "../ui/PanelSection";

const LINK = "text-oo-blue underline underline-offset-2 hover:text-oo-ink";

/**
 * "Country-by-country tax reports (Taxplorer)" on the Climate & ESG tab: a
 * link to each Taxplorer page whose parent company OpenCheck matched to this
 * LEI (the Taxplorer ticket).
 *
 * Reads the frozen `tax_reports` event only. No figure is shown, because
 * Taxplorer's terms do not allow it; the match strength sits beside the link,
 * because the match is OpenCheck's and rests on a name and a country.
 */
export function TaxReportsCard({ payload }: { payload: TaxReportsPayload | null }) {
  const view = taxReportsView(payload);
  if (!view) return null;

  return (
    <PanelSection title={HEADING} aside={view.matchedOn ?? undefined}>
      {view.summary && <p className="text-oo-small text-oo-ink">{view.summary}</p>}
      <ul className="mt-2 flex flex-col gap-1.5">
        {view.reports.map((r) => (
          <li key={r.url}>
            <a
              href={r.url}
              target="_blank"
              rel="noopener noreferrer"
              className={`text-oo-small ${LINK}`}
            >
              {linkLabel(r)}
            </a>
          </li>
        ))}
      </ul>
      <div className="mt-3 flex">
        <MatchConfidenceChip confidence="medium" basis={view.basis} />
      </div>
      <p className="mt-3 text-oo-meta text-oo-muted">
        {NOTE}{" "}
        <a href={view.sourceUrl} target="_blank" rel="noopener noreferrer" className={LINK}>
          {ATTRIBUTION}
        </a>
      </p>
    </PanelSection>
  );
}
