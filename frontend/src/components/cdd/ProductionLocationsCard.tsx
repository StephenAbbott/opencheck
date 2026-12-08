import { useId, useState } from "react";
import type { ProductionLocationsPayload } from "../../lib/api";
import {
  ATTRIBUTION,
  HEADING,
  NOTE,
  hiddenCount,
  productionLocationsView,
  toggleLabel,
  visibleGroups,
} from "../../lib/productionLocations";
import { ActionChip } from "../ui";
import PanelSection from "../ui/PanelSection";

/**
 * "Production locations (Open Supply Hub)" on the Climate & ESG tab — the
 * OS IDs GLEIF's OS ID to LEI file pairs with the company (the Open Supply
 * Hub ticket).
 *
 * Reads the frozen `production_locations` event only, so a saved report
 * shows the file of its own day and nothing is fetched. Context, never
 * ownership: no graph, no signal, no count beside the sources. Each OS ID
 * links to its public profile on Open Supply Hub, which holds the name and
 * address OpenCheck does not read.
 */
export function ProductionLocationsCard({ payload }: { payload: ProductionLocationsPayload | null }) {
  const [open, setOpen] = useState(false);
  const uid = useId();
  const view = productionLocationsView(payload);
  if (!view) return null;
  const bodyId = `${uid}-rows`;
  const hidden = hiddenCount(view);

  return (
    <PanelSection title={HEADING} aside={view.asOf ?? undefined}>
      <div id={bodyId}>
        <p className="text-oo-small text-oo-ink">{view.summary}</p>
        {visibleGroups(view, open).map((g) => (
          <div key={g.level} className="mt-3">
            <h3 className="text-oo-small font-semibold text-oo-ink">
              {g.label}
              <span className="font-normal text-oo-muted"> · {g.words}</span>
            </h3>
            <ul className="mt-1.5 flex flex-wrap gap-x-4 gap-y-1">
              {g.locations.map((l) => (
                <li key={l.os_id}>
                  <a
                    href={l.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="font-mono text-oo-small text-oo-blue underline underline-offset-2 hover:text-oo-ink"
                  >
                    {l.os_id}
                  </a>
                </li>
              ))}
            </ul>
          </div>
        ))}
        {hidden > 0 && (
          <div className="mt-3">
            <ActionChip onClick={() => setOpen((v) => !v)} expanded={open} controls={bodyId}>
              {toggleLabel(open, view)}
            </ActionChip>
          </div>
        )}
        <p className="mt-3 text-oo-meta text-oo-muted">
          {NOTE}{" "}
          <a
            href={view.sourceUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="text-oo-blue underline underline-offset-2 hover:text-oo-ink"
          >
            {ATTRIBUTION}
          </a>
        </p>
      </div>
    </PanelSection>
  );
}
