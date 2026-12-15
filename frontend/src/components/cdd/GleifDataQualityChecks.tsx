/**
 * GLEIF data quality checks on the GLEIF source card (Dec 2026, Option C).
 *
 * One line when closed: the heading and a summary chip in the tone Stephen
 * chose (green met, amber not met, grey neutral). Pressing the chip opens the
 * sentences behind it, ending on "These checks describe the LEI record, not
 * the company." Read from the run's frozen subject profile; never a risk
 * signal, never in the verdict. Values in `lib/gleifDataQuality.ts`.
 */
import { useId, useState } from "react";

import type { SubjectProfile } from "../../lib/api";
import { GLEIF_DQ_HEADING, gleifDataQualityFromProfile } from "../../lib/gleifDataQuality";
import { SectionHeading, ToggleChip } from "../ui";

export function GleifDataQualityChecks({
  profile,
}: {
  profile: SubjectProfile | null | undefined;
}) {
  const [open, setOpen] = useState(false);
  const detailId = useId();
  const view = gleifDataQualityFromProfile(profile);
  if (!view) return null;
  return (
    <div className="px-5 py-3 border-t border-oo-rule" data-testid="gleif-data-quality">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
        <SectionHeading as="h4">{GLEIF_DQ_HEADING}</SectionHeading>
        <ToggleChip
          tone={view.tone}
          expanded={open}
          controls={detailId}
          onToggle={() => setOpen((v) => !v)}
        >
          {view.chip}
        </ToggleChip>
      </div>
      {open && (
        <ul id={detailId} className="mt-2 flex flex-col gap-1 max-w-[80ch]">
          {view.sentences.map((s) => (
            <li key={s} className="text-oo-meta text-oo-ink leading-[1.5]">
              {s}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
