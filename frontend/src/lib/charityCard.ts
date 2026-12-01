import type { SourceHit } from "./api";

/** Said on the Charity Commission card when the charity is also a company
 *  (Stephen, D3 on the CCEW ticket, 30 Nov 2026): its trustees are its
 *  directors at Companies House too, spelled as each register spells them,
 *  and are left as separate people. The backend writes the same sentence as
 *  an annotation (`bods/mappers/ccew.py` `CH_DIRECTORS_NOTE`);
 *  `backend/tests/test_ccew.py` keeps the two in step. */
export const CCEW_DIRECTORS_NOTE =
  "This charity is also a company. Companies House lists its directors separately; a trustee here and a director there are shown as two people, because the two registers file their names independently.";

/** True when a Charity Commission row is a registered charitable company. */
export function ccewDirectorsNoteApplies(sourceId: string, hits: SourceHit[]): boolean {
  if (sourceId !== "ccew") return false;
  return hits.some(
    (h) => !h.is_stub && Boolean(h.raw?.company_no) && h.raw?.status === "Registered",
  );
}
