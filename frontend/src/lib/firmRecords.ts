/**
 * Two export-menu items for a firm's own file (the Article 77 ticket): the
 * blank review page a report can end with, and the beneficial ownership
 * discrepancy worksheet. Words only; the server writes both documents.
 */

export const REVIEW_PAGE_LABEL = "Add a blank review page";
export const REVIEW_PAGE_DESCRIPTION =
  "Space for your decision and reasons, at the end of the report";

export const WORKSHEET_LABEL = "Ownership discrepancy worksheet";
export const WORKSHEET_BUSY = "Preparing worksheet…";
export const WORKSHEET_DESCRIPTION =
  "A PDF of the owners each source names, with blanks for your view";

export function worksheetItem(busy: boolean): { label: string; description: string; disabled: boolean } {
  return { label: busy ? WORKSHEET_BUSY : WORKSHEET_LABEL, description: WORKSHEET_DESCRIPTION, disabled: busy };
}
