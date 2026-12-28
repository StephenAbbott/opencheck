/**
 * A role the company's own register does not confirm.
 *
 * Wikidata often lists a board member with no end date. Where the register's
 * whole list of officers does not name them, the backend
 * (`opencheck/register_roles.py`) keeps the role and annotates the interest;
 * this reads the annotation back, so the role is not shown as a current one.
 * `backend/tests/test_register_roles.py` pins the two strings below.
 */
import { annotationsAt } from "./annotations";

export const UNCONFIRMED_PREFIX = "Not confirmed as current by the register";
export const UNCONFIRMED_LABEL = "not confirmed as current";

/** A role only Wikidata gives, with no end date: the person may have left, and
 *  many have not, so it is neither a current nor a former one. */
export const NO_END_DATE_PREFIX = "Wikidata records no end date";
export const NO_END_DATE_LABEL = "Wikidata records no end date";

/** Is interest `index` of this relationship statement marked unconfirmed? */
export function isUnconfirmedInterest(stmt: unknown, index: number): boolean {
  return isMarked(stmt, index, UNCONFIRMED_PREFIX);
}

/** Is interest `index` marked as having no end date on Wikidata? */
export function isNoEndDateInterest(stmt: unknown, index: number): boolean {
  return isMarked(stmt, index, NO_END_DATE_PREFIX);
}

function isMarked(stmt: unknown, index: number, prefix: string): boolean {
  return annotationsAt(stmt, "recordDetails", "interests", index).some((a) =>
    (a.description ?? "").startsWith(prefix)
  );
}
