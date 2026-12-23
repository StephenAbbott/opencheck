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

/** Is interest `index` of this relationship statement marked unconfirmed? */
export function isUnconfirmedInterest(stmt: unknown, index: number): boolean {
  return annotationsAt(stmt, "recordDetails", "interests", index).some((a) =>
    (a.description ?? "").startsWith(UNCONFIRMED_PREFIX)
  );
}
