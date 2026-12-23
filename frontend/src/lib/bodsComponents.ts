/**
 * Summary relationships: one that BODS builds from the records it lists in
 * `componentRecords`, such as a person's indirect holding in a UK company
 * beside the filings of the chain. The mirror of
 * `backend/opencheck/bods/components.py`, which says why arithmetic on
 * ownership reads the filings and not the summary; both run the case table
 * `integratedOwnershipCases.json`.
 */

type Stmt = Record<string, unknown>;

const SHARE_KEYS = ["exact", "minimum", "exclusiveMinimum", "maximum", "exclusiveMaximum"];

function statesShare(interest: Stmt | null | undefined): boolean {
  const share = interest?.share as Stmt | null | undefined;
  return !!share && typeof share === "object" && SHARE_KEYS.some((k) => share[k] !== undefined && share[k] !== null);
}

/** The statements without what a summary relationship only repeats: dropped
 *  when every record it lists is here, one of them a relationship. An interest
 *  that states a share of its own is kept. Nothing is changed in place. */
export function withoutSummaries(statements: Stmt[]): Stmt[] {
  const present = new Map<string, boolean>(); // id → is it a relationship
  for (const s of statements) {
    for (const ref of [s.recordId, s.statementId]) {
      if (typeof ref === "string" && ref) present.set(ref, present.get(ref) || s.recordType === "relationship");
    }
  }
  return statements.flatMap((s) => {
    const d = (s.recordDetails ?? {}) as Stmt;
    const components = d.componentRecords;
    if (
      s.recordType !== "relationship" ||
      !Array.isArray(components) ||
      !components.every((c) => typeof c === "string" && present.has(c)) ||
      !components.some((c) => present.get(c as string))
    ) {
      return [s];
    }
    const stated = ((d.interests ?? []) as Stmt[]).filter(statesShare);
    return stated.length ? [{ ...s, recordDetails: { ...d, interests: stated } }] : [];
  });
}
