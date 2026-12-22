// A file of its own so that `expand.ts`, which the homepage loads, does not
// import `bodsGraph.ts` and the icon data that comes with it.

/** The edges a walk up or down the corporate chain follows. Consolidation is
 *  not ownership, but it does say which company comes next. */
export function isOwnershipChainEdge(category: string): boolean {
  return category === "ownership" || category === "control" || category === "consolidation";
}
