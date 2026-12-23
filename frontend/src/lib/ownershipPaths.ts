/**
 * The path to the top — one route from the company checked up to each last
 * known owner (the "path to the top" ticket, 23 Dec 2026).
 *
 * The backend (`opencheck/ownership_paths.py`) works the paths out and writes
 * every word. The first set arrives inside the `ownership_answer` event; when
 * FullCheck has grown the network, `POST /ownership-paths` answers for the
 * statements the page holds. This module holds the payload's types and joins a
 * path to the graph beside it: which circle a step is, and which lines the
 * path runs along.
 */

import { BASE_URL } from "./api";
import { EDGE_STYLE, type EdgeStyle } from "./graphStyle";
import { canonicalStatementId } from "./reconcile";

export type PathLinkKind = "own" | "votes" | "control" | "named" | "accounts";
export type PathEndKind =
  | "person"
  | "state"
  | "register"
  | "withheld"
  | "not_looked_up"
  | "stops"
  | "circular";

export interface PathParty {
  /** "subject" for the company checked. */
  id: string;
  name: string;
  kind: "person" | "state" | "entity" | "subject";
  /** "Private limited company, United Kingdom". */
  detail: string | null;
  /** This party's own share, when several stand on one step. */
  figure: string | null;
  nominee: string | null;
  /** Every statement and record id of this party, across sources. */
  ids: string[];
}

export interface PathLink {
  kind: PathLinkKind;
  /** "owns 75–100% of". */
  text: string;
  /** "UK Companies House, record dated 6 Apr 2016". */
  source: string;
  also: string | null;
  note: string | null;
}

export interface PathLevel {
  parties: PathParty[];
  /** Parties on this step that were counted, not sent. */
  more: number;
  /** What this step holds in the one below; null for the company checked. */
  link: PathLink | null;
}

export interface PathEnd {
  kind: PathEndKind;
  label: string;
  text: string | null;
}

export interface OwnershipPath {
  /** The last known owner first, the company checked last. */
  levels: PathLevel[];
  end: PathEnd;
  steps: number;
  top: string;
  short: string;
  kind: PathLinkKind;
  source: string;
  notes: string[];
}

export interface OwnershipPaths {
  template: number;
  as_of: string;
  heading: string;
  paths: OwnershipPath[];
  more_paths: number;
  note: string | null;
  /** Why nobody is above the company at all. Set only when `paths` is empty. */
  end: PathEnd | null;
}

type Stmt = Record<string, unknown>;

/** Ask for the paths of the network the page holds. Nothing is looked up. */
export async function fetchOwnershipPaths(
  bods: Stmt[],
  subjectIds: string[],
  expanded: string[],
  signal?: AbortSignal,
): Promise<OwnershipPaths> {
  const r = await fetch(`${BASE_URL}/ownership-paths`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ bods, subject_ids: subjectIds, expanded }),
    signal,
  });
  if (!r.ok) throw new Error(`${r.status} ${r.statusText} — /ownership-paths`);
  return (await r.json()) as OwnershipPaths;
}

/** Party id → the graph node that draws it. The graph joins a party's records
 *  into one circle under one id, so each record id is tried until one is a
 *  circle. A party the graph does not draw is left out. */
export function pathNodeIds(
  path: OwnershipPath,
  nodeIds: ReadonlySet<string>,
  remap: Record<string, string> | null | undefined,
): Map<string, string> {
  const out = new Map<string, string>();
  for (const party of path.levels.flatMap((l) => l.parties)) {
    const node = party.ids.map((id) => canonicalStatementId(id, remap)).find((id) => nodeIds.has(id));
    if (node) out.set(party.id, node);
  }
  return out;
}

export const pairKey = (a: string, b: string): string => (a < b ? `${a}|${b}` : `${b}|${a}`);

/** What the graph keeps at full strength. */
export interface PathHighlight {
  nodes: ReadonlySet<string>;
  /** `pairKey` of each two neighbours on the path. */
  pairs: ReadonlySet<string>;
}

export function pathHighlight(path: OwnershipPath, nodes: ReadonlyMap<string, string>): PathHighlight {
  const pairs = new Set<string>();
  path.levels.slice(0, -1).forEach((level, n) => {
    for (const owner of level.parties) {
      for (const owned of path.levels[n + 1].parties) {
        const a = nodes.get(owner.id);
        const b = nodes.get(owned.id);
        if (a && b) pairs.add(pairKey(a, b));
      }
    }
  });
  return { nodes: new Set(nodes.values()), pairs };
}

/** The graph's own colour and dash for a link, so a line means one thing. */
export function linkStyle(kind: PathLinkKind): EdgeStyle {
  if (kind === "control") return EDGE_STYLE.control;
  if (kind === "accounts") return EDGE_STYLE.consolidation;
  if (kind === "named") return EDGE_STYLE.unknown;
  return EDGE_STYLE.ownership;
}

/** A company FullCheck has not climbed above yet: say how to. Not on a saved
 *  report, which cannot be run further. */
export function endText(end: PathEnd, canRun: boolean): string | null {
  if (end.kind !== "not_looked_up" || !canRun) return end.text;
  return `${end.text ?? ""} Run FullCheck to look further up.`.trim();
}

export function morePathsLabel(count: number): string {
  return `${count} more path${count === 1 ? "" : "s"}`;
}

/** Which path to show for a reader who opened one before the network grew: the
 *  one that ends at the same owner, or, once more owners are known above it,
 *  the one that now runs through it. The first when neither is there. */
export function pathThrough(paths: OwnershipPath[], ids: readonly string[]): number {
  const has = (level: PathLevel) => level.parties.some((p) => p.ids.some((id) => ids.includes(id)));
  const same = paths.findIndex((p) => has(p.levels[0]));
  if (same >= 0) return same;
  return Math.max(0, paths.findIndex((p) => p.levels.slice(0, -1).some(has)));
}
