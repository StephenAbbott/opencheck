/**
 * ownershipMath — integrated ownership of a group of owners in one company.
 *
 * The TypeScript twin of `backend/opencheck/ownership_math.py` (Phase 338,
 * extended in Phase 339): T-Rank's arithmetic as its white papers publish it
 * (docs.trank.no/white_papers) — multiply along a path, add across paths,
 * give a company's own shares back to its other holders. Line for line the
 * same algorithm, so the FullCheck band computes what the lookup froze; the
 * shared case table `integratedOwnershipCases.json` is run by both sides.
 *
 * Pure: edges in, an interval out. An interval, never a point it does not
 * have; a missing share is never a stand-in ("at least X%"); no figure rather
 * than an approximation, with the reason.
 */

export const MAX_ITERATIONS = 500;
export const TOLERANCE = 1e-12;
const OVER_100 = 1.0 + 1e-6;

export const REASON_NO_PATH = "no_path";
export const REASON_NO_SHARES = "no_shares";
export const REASON_OVER_100 = "shares_exceed_100";
export const REASON_NOT_CONVERGED = "cycle_not_settled";
export const REASON_SELF_OWNED = "self_owned";

export const REASON_WORDS: Record<string, string> = {
  [REASON_NO_PATH]: "no current ownership path reaches the company",
  [REASON_NO_SHARES]: "no share is stated on any path",
  [REASON_OVER_100]: "the stated holdings add up to more than 100%",
  [REASON_NOT_CONVERGED]: "a circular holding could not be resolved",
  [REASON_SELF_OWNED]: "a company on the path holds all of its own shares",
};

/** `owner` holds `low`–`high` (fractions, 0–1) of `owned`; `high` null when
 *  the share is not stated. `indirect`: the source says the stake is held
 *  through other companies (`resolveIndirect`). `beside`: on an indirect
 *  stake, the high end of the direct one the same filing states
 *  (`filedEdges`). */
export interface Edge {
  owner: string;
  owned: string;
  low: number;
  high: number | null;
  indirect?: boolean;
  beside?: number;
}

/** One interest's share, null when it states none, and whether the source
 *  calls it indirect. */
export type Reading = [[number, number | null] | null, boolean];

export interface Integrated {
  minimum?: number;
  maximum?: number;
  exact?: number;
  incomplete?: boolean;
  reason?: string;
  via?: string[];
}

/** Python's `round(x, d)`: ties go to the even neighbour. */
export function pyRound(x: number, d: number): number {
  const m = 10 ** d;
  const y = x * m;
  const f = Math.floor(y);
  if (y - f === 0.5) return (f % 2 === 0 ? f : f + 1) / m;
  return Number(x.toFixed(d));
}

/** A BODS `share` as [low, high] fractions, or null when it states nothing. */
export function shareBounds(share: unknown): [number, number | null] | null {
  if (!share || typeof share !== "object") return null;
  const s = share as Record<string, unknown>;
  const num = (...keys: string[]): number | null => {
    for (const k of keys) {
      const v = s[k];
      if (v === null || v === undefined || typeof v === "boolean") continue;
      const f = typeof v === "number" ? v : typeof v === "string" && v.trim() !== "" ? Number(v) : NaN;
      if (!Number.isFinite(f)) continue;
      return Math.max(0, Math.min(f, 100)) / 100;
    }
    return null;
  };
  const exact = num("exact");
  if (exact !== null) return [exact, exact];
  const lo = num("minimum", "exclusiveMinimum");
  const hi = num("maximum", "exclusiveMaximum");
  if (lo === null && hi === null) return null;
  return [lo ?? 0, hi];
}

const key = (a: string, b: string) => `${a}\u0001${b}`;
const unkey = (k: string): [string, string] => k.split("\u0001") as [string, string];

function solve(
  group: Set<string>,
  target: string,
  weights: Map<string, number>,
): { value: number | null; nodes: Set<string>; reason: string | null } {
  const G = "\u0000group";
  const w = new Map<string, number>();
  const back = new Map<string, number>();
  for (const [k, v] of weights) {
    const [a, b] = unkey(k);
    if (group.has(b)) {
      if (group.size === 1 && !group.has(a)) back.set(a, (back.get(a) ?? 0) + v);
      continue;
    }
    const src = group.has(a) ? G : a;
    if (src === b && src === G) continue;
    const kk = key(src, b);
    w.set(kk, (w.get(kk) ?? 0) + v);
  }
  const direct = new Map<string, number>();
  for (const [k, v] of w) {
    const [a, b] = unkey(k);
    if (a === G) direct.set(b, (direct.get(b) ?? 0) + v);
  }
  for (const v of direct.values()) if (v > OVER_100) return { value: null, nodes: new Set(), reason: REASON_OVER_100 };

  const selfShare = new Map<string, number>();
  for (const [k, v] of w) {
    const [a, b] = unkey(k);
    if (a === b) selfShare.set(b, v);
  }
  for (const s of selfShare.values()) if (s >= 1 - 1e-12) return { value: null, nodes: new Set(), reason: REASON_SELF_OWNED };
  const outEdges = new Map<string, [string, number][]>();
  const inEdges = new Map<string, [string, number][]>();
  for (const [k, v] of w) {
    const [a, b] = unkey(k);
    if (a === b) continue;
    const s = selfShare.get(b) ?? 0;
    const val = s ? v / (1 - s) : v;
    (outEdges.get(a) ?? outEdges.set(a, []).get(a)!).push([b, val]);
    (inEdges.get(b) ?? inEdges.set(b, []).get(b)!).push([a, val]);
  }
  const walk = (starts: string[], edges: Map<string, [string, number][]>, seen: Set<string>) => {
    const stack = [...starts];
    while (stack.length) {
      const n = stack.pop()!;
      for (const [m] of edges.get(n) ?? []) {
        if (!seen.has(m)) {
          seen.add(m);
          stack.push(m);
        }
      }
    }
    return seen;
  };
  const down = walk([G], outEdges, new Set());
  const up = walk([target], inEdges, new Set());
  if (!down.has(target)) return { value: null, nodes: new Set(), reason: REASON_NO_PATH };
  const backStarts = [...back.keys()].filter((a) => down.has(a));
  const upBack = walk(backStarts, inEdges, new Set(backStarts));
  const nodes = new Set<string>([...down].filter((n) => up.has(n) || upBack.has(n)));
  nodes.add(target);

  const value = new Map<string, number>();
  for (const n of nodes) value.set(n, 0);
  let settled = false;
  for (let i = 0; i < MAX_ITERATIONS; i++) {
    let delta = 0;
    for (const n of nodes) {
      let total = 0;
      for (const [a, v] of inEdges.get(n) ?? []) {
        if (a === G) total += v;
        else if (value.has(a)) total += value.get(a)! * v;
      }
      delta = Math.max(delta, Math.abs(total - value.get(n)!));
      value.set(n, total);
    }
    if (delta < TOLERANCE) {
      settled = true;
      break;
    }
  }
  if (!settled) return { value: null, nodes: new Set(), reason: REASON_NOT_CONVERGED };
  let result = value.get(target)!;
  let returned = 0;
  for (const [a, v] of back) returned += (value.get(a) ?? 0) * v;
  if (returned >= 1 - 1e-12) return { value: null, nodes: new Set(), reason: REASON_NOT_CONVERGED };
  if (returned > 0) result /= 1 - returned;
  if (result > OVER_100) return { value: null, nodes: new Set(), reason: REASON_OVER_100 };
  const onPath = new Set([...nodes].filter((n) => up.has(n) && n !== target));
  return { value: Math.min(result, 1), nodes: onPath, reason: null };
}

function topology(group: Set<string>, target: string, pairs: Iterable<string>): { nodes: Set<string>; reason: string | null } {
  const G = "\u0000group";
  const outEdges = new Map<string, Set<string>>();
  const inEdges = new Map<string, Set<string>>();
  for (const k of pairs) {
    const [a, b] = unkey(k);
    if (group.has(b) || a === b) continue;
    const src = group.has(a) ? G : a;
    (outEdges.get(src) ?? outEdges.set(src, new Set()).get(src)!).add(b);
    (inEdges.get(b) ?? inEdges.set(b, new Set()).get(b)!).add(src);
  }
  const walk = (start: string, edges: Map<string, Set<string>>) => {
    const seen = new Set<string>();
    const stack = [start];
    while (stack.length) {
      const n = stack.pop()!;
      for (const m of edges.get(n) ?? []) {
        if (!seen.has(m)) {
          seen.add(m);
          stack.push(m);
        }
      }
    }
    return seen;
  };
  const down = walk(G, outEdges);
  const up = walk(target, inEdges);
  if (!down.has(target)) return { nodes: new Set(), reason: REASON_NO_PATH };
  return { nodes: new Set([...down].filter((n) => up.has(n) && n !== target && n !== G)), reason: null };
}

function unstatedEdge(e: Edge): boolean {
  return e.low <= 0 && e.high === null;
}

/** Two readings of one holding as one: the higher of each end, never the sum.
 *  A reading that states no share gives way to one that does (MARMINT OÜ: a
 *  BO entry with no share beside a 100% shareholding is 100%). */
function widest(prev: Edge | undefined, e: Edge): Edge {
  if (!prev || (unstatedEdge(prev) && !unstatedEdge(e))) return e;
  if (unstatedEdge(e)) return prev;
  const high = prev.high === null || e.high === null ? null : Math.max(prev.high, e.high);
  const beside = [prev.beside, e.beside].filter((x): x is number => x !== undefined);
  return {
    owner: e.owner,
    owned: e.owned,
    low: Math.max(prev.low, e.low),
    high,
    indirect: Boolean(prev.indirect && e.indirect),
    ...(beside.length ? { beside: Math.max(...beside) } : {}),
  };
}

/** A holder's direct stake and its indirect one as one holding. One filing
 *  that states both does not say whether they overlap: at least the larger,
 *  at most the two added. In separate filings they may be one holding
 *  reported twice, and the larger is used (`ownership_math._together`). */
function together(own: Edge | undefined, e: Edge): Edge {
  if (!own || e.beside === undefined || unstatedEdge(own)) return widest(own, e);
  const high = own.high === null || e.high === null ? null : Math.min(1, Math.max(own.high, e.beside + e.high));
  return { owner: e.owner, owned: e.owned, low: Math.max(own.low, e.low), high };
}

/** The interests of one filing as edges, each indirect one marked with the
 *  direct share it is stated beside (`ownership_math.filed_edges`). */
export function filedEdges(owner: string, owned: string, readings: Reading[]): Edge[] {
  const edges = readings.map(([b, indirect]): Edge => {
    const [low, high] = b ?? [0, null];
    return { owner, owned, low, high, indirect };
  });
  const direct = edges.filter((e) => !e.indirect && !unstatedEdge(e)).map((e) => e.high ?? 1);
  if (!direct.length) return edges;
  const beside = Math.max(...direct);
  return edges.map((e) => (e.indirect && !unstatedEdge(e) ? { ...e, beside } : e));
}

/** Below this an indirect stake is explained by its chain: the rounding of a
 *  filed percentage. */
const EXPLAINED = 5e-5;

/** What `owner` holds of `owned` through the companies between them. */
function chainShare(pairs: Map<string, Edge>, owner: string, owned: string, high: boolean): number {
  const weights = new Map<string, number>();
  for (const [k, e] of pairs) if (k !== key(owner, owned)) weights.set(k, high ? (e.high ?? 0) : e.low);
  const r = solve(new Set([owner]), owned, weights);
  return r.reason === REASON_OVER_100 ? 1 : (r.value ?? 0);
}

/** `e` less what is counted elsewhere at each end; null when nothing is left. */
function less(e: Edge, low: number, high: number): Edge | null {
  if (unstatedEdge(e)) return low > 0 ? null : e;
  let lo = Math.max(0, e.low - low);
  let hi = e.high === null ? null : Math.max(0, e.high - high);
  if (lo <= EXPLAINED) lo = 0;
  if (hi !== null && hi <= EXPLAINED) hi = 0;
  if (lo === 0 && hi === 0) return null;
  return { ...e, low: lo, high: hi, indirect: true };
}

/** One edge per (owner, owned) pair, each indirect stake counted once: a
 *  stake the source calls indirect is the same holding as the chain it also
 *  states, so it is reduced by what the chain gives and dropped when the
 *  chain explains it all (`ownership_math.resolve_indirect`). */
export function resolveIndirect(edges: Iterable<Edge>): Edge[] {
  const direct = new Map<string, Edge>();
  const indirect = new Map<string, Edge>();
  for (const e of edges) {
    const side = e.indirect ? indirect : direct;
    const k = key(e.owner, e.owned);
    side.set(k, widest(side.get(k), e));
  }
  const pairs = new Map(direct);
  for (const [k, e] of indirect) pairs.set(k, together(direct.get(k), e));

  // Nearest the top first: a chain is read after the stakes on it are.
  const owners = new Map<string, Set<string>>();
  for (const e of pairs.values()) (owners.get(e.owned) ?? owners.set(e.owned, new Set()).get(e.owned)!).add(e.owner);
  const above = (node: string): number => {
    const seen = new Set<string>();
    const stack = [node];
    while (stack.length) {
      for (const a of owners.get(stack.pop()!) ?? []) {
        if (!seen.has(a)) {
          seen.add(a);
          stack.push(a);
        }
      }
    }
    return seen.size;
  };
  const order = [...indirect.entries()]
    .map(([k, e]) => ({ k, e, depth: above(e.owned) }))
    .sort((a, b) => a.depth - b.depth || (a.k < b.k ? -1 : a.k > b.k ? 1 : 0));
  for (const { k, e } of order) {
    if (e.owner === e.owned) continue;
    const low = chainShare(pairs, e.owner, e.owned, false);
    const high = chainShare(pairs, e.owner, e.owned, true);
    if (low <= 0 && high <= 0) continue;
    const rest = less(e, low, high);
    const own = direct.get(k);
    if (rest) pairs.set(k, together(own, rest));
    else if (own && !unstatedEdge(own)) pairs.set(k, own);
    else pairs.delete(k);
  }
  return [...pairs.values()];
}

/** How much of `target` the `group` holds, directly and through companies it
 *  holds, as a percentage interval. A repeated (owner, owned) pair is one
 *  holding: the widest reading is kept, never the sum. Pass the edges through
 *  `resolveIndirect` first when the source marks indirect stakes. */

export function integratedOwnership(edges: Iterable<Edge>, group: Iterable<string>, target: string): Integrated {
  const members = new Set(group);
  const pairs = new Map<string, Edge>();
  for (const e of edges) {
    const k = key(e.owner, e.owned);
    pairs.set(k, widest(pairs.get(k), e));
  }
  if (members.size === 0 || members.has(target)) return { reason: REASON_NO_PATH };

  const lowW = new Map<string, number>();
  for (const [k, e] of pairs) lowW.set(k, e.low);
  const lo = solve(members, target, lowW);
  if (lo.reason === REASON_NO_PATH) return { reason: REASON_NO_PATH };
  if (lo.value === null) return { reason: lo.reason ?? undefined };

  const topo = topology(members, target, pairs.keys());
  const onPath = new Set([...topo.nodes, ...members, target]);
  let unstated = false;
  for (const [k, e] of pairs) {
    const [a, b] = unkey(k);
    if (e.high === null && onPath.has(a) && onPath.has(b) && !members.has(b)) unstated = true;
  }
  let hi: number | null = null;
  if (!unstated) {
    const highW = new Map<string, number>();
    for (const [k, e] of pairs) highW.set(k, e.high ?? 0);
    const h = solve(members, target, highW);
    if (h.value !== null) hi = h.value;
    else if (h.reason === REASON_OVER_100) hi = 1;
  }
  const via = [...topo.nodes].sort();
  if (lo.value <= 0 && hi === null) return { reason: REASON_NO_SHARES, incomplete: true, ...(via.length ? { via } : {}) };
  const out: Integrated = { minimum: pyRound(lo.value * 100, 6) };
  if (hi !== null) out.maximum = pyRound(Math.max(hi, lo.value) * 100, 6);
  if (out.maximum !== undefined && Math.abs(out.minimum! - out.maximum) < 1e-9) out.exact = out.minimum;
  if (hi === null) out.incomplete = true;
  if (via.length) out.via = via;
  return out;
}

/** 67 → "67%", 16.666… → "16.67%" — Python's `f"{round(v, 2):g}%"`. */
export function percentText(v: number): string {
  return `${String(pyRound(v, 2))}%`;
}

/** A figure in words: "67%", "50–75%", "at least 24%", "up to 10%"; null
 *  when it states nothing. */
export function figureText(fig: { minimum?: number | null; maximum?: number | null } | null | undefined): string | null {
  if (!fig) return null;
  const lo = fig.minimum ?? null;
  const hi = fig.maximum ?? null;
  if (lo === null && hi === null) return null;
  if (lo !== null && hi !== null) {
    if (pyRound(lo, 2) === pyRound(hi, 2)) return percentText(lo);
    if (lo <= 0) return `up to ${percentText(hi)}`;
    return `${percentText(lo).slice(0, -1)}–${percentText(hi)}`;
  }
  if (lo !== null && lo > 0) return `at least ${percentText(lo)}`;
  return null;
}
