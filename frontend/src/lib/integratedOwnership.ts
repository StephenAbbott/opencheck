/**
 * integratedOwnership — how much of the subject each party above it holds
 * (Phase 339), for the FullCheck "Integrated ownership" band.
 *
 * The mirror of `backend/opencheck/integrated_ownership.py`. The lookup
 * freezes the backend's payload into the `integrated_ownership` event; this
 * file recomputes it in the browser as FullCheck expands the network, so the
 * band grows with the graph. Both run the case table
 * `integratedOwnershipCases.json`; `tests/test_frontend_parity.py` compares
 * the excluded-source lists and the status words.
 *
 * The rules, each Stephen's decision on the ticket (15 Oct 2026):
 * shareholding interests only (a voting-rights path is listed, without a
 * figure); one figure per source, never added across sources; GLEIF and MEIP
 * are not ownership; an ended holding is "formerly", with no figure; no
 * threshold — context, never a signal.
 */

import { withoutSummaries } from "./bodsComponents";
import { refIndex, resolveRef } from "./bodsRefs";
import { interestEnded, recordClosed } from "./relationshipStatus";
import { REASON_WORDS, figureText, filedEdges, integratedOwnership, pyRound, resolveIndirect, shareBounds, type Edge, type Reading } from "./ownershipMath";
import { isUndatedRelationship } from "./undated";

type Stmt = Record<string, unknown>;

export const METHOD = "integrated_ownership";
export const METHOD_URL = "https://docs.trank.no/white_papers";

/** The plain-words description the page prints beside the figures — the
 *  backend's `METHOD_DESCRIPTION`, word for word (parity-tested). */
export const METHOD_DESCRIPTION =
  "How much of the company each party holds, directly and through the " +
  "companies it holds: shares are multiplied along each path and added " +
  "across paths, and a company's own shares are given back to its other " +
  "holders. Where one filing states a direct and an indirect share without " +
  "saying whether they overlap, the figure is a range, from the larger to " +
  "the two added. Each source is computed on its own; figures from two sources " +
  "are listed side by side, never added. Shareholdings only — voting " +
  "rights, roles and control are not shares. For a person it is arithmetic " +
  "on what was filed, not a determination of beneficial ownership. Context, " +
  "not a finding.";
export const METHOD_CREDIT =
  "Method: integrated ownership as published by T-Rank (https://docs.trank.no/white_papers).";

/** GLEIF Level 2 is accounting consolidation; MEIP is group membership. */
export const EXCLUDED_SOURCES = new Set(["gleif", "bods_gleif", "meip"]);
export const EXCLUDED_DESCRIPTIONS = new Set([
  "GLEIF",
  "GLEIF — Global LEI Foundation (BODS bulk dataset)",
  "OECD-UNSD Multinational Enterprise Information Platform (MEIP)",
  "OECD-UNSD Multinational Enterprise Information Platform (MEIP), 'Group Register' sheet.",
]);

export const SHAREHOLDING = "shareholding";
export const VOTING_RIGHTS = "votingRights";

export type HolderStatus = "current" | "voting_rights_only" | "formerly";

export const STATUS_WORDS: Record<Exclude<HolderStatus, "current">, string> = {
  voting_rights_only: "Voting rights, not shares, on this path",
  formerly: "Formerly — every path to the company has ended",
};

export interface Figure {
  source_id: string;
  source: string;
  minimum?: number;
  maximum?: number;
  exact?: number;
  incomplete?: boolean;
  reason?: string;
  via?: string[];
  direct: boolean;
  via_names: string[];
  /** The subject's own subsidiaries among `via_names`: the holder is credited
   *  its share of the company's own shares they hold (the give-back). */
  treasury_names?: string[];
  /** The figure rests on a holding no source dates (lib/undated.ts). */
  undated?: true;
  text: string;
  /** The record this figure is about, on a row that joins two (`matched_by`). */
  party?: string;
}

export interface Holder {
  party: string;
  name: string;
  kind: "person" | "entity";
  figures: Figure[];
  status: HolderStatus;
  sources: string[];
  note?: string;
  /** The other records of a holder one source files twice, or that two
   *  sources name (`matched_by`). */
  other_records?: string[];
  /** Two sources' records under one name, listed as one (`groupSameOwner`). */
  matched_by?: "name";
}

export interface IntegratedOwnershipPayload {
  method: string;
  as_of: string;
  description?: string;
  credit?: string;
  holders: Holder[];
  subject_ids?: string[];
  /** Said once under the table when any figure rests on an undated holding. */
  undated_note?: string;
}

/** Mirrors `integrated_ownership.UNDATED_NOTE` (parity-tested). */
export const UNDATED_NOTE =
  "Includes holdings the sources do not date: they are read as current, and may have ended.";

/** Mirrors `integrated_ownership.UNDATED_MARK` (parity-tested): after an
 *  undated figure in the table, and opening the note beneath it. */
export const UNDATED_MARK = "*";

/** What a screen reader hears in place of the mark. */
export const UNDATED_MARK_SPOKEN = "no date given, see the note below the table";

const SUBJECT = "\u0000subject";

const rd = (s: Stmt): Stmt => (s.recordDetails ?? {}) as Stmt;

export function sourceKey(s: Stmt): [string, string] {
  const src = (s.source ?? {}) as Stmt;
  const desc = String(src.description ?? "").trim();
  const sid = String(src.opencheckSourceId ?? "").trim();
  return [sid || desc, desc || sid];
}

function excluded(s: Stmt): boolean {
  const src = (s.source ?? {}) as Stmt;
  return (
    EXCLUDED_SOURCES.has(String(src.opencheckSourceId ?? "").trim()) ||
    EXCLUDED_DESCRIPTIONS.has(String(src.description ?? "").trim())
  );
}

export function partyName(s: Stmt | undefined): string {
  if (!s) return "";
  const d = rd(s);
  if (typeof d.name === "string" && d.name.trim()) return d.name.trim();
  for (const n of (d.names ?? []) as Stmt[]) {
    const full = String(n?.fullName ?? "").trim();
    if (full) return full;
  }
  return "";
}

/** A relationship's current shareholding: what the source calls indirect, and
 *  everything else (`share_edges`). */
function shareEdges(s: Stmt, owner: string, owned: string, asOf: string): Edge[] {
  const closed = recordClosed(s);
  const readings = ((rd(s).interests ?? []) as Stmt[])
    .filter((i) => i && i.type === SHAREHOLDING && !interestEnded(i, closed, asOf))
    .map((i): Reading => [shareBounds(i.share), i.directOrIndirect === "indirect"]);
  return filedEdges(owner, owned, readings);
}

const nameKey = (s: Stmt): string =>
  partyName(s).normalize("NFKC").toLowerCase().replace(/[\u2019\u02bc]/g, "'").split(/\s+/).filter(Boolean).join(" ");

/** Birth dates that disagree, or two identifiers under one scheme. */
function conflict(a: Stmt, b: Stmt): boolean {
  const [x, y] = [a, b].map((s) => String(rd(s).birthDate ?? "").trim());
  if (x && y && !x.startsWith(y) && !y.startsWith(x)) return true;
  const ids = (s: Stmt) => {
    const found = new Map<string, Set<string>>();
    for (const i of (rd(s).identifiers ?? []) as Stmt[]) {
      if (!i?.scheme || !i.id) continue;
      const k = String(i.scheme);
      (found.get(k) ?? found.set(k, new Set()).get(k)!).add(String(i.id));
    }
    return found;
  };
  const [p, q] = [ids(a), ids(b)];
  return [...p].some(([k, v]) => q.has(k) && ![...v].some((id) => q.get(k)!.has(id)));
}

/** statementId → canonical id for a person one source files twice as a holder
 *  of one company: once as a beneficial owner, once as the founder, partner or
 *  shareholder. The backend's `same_holder_canon`, which says why the rule is
 *  one record in one role to one in the other, never two of the same role. */
function sameHolderCanon(statements: Stmt[], asOf: string, c: (x: string) => string): Record<string, string> {
  const index = refIndex(statements);
  const people = new Map<string, Stmt>();
  for (const s of statements) {
    if (s.recordType !== "person" || typeof s.statementId !== "string") continue;
    if (["anonymousPerson", "unknownPerson"].includes(String(rd(s).personType))) continue;
    if (!people.has(c(s.statementId))) people.set(c(s.statementId), s);
  }
  type Side = Map<string, { low: number; direct: boolean }>;
  const groups = new Map<string, [Side, Side]>();
  for (const s of statements) {
    if (s.recordType !== "relationship" || excluded(s)) continue;
    const owned = resolveRef(rd(s).subject, index);
    const ownerSid = resolveRef(rd(s).interestedParty, index);
    if (!owned || !ownerSid) continue;
    const owner = c(ownerSid);
    const person = people.get(owner);
    if (!person) continue;
    const closed = recordClosed(s);
    const current = ((rd(s).interests ?? []) as Stmt[]).filter(
      (i) => i && (i.type === SHAREHOLDING || i.type === VOTING_RIGHTS) && !interestEnded(i, closed, asOf),
    );
    const name = nameKey(person);
    if (!current.length || !name) continue;
    const declared = current.some((i) => i.beneficialOwnershipOrControl === true);
    const low = Math.max(-1, ...current.map((i) => shareBounds(i.share)?.[0] ?? -1));
    const direct = current.some((i) => i.directOrIndirect !== "indirect");
    const k = [sourceKey(s)[0], c(owned), name].join("\u0001");
    const side = (groups.get(k) ?? groups.set(k, [new Map(), new Map()]).get(k)!)[declared ? 0 : 1];
    const was = side.get(owner);
    side.set(owner, { low: Math.max(was?.low ?? -1, low), direct: Boolean(was?.direct) || direct });
  }

  const root = new Map<string, string>();
  const find = (x: string): string => {
    while (root.has(x)) x = root.get(x)!;
    return x;
  };
  for (const k of [...groups.keys()].sort(byCodePoint)) {
    const [declaredBy, heldBy] = groups.get(k)!;
    const pairs: { gap: number; indirect: boolean; b: string; h: string }[] = [];
    for (const [b, x] of declaredBy) {
      if (heldBy.has(b)) continue;
      for (const [h, y] of heldBy) {
        if (declaredBy.has(h) || conflict(people.get(b)!, people.get(h)!)) continue;
        pairs.push({ gap: pyRound(Math.abs(x.low - y.low), 2), indirect: !x.direct, b, h });
      }
    }
    pairs.sort(
      (p, q) => p.gap - q.gap || Number(p.indirect) - Number(q.indirect) || byCodePoint(p.b, q.b) || byCodePoint(p.h, q.h),
    );
    const used = new Set<string>();
    for (const { b, h } of pairs) {
      if (used.has(b) || used.has(h)) continue;
      used.add(b).add(h);
      const [x, y] = [find(b), find(h)].sort(byCodePoint);
      if (x !== y) root.set(y, x);
    }
  }
  const merged: Record<string, string> = {};
  for (const node of root.keys()) merged[node] = find(node);
  if (root.size) {
    for (const s of statements) {
      if (s.recordType !== "person" || typeof s.statementId !== "string") continue;
      const node = c(s.statementId);
      if (find(node) !== node) merged[s.statementId] = find(node);
    }
  }
  return merged;
}

type EdgeKind = "share" | "voting" | "ended" | null;

function edgeKind(s: Stmt, asOf: string): EdgeKind {
  const closed = recordClosed(s);
  const kinds = ((rd(s).interests ?? []) as Stmt[]).filter(
    (i) => i && (i.type === SHAREHOLDING || i.type === VOTING_RIGHTS),
  );
  if (kinds.length === 0) return null;
  const current = kinds.filter((i) => !interestEnded(i, closed, asOf));
  if (current.some((i) => i.type === SHAREHOLDING)) return "share";
  return current.length ? "voting" : "ended";
}

function upstream(edges: [string, string][], target: string): Set<string> {
  const owners = new Map<string, Set<string>>();
  for (const [a, b] of edges) (owners.get(b) ?? owners.set(b, new Set()).get(b)!).add(a);
  const seen = new Set<string>();
  const stack = [target];
  while (stack.length) {
    const n = stack.pop()!;
    for (const a of owners.get(n) ?? []) {
      if (!seen.has(a)) {
        seen.add(a);
        stack.push(a);
      }
    }
  }
  seen.delete(target);
  return seen;
}

const byCodePoint = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

export function figureWords(fig: { minimum?: number; maximum?: number; reason?: string }): string {
  const text = figureText(fig);
  if (text) return text;
  if (fig.reason && REASON_WORDS[fig.reason]) return `No figure — ${REASON_WORDS[fig.reason]}`;
  return "No figure";
}

/** The route in words: directly, through A and B, or both — then the
 *  company's own shares given back to the holder (`route_words`). `read` adds a name's
 *  Latin form. */
export function routeWords(
  fig: { direct?: boolean; via_names?: string[]; treasury_names?: string[] },
  read: (name: string) => string = (name) => name,
): string {
  const treasury = (fig.treasury_names ?? []).filter(Boolean);
  const names = (fig.via_names ?? []).filter((n) => n && !treasury.includes(n));
  let route: string;
  if (names.length) {
    const through = `through ${names.map(read).join(", ")}`;
    route = fig.direct ? `directly and ${through}` : through;
  } else {
    route = fig.direct ? "directly" : "";
  }
  if (treasury.length) {
    const given = `with its share of the company's own shares held by ${treasury.map(read).join(", ")}`;
    route = route ? `${route}, ${given}` : given;
  }
  return route;
}

function downstream(edges: [string, string][], source: string): Set<string> {
  const owned = new Map<string, Set<string>>();
  for (const [a, b] of edges) (owned.get(a) ?? owned.set(a, new Set()).get(a)!).add(b);
  const seen = new Set<string>();
  const stack = [source];
  while (stack.length) {
    const n = stack.pop()!;
    for (const b of owned.get(n) ?? []) {
      if (!seen.has(b)) {
        seen.add(b);
        stack.push(b);
      }
    }
  }
  seen.delete(source);
  return seen;
}

const figureOrder = (a: Figure, b: Figure) =>
  -(a.minimum ?? 0) + (b.minimum ?? 0) || byCodePoint(a.source, b.source) || byCodePoint(a.source_id, b.source_id);

const RANK: Record<HolderStatus, number> = { current: 0, voting_rights_only: 1, formerly: 2 };
const largest = (h: Holder) => (h.figures.length ? Math.max(...h.figures.map((f) => f.minimum ?? 0)) : 0);
const holderOrder = (a: Holder, b: Holder) =>
  RANK[a.status] - RANK[b.status] ||
  largest(b) - largest(a) ||
  byCodePoint(a.name.toLowerCase(), b.name.toLowerCase()) ||
  byCodePoint(a.party, b.party);

/** Every record behind a row (`party_ids`). */
const partyIds = (h: Holder) => [h.party, ...(h.other_records ?? [])];

/** The payload, as `integrated_ownership.compute` builds it. `canon` maps a
 *  statementId to its reconciled node (FullCheck's `reconcileBods` remap). */
export function computeIntegratedOwnership(
  statements: Stmt[],
  subjectIds: Iterable<string>,
  asOf: string,
  canon: Record<string, string> = {},
): IntegratedOwnershipPayload {
  const base = (x: string) => canon[x] ?? x;
  // One holder a source files in two roles is one row.
  const same = sameHolderCanon(statements, asOf, base);
  const c = (x: string) => same[base(x)] ?? base(x);
  const index = refIndex(statements);
  const subjects = new Set([...subjectIds].filter(Boolean).map(c));
  const byCanon = new Map<string, Stmt>();
  for (const s of statements) {
    if ((s.recordType === "entity" || s.recordType === "person") && typeof s.statementId === "string") {
      const cid = c(s.statementId);
      const prev = byCanon.get(cid);
      if (!prev || (!partyName(prev) && partyName(s))) byCanon.set(cid, s);
    }
  }
  const node = (raw: unknown): string => {
    const sid = resolveRef(raw, index);
    if (!sid) return "";
    const n = c(sid);
    return subjects.has(n) ? SUBJECT : n;
  };

  const share = new Map<string, Edge[]>();
  const voting = new Map<string, [string, string][]>();
  const ended = new Map<string, [string, string][]>();
  const labels = new Map<string, string>();
  const undated = new Map<string, [string, string][]>();
  const push = <T,>(m: Map<string, T[]>, k: string, v: T) => (m.get(k) ?? m.set(k, []).get(k)!).push(v);
  for (const s of withoutSummaries(statements)) {
    if (s.recordType !== "relationship" || excluded(s)) continue;
    const d = rd(s);
    const owned = node(d.subject);
    const owner = node(d.interestedParty);
    if (!owned || !owner) continue;
    const kind = edgeKind(s, asOf);
    if (!kind) continue;
    const [k, label] = sourceKey(s);
    if (!labels.has(k)) labels.set(k, label);
    if (kind === "share") {
      for (const e of shareEdges(s, owner, owned, asOf)) push(share, k, e);
      if (isUndatedRelationship(s)) push(undated, k, [owner, owned] as [string, string]);
    } else if (kind === "voting") push(voting, k, [owner, owned] as [string, string]);
    else push(ended, k, [owner, owned] as [string, string]);
  }

  type Work = Holder & { _voting: string[]; _ended: string[] };
  const holders = new Map<string, Work>();
  const holder = (pid: string): Work => {
    let h = holders.get(pid);
    if (!h) {
      const st = byCanon.get(pid);
      h = {
        party: pid,
        name: partyName(st) || pid,
        kind: st?.recordType === "person" ? "person" : "entity",
        figures: [],
        status: "current",
        sources: [],
        _voting: [],
        _ended: [],
      };
      holders.set(pid, h);
    }
    return h;
  };

  const keys = [...new Set([...share.keys(), ...voting.keys(), ...ended.keys()])].sort(byCodePoint);
  for (const k of keys) {
    const sedges = resolveIndirect(share.get(k) ?? []);
    const spairs = sedges.map((e) => [e.owner, e.owned] as [string, string]);
    const v = voting.get(k) ?? [];
    const withShares = upstream(spairs, SUBJECT);
    const withVotes = upstream([...spairs, ...v], SUBJECT);
    const withEnded = upstream([...spairs, ...v, ...(ended.get(k) ?? [])], SUBJECT);
    // See `compute`: a company a holder reaches only through the subject is
    // the subject's own subsidiary — the give-back, not a route.
    const aroundSubject = spairs.filter(([a]) => a !== SUBJECT);
    const reachesSubject = new Set([...withShares, SUBJECT]);
    for (const pid of [...withShares].sort(byCodePoint)) {
      const r = integratedOwnership(sedges, [pid], SUBJECT);
      const via = (r.via ?? []).filter((x) => x !== SUBJECT);
      const fig: Figure = {
        source_id: k,
        source: labels.get(k)!,
        ...(r.minimum !== undefined ? { minimum: r.minimum } : {}),
        ...(r.maximum !== undefined ? { maximum: r.maximum } : {}),
        ...(r.exact !== undefined ? { exact: r.exact } : {}),
        ...(r.incomplete ? { incomplete: true } : {}),
        ...(r.reason ? { reason: r.reason } : {}),
        ...(via.length ? { via } : {}),
        direct: sedges.some((e) => e.owner === pid && e.owned === SUBJECT),
        via_names: via.map((x) => partyName(byCanon.get(x)) || x),
        text: "",
      };
      const ownReach = downstream(aroundSubject, pid);
      const treasury = via.filter((x) => !ownReach.has(x));
      if (treasury.length) fig.treasury_names = treasury.map((x) => partyName(byCanon.get(x)) || x);
      const onPath = new Set([...downstream(spairs, pid), pid]);
      if ((undated.get(k) ?? []).some(([a, b]) => onPath.has(a) && reachesSubject.has(b))) fig.undated = true;
      fig.text = figureWords(fig);
      holder(pid).figures.push(fig);
    }
    for (const pid of [...withVotes].filter((p) => !withShares.has(p)).sort(byCodePoint)) holder(pid)._voting.push(k);
    for (const pid of [...withEnded].filter((p) => !withVotes.has(p)).sort(byCodePoint)) holder(pid)._ended.push(k);
  }

  const others = new Map<string, string[]>();
  for (const [dropped, kept] of Object.entries(same)) push(others, kept, dropped);
  const out: Holder[] = [];
  for (const h of holders.values()) {
    const { _voting, _ended, ...rest } = h;
    const row: Holder = rest;
    if (others.has(row.party)) row.other_records = others.get(row.party)!.sort(byCodePoint);
    if (row.figures.length) {
      row.status = "current";
      row.figures.sort(figureOrder);
      row.sources = row.figures.map((f) => f.source);
    } else if (_voting.length) {
      row.status = "voting_rights_only";
      row.sources = [...new Set(_voting.map((k) => labels.get(k)!))].sort(byCodePoint);
    } else {
      row.status = "formerly";
      row.sources = [...new Set(_ended.map((k) => labels.get(k)!))].sort(byCodePoint);
    }
    if (row.status !== "current") row.note = STATUS_WORDS[row.status];
    out.push(row);
  }
  out.sort(holderOrder);
  const payload: IntegratedOwnershipPayload = {
    method: METHOD,
    as_of: asOf,
    description: METHOD_DESCRIPTION,
    credit: METHOD_CREDIT,
    holders: out,
  };
  if (out.some((h) => h.figures.some((f) => f.undated))) payload.undated_note = UNDATED_NOTE;
  return payload;
}

/**
 * Two sources' rows for one owner, on one row with a figure each: the backend's
 * `same_owner.group_same_owner`, for the list FullCheck recomputes as the
 * network grows. Only the list changes, never the statements or the graph.
 *
 * Two rows are one owner when the lookup's own payload (`frozen`) says so, or
 * when their names are the same as written. The backend also reads legal forms
 * ("Qatar Holding" and "Qatar Holding LLC"), which this side has no list of, so
 * that pair arrives through `frozen`. A country, birth year or identifier that
 * disagrees keeps rows apart, and so does a name that fits two of them.
 */
export function groupSameOwner(
  payload: IntegratedOwnershipPayload,
  statements: Stmt[],
  canon: Record<string, string> = {},
  frozen: IntegratedOwnershipPayload | null = null,
): IntegratedOwnershipPayload {
  const rows = payload.holders.filter((h) => h.status === "current" && h.figures.length);
  const rowOf = new Map<string, Holder>();
  for (const h of rows) for (const id of partyIds(h)) rowOf.set(id, h);
  const records = new Map<Holder, Stmt[]>(rows.map((h) => [h, []]));
  for (const s of statements) {
    if ((s.recordType !== "entity" && s.recordType !== "person") || typeof s.statementId !== "string") continue;
    const h = rowOf.get(s.statementId) ?? rowOf.get(canon[s.statementId] ?? "");
    if (h) records.get(h)!.push(s);
  }
  const joined = new Map<Holder, number>();
  (frozen?.holders ?? []).forEach((f, i) => {
    if (!f.matched_by) return;
    for (const id of partyIds(f)) {
      const h = rowOf.get(id) ?? rowOf.get(canon[id] ?? "");
      if (h) joined.set(h, i);
    }
  });
  const facts = new Map(
    rows.map((h) => {
      const own = records.get(h)!;
      const country = own.map((s) => String((rd(s).jurisdiction as Stmt | undefined)?.code ?? "").toUpperCase().split("-")[0]);
      const type = own.map((s) => String((rd(s).entityType as Stmt | undefined)?.type ?? ""));
      return [h, {
        name: h.name.toLowerCase().split(/\s+/).filter(Boolean).join(" "),
        country: h.kind === "person" ? undefined : country.find((c) => c.length === 2),
        birth: own.map((s) => String(rd(s).birthDate ?? "").slice(0, 4)).find(Boolean),
        state: type.some((t) => t === "state" || t === "stateBody"),
      }] as const;
    }),
  );
  const sameName = (a: Holder, b: Holder): boolean => {
    if (joined.has(a) && joined.get(a) === joined.get(b)) return true;
    const [x, y] = [facts.get(a)!, facts.get(b)!];
    return (
      a.kind === b.kind &&
      x.name === y.name &&
      !(x.country && y.country && x.country !== y.country) &&
      !(x.birth && y.birth && x.birth !== y.birth)
    );
  };
  const oneOwner = (a: Holder, b: Holder): boolean =>
    facts.get(a)!.state === facts.get(b)!.state &&
    !a.figures.some((f) => b.figures.some((g) => g.source_id === f.source_id)) &&
    !records.get(a)!.some((x) => records.get(b)!.some((y) => conflict(x, y)));

  const fits = new Map(rows.map((h) => [h, rows.filter((r) => r === h || sameName(h, r))]));
  const done = new Map<Holder, Holder | null>();
  for (const h of rows) {
    const group = fits.get(h)!;
    if (group.length === 1 || done.has(h)) continue;
    const settled = group.every((r) => fits.get(r)!.length === group.length && group.every((x) => fits.get(r)!.includes(x)));
    if (!settled || !group.every((a, i) => group.slice(i + 1).every((b) => oneOwner(a, b)))) continue;
    const official = (r: Holder) =>
      records.get(r)!.some((s) => ((s.source as Stmt | undefined)?.type as unknown[] | undefined)?.includes("officialRegister"));
    const lead = group.find(official) ?? group[0];
    const figures = group.flatMap((r) => r.figures.map((f) => ({ ...f, party: r.party }))).sort(figureOrder);
    for (const r of group) done.set(r, null);
    done.set(lead, {
      ...lead,
      figures,
      sources: figures.map((f) => f.source),
      other_records: [...new Set(group.flatMap(partyIds))].filter((id) => id !== lead.party).sort(byCodePoint),
      matched_by: "name",
    });
  }
  if (!done.size) return payload;
  const holders = payload.holders.map((h) => (done.has(h) ? done.get(h)! : h)).filter((h) => h !== null);
  return { ...payload, holders: holders.sort(holderOrder) };
}

/** The subject's statementIds in a network: every entity statement carrying
 *  the looked-up LEI (one per source before reconciliation). */
export function subjectIdsFor(statements: Stmt[], lei: string, leiOf: (s: Stmt) => string | null): string[] {
  const want = lei.trim().toUpperCase();
  return statements
    .filter((s) => s.recordType === "entity" && typeof s.statementId === "string" && leiOf(s)?.toUpperCase() === want)
    .map((s) => s.statementId as string);
}

/** One holder in a few words for a tree row: "24% (OpenSanctions); 50.1%
 *  (Wikidata)", or the status note for a holder with no figure. */
export function ownershipCellText(h: Holder, id: string = h.party): string {
  if (h.status !== "current") return h.status === "formerly" ? "formerly held shares" : "voting rights, not shares";
  // A tree row has no note beneath it, so an undated figure says so in words.
  // The graph keeps two sources' records apart, so each shows its own figure.
  const own = h.figures.filter((f) => f.party === id);
  return (own.length ? own : h.figures).map((f) => `${f.text} (${f.source}${f.undated ? ", no date given" : ""})`).join("; ");
}

/** Node id → the tree-row text, for every holder in a payload. */
export function ownershipByNode(payload: IntegratedOwnershipPayload | null | undefined): Map<string, string> {
  const out = new Map<string, string>();
  for (const h of payload?.holders ?? [])
    for (const id of partyIds(h)) out.set(id, ownershipCellText(h, id));
  return out;
}
