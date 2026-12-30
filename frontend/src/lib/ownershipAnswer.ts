/**
 * "Who owns and controls it?" — the `ownership_answer` lookup event.
 *
 * The backend (`opencheck/ownership_answer.py`) writes the sentence from fixed
 * templates and works out the bar, the diagram and how far the chain goes.
 * Nothing here writes or changes a sentence. This module holds the payload's
 * types and the few decisions the page makes when it draws it: which colour a
 * holder wears, which holders carry a sanctions tag, what the one-line risk
 * box says, and where each box of the diagram goes.
 */

import type { RiskSignal } from "./api";
import type { OwnershipPaths } from "./ownershipPaths";
import { isNameOnlyLead } from "./signalTally";
import type { OwnerComparison } from "./ownerComparison";

export interface AnswerSource {
  id: string;
  label: string;
  official: boolean;
  /** "record dated 16 May 2016", or null when the source gives no date. */
  dated: string | null;
}

export interface AnswerHolder {
  party: string;
  name: string;
  kind: string;
  /** ISO 3166 code, or null. */
  country: string | null;
  text: string | null;
  minimum: number | null;
  maximum: number | null;
  /** "through Haudemaja OÜ and OÜ TerraBorealis". */
  route: string | null;
  /** The nominee note, only when a source or the name supports one. */
  nominee: string | null;
  declared: boolean;
  /** "Nigeria's register", when its entries are quoted as its own claim. */
  listed_by?: string | null;
  /** Every statement and record id of this party, across sources. */
  ids: string[];
}

export interface AnswerSegment {
  kind: "holder" | "others" | "unnamed" | "range" | "rest";
  label: string;
  party: string | null;
  text: string;
  /** Percent of the bar. */
  width: number;
}

export interface DiagramNode {
  id: string;
  name: string;
  kind: "subject" | "person" | "state" | "entity";
  /** 0 is the company checked; each step up is one owner further away. */
  layer: number;
  country: string | null;
  text: string | null;
  ids: string[];
}

export interface DiagramEdge {
  owner: string;
  owned: string;
  text: string | null;
  minimum: number | null;
}

export interface AnswerDiagram {
  nodes: DiagramNode[];
  edges: DiagramEdge[];
}

export interface AmlrPerson {
  party: string | null;
  name: string;
  kind: string;
  detail: string;
  /** The records leave open whether they reach the test. */
  uncertain: boolean;
}

export interface AmlrGroup {
  key: string;
  title: string;
  /** "53 and 54"; empty for a group no article names. */
  article: string;
  people: AmlrPerson[];
  more: number;
  note: string | null;
}

/** What the EU AML Regulation's tests find (backend `amlr_answer.py`). */
export interface AmlrAnswer {
  heading: string;
  applies_from: string;
  in_force: boolean;
  sentence: string;
  groups: AmlrGroup[];
  note: string;
}

export interface OwnershipAnswer {
  template: number;
  as_of: string;
  case: string;
  sentence: string;
  said_by: string | null;
  source: AnswerSource | null;
  holders: AnswerHolder[];
  more_holders: number;
  bar: AnswerSegment[] | null;
  diagram: AnswerDiagram | null;
  people: string | null;
  reach: { complete: boolean; text: string | null } | null;
  notes: { source_id: string | null; text: string }[];
  /** Says that a name shown in brackets is a transliteration. */
  latin_note?: string | null;
  /** One route up to each last known owner, drawn beside FullCheck's graph.
   *  Null when it could not be worked out; absent on older saved reports. */
  paths?: OwnershipPaths | null;
  /** For a company in an EU member state; null elsewhere, and absent on a run
   *  recorded before it existed. */
  amlr?: AmlrAnswer | null;
  /** The sources side by side. Absent on a run recorded before it existed;
   *  null when no source names an owner. */
  comparison?: OwnerComparison | null;
}

let regionNames: Intl.DisplayNames | null = null;

/** "Iran" for IR; the country for a subdivision ("US-DE"); "" for none. */
export function countryName(code: string | null | undefined): string {
  const cc = (code ?? "").trim().toUpperCase().split("-")[0];
  if (!/^[A-Z]{2}$/.test(cc)) return "";
  try {
    regionNames ??= new Intl.DisplayNames(["en"], { type: "region" });
    const name = regionNames.of(cc);
    return name && name !== cc ? name : cc;
  } catch {
    return cc;
  }
}

/** Which source the holdings are from, and its date. For an exempt company the
 *  sentence is a register's and the shares another source's, so the line says
 *  which of the two it is about. */
export function sourceLine(answer: OwnershipAnswer): string {
  const src = answer.source;
  if (!src) return "";
  const text = `${src.label}, ${src.dated ?? "no date given"}`;
  return answer.case === "exempt" && answer.holders.length > 0 ? `Shares: ${text}` : text;
}

const HOLDER_FILLS = [
  "bg-oo-holding-first",
  "bg-oo-holding-second",
  "bg-oo-holding-third",
  "bg-oo-holding-fourth",
];
/** Hatched: the share the filed ranges leave open. */
const RANGE_FILL =
  "bg-[repeating-linear-gradient(135deg,theme(colors.oo.holding.second)_0_3px,theme(colors.oo.graph.ownershipTint)_3px_8px)]";

export interface AnswerRow {
  key: string;
  label: string;
  text: string;
  fill: string;
  width: number;
  country: string;
  detail: string;
  sanctioned: boolean;
  holder: boolean;
}

/** The parties a sanctions list names, by statement and record id. A
 *  name-only lead is not a match, so it tags nobody. */
export function sanctionedIds(signals: readonly RiskSignal[]): Set<string> {
  const ids = new Set<string>();
  for (const s of signals) {
    if (s.code !== "RELATED_SANCTIONED" || isNameOnlyLead(s)) continue;
    const e = (s.evidence ?? {}) as Record<string, unknown>;
    const all = [e.subject_statement_id, ...(Array.isArray(e.subject_statement_ids) ? e.subject_statement_ids : [])];
    for (const id of all) if (typeof id === "string" && id) ids.add(id);
  }
  return ids;
}

/** The bar's segments, which are also its key. A source that gives no shares
 *  has no bar: the holders are then listed without one. */
export function answerRows(answer: OwnershipAnswer, signals: readonly RiskSignal[]): AnswerRow[] {
  const flagged = sanctionedIds(signals);
  const byParty = new Map(answer.holders.map((h) => [h.party, h]));
  const segments: AnswerSegment[] =
    answer.bar && answer.bar.length > 0
      ? answer.bar
      : answer.holders.map((h) => ({ kind: "holder", label: h.name, party: h.party, text: h.text ?? "", width: 0 }));
  let owners = 0;
  return segments.map((seg, i) => {
    const h = seg.party ? byParty.get(seg.party) : undefined;
    let fill = "bg-oo-holding-unnamed";
    if (seg.kind === "range") fill = RANGE_FILL;
    else if (seg.kind === "holder" && h?.nominee) fill = "bg-oo-holding-nominee";
    else if (seg.kind === "holder") fill = HOLDER_FILLS[Math.min(owners++, HOLDER_FILLS.length - 1)];
    return {
      key: `${seg.kind}:${seg.party ?? i}`,
      label: seg.label,
      text: seg.text,
      fill,
      width: seg.width,
      country: countryName(h?.country),
      detail: [h?.nominee, h?.route].filter(Boolean).join("; "),
      sanctioned: Boolean(h?.ids.some((id) => flagged.has(id))),
      holder: seg.kind === "holder",
    };
  });
}

/** The one-line risk box: a count and the first two labels, in the order the
 *  Risk signals section lists them. No ranking — OpenCheck does not grade
 *  findings. */
export function riskBox(labels: readonly string[]): { count: string; detail: string } {
  const n = labels.length;
  if (n === 0) return { count: "No risk signals", detail: "in the sources that answered" };
  const count = n === 1 ? "1 risk signal" : `${n} risk signals`;
  if (n <= 2) return { count, detail: labels.join(" and ") };
  return { count, detail: `${labels.slice(0, 2).join(", ")} and ${n - 2} more` };
}

// ── The ownership diagram ────────────────────────────────────────────

export const BOX_HEIGHT = 64;
export const STEP_HEIGHT = 124;
const TOP_PAD = 14;

export interface PlacedNode extends DiagramNode {
  /** Centre and width, percent of the drawing's width. */
  x: number;
  w: number;
  /** Top edge, px. */
  y: number;
}

export interface PlacedEdge extends DiagramEdge {
  /** Percent across; px down. The line drops, crosses, then drops. */
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  mid: number;
  stroke: number;
  /** Where the share is written. */
  labelX: number;
  labelY: number;
}

/** Line width in px: 2 when no share is given, up to 10 for the whole. */
export function strokeFor(minimum: number | null): number {
  if (minimum === null || !Number.isFinite(minimum)) return 2;
  return Math.max(2, Math.min(10, Math.round(minimum / 10)));
}

/** Boxes by layer, owners above what they own; lines spread along the edge of
 *  a box so that two of them never share one path. */
export function layoutDiagram(diagram: AnswerDiagram): { nodes: PlacedNode[]; edges: PlacedEdge[]; height: number } {
  const deepest = Math.max(...diagram.nodes.map((n) => n.layer));
  const placed = new Map<string, PlacedNode>();
  // From the company upwards, each layer in the order of what it owns, so
  // that lines cross as little as they can.
  for (let layer = 0; layer <= deepest; layer += 1) {
    const row = diagram.nodes.filter((n) => n.layer === layer);
    // Each layer takes the width it has, so a long name is cut only where
    // three boxes share a phone's width.
    const w = row.length === 1 ? 64 : row.length === 2 ? 46 : 31;
    const pull = (n: DiagramNode) => {
      const xs = diagram.edges.filter((e) => e.owner === n.id).map((e) => placed.get(e.owned)?.x ?? 50);
      return xs.length > 0 ? xs.reduce((a, b) => a + b, 0) / xs.length : 50;
    };
    const ordered = row.map((n, i) => ({ n, i, at: pull(n) })).sort((a, b) => a.at - b.at || a.i - b.i);
    ordered.forEach(({ n }, i) => {
      placed.set(n.id, { ...n, w, x: (100 * (i + 0.5)) / ordered.length, y: TOP_PAD + (deepest - layer) * STEP_HEIGHT });
    });
  }
  const spread = (ids: string[], id: string) => (ids.indexOf(id) - (ids.length - 1) / 2) * Math.min(8, 21 / ids.length);
  const xOf = (id: string) => placed.get(id)?.x ?? 0;
  const edges: PlacedEdge[] = [];
  for (const e of diagram.edges) {
    const owner = placed.get(e.owner);
    const owned = placed.get(e.owned);
    if (!owner || !owned) continue;
    const out = diagram.edges.filter((o) => o.owner === e.owner).map((o) => o.owned).sort((a, b) => xOf(a) - xOf(b));
    const into = diagram.edges.filter((o) => o.owned === e.owned).map((o) => o.owner).sort((a, b) => xOf(a) - xOf(b));
    let x1 = owner.x + spread(out, e.owned);
    const x2 = owned.x + spread(into, e.owner);
    if (Math.abs(x1 - x2) < 1) x1 = x2;
    const y1 = owner.y + BOX_HEIGHT;
    const y2 = owned.y;
    const shared = out.length > 1;
    edges.push({
      ...e, x1, y1, x2, y2,
      mid: shared ? y1 + 16 : y2 - 20,
      stroke: strokeFor(e.minimum),
      labelX: shared ? x2 : x1,
      labelY: shared ? y2 - 20 : y1 + 20,
    });
  }
  return { nodes: [...placed.values()], edges, height: TOP_PAD * 2 + deepest * STEP_HEIGHT + BOX_HEIGHT };
}

/** The diagram in words, one line per holding, for a reader who does not see
 *  the drawing. */
export function diagramSentences(diagram: AnswerDiagram): string[] {
  const names = new Map(diagram.nodes.map((n) => [n.id, n.name]));
  // A name can end in a full stop of its own ("NESTLE UK LTD.").
  const end = (name = "") => (name.endsWith(".") ? name : `${name}.`);
  return diagram.edges.map((e) =>
    e.text
      ? `${names.get(e.owner)} holds ${e.text} of ${end(names.get(e.owned))}`
      : `${names.get(e.owner)} owns part or all of ${names.get(e.owned)}; the source gives no share.`,
  );
}
