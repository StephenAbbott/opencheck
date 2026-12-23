/**
 * The rows behind a sanctions-ownership chip (Phase 342).
 *
 * `SANCTIONS_OWNERSHIP_TEST` (risk) and `SANCTIONS_OWNERSHIP_TEST_POSSIBLE`
 * (context) carry the whole computation in `evidence.regimes`: one entry per
 * regime (OFAC, EU, UK, Canada), each with one row per source that has a designated
 * holder. This turns them into table rows, side by side, never summed across
 * sources — the backend (`opencheck/sanctions_ownership.py`) does the
 * arithmetic and this file only reads it. Pure, so the shape is pinned by
 * the logic-only suite.
 */

import type { RiskSignal } from "./api";

export const SANCTIONS_OWNERSHIP_CODES = new Set([
  "SANCTIONS_OWNERSHIP_TEST",
  "SANCTIONS_OWNERSHIP_TEST_POSSIBLE",
]);

/** Mirrors `RESULT_WORDS` in `backend/opencheck/sanctions_ownership.py`. */
export const RESULT_WORDS: Record<string, string> = {
  meets: "Meets the ownership test",
  may_meet: "May meet the ownership test",
  not_met: "Does not meet the ownership test",
  no_designated_holder: "No party designated under this regime holds shares",
};

/** For a row that rests on the EU's or the UK's control test. */
const CONTROL_WORDS = "May meet the control test";

export interface SanctionsOwnershipRow {
  key: string;
  regime: string;
  rule: string;
  result: string;
  resultWords: string;
  /** The result rests on votes or board power, read as a sign of control. */
  control: boolean;
  ifConfirmed: boolean;
  holding: string;
  holders: string;
  source: string;
}

type Obj = Record<string, unknown>;
const obj = (v: unknown): Obj => (v && typeof v === "object" ? (v as Obj) : {});
const str = (v: unknown): string => (typeof v === "string" ? v : "");
const arr = (v: unknown): unknown[] => (Array.isArray(v) ? v : []);

function holderWords(h: Obj): string {
  const name = str(h.name);
  const stake = str(h.stake);
  if (h.designated === true) return `${name} ${stake}`.trim();
  const by = arr(h.held_by)
    .map((b) => `${str(obj(b).name)} ${str(obj(b).stake)}`.trim())
    .filter(Boolean)
    .join(", ");
  return `${name} ${stake} (caught company${by ? `: held by ${by}` : ""})`.trim();
}

/** The run's sanctions-ownership signal, if any. */
export function sanctionsOwnershipSignal(signals: RiskSignal[] | undefined): RiskSignal | null {
  return (signals ?? []).find((s) => SANCTIONS_OWNERSHIP_CODES.has(s.code)) ?? null;
}

/** Rows for the table; `[]` for any other signal. */
export function sanctionsOwnershipRows(signal: RiskSignal | null): SanctionsOwnershipRow[] {
  if (!signal || !SANCTIONS_OWNERSHIP_CODES.has(signal.code)) return [];
  const rows: SanctionsOwnershipRow[] = [];
  for (const raw of arr(obj(signal.evidence).regimes)) {
    const r = obj(raw);
    const regime = str(r.label) || str(r.regime);
    const rule = str(r.rule);
    const sources = arr(r.sources);
    if (sources.length === 0) {
      const result = "no_designated_holder";
      rows.push({
        key: `${regime}:none`, regime, rule, result, resultWords: RESULT_WORDS[result],
        control: false,
        ifConfirmed: false, holding: "", holders: "", source: "",
      });
      continue;
    }
    sources.forEach((s, i) => {
      const row = obj(s);
      const result = str(row.result);
      rows.push({
        key: `${regime}:${str(row.source_id)}:${i}`,
        regime,
        rule,
        result,
        resultWords: row.test === "control" ? CONTROL_WORDS : (RESULT_WORDS[result] ?? result),
        control: row.test === "control",
        ifConfirmed: row.if_confirmed === true,
        holding: str(obj(row.figure).text),
        holders: arr(row.holders).map((h) => holderWords(obj(h))).join("; "),
        source: str(row.source),
      });
    });
  }
  return rows;
}

/**
 * The rows a reader needs, and the sources that add nothing to them. A source
 * that names the same sanctioned holders and states no share for any regime
 * can only ever say "may meet"; beside another source's figures its rows
 * doubled the table, so it is said once, in a sentence.
 */
export function splitUnsized(rows: SanctionsOwnershipRow[]): {
  rows: SanctionsOwnershipRow[];
  unsized: string[];
} {
  const sources = [...new Set(rows.map((r) => r.source).filter(Boolean))];
  const unsized = sources.filter((s) =>
    rows.every((r) => r.source !== s || (r.result === "may_meet" && r.holding === "share not stated")),
  );
  if (unsized.length === 0 || unsized.length === sources.length) return { rows, unsized: [] };
  const kept = rows.filter((r) => !unsized.includes(r.source));
  // Never at the cost of a regime's only row.
  const regimes = (list: SanctionsOwnershipRow[]) => new Set(list.map((r) => r.regime)).size;
  return regimes(kept) === regimes(rows) ? { rows: kept, unsized } : { rows, unsized: [] };
}

/** The result in a word or two, for a table cell under a "Result" heading. */
export const RESULT_SHORT: Record<string, string> = {
  meets: "Meets",
  may_meet: "May meet",
  not_met: "Does not meet",
  no_designated_holder: "No designated holder",
};

export interface SanctionsOwnershipText {
  /** The result: the summary's first sentence. */
  headline: string;
  /** The rest of the summary, then how the test is computed. */
  method: string[];
  /** What the test leaves out. */
  limits: string;
}

/** The signal's text in three parts, so the result reads first and the method
 *  and limits sit behind their own headings. Every word is kept. */
export function sanctionsOwnershipText(signal: RiskSignal | null): SanctionsOwnershipText | null {
  if (!signal || !SANCTIONS_OWNERSHIP_CODES.has(signal.code)) return null;
  const e = obj(signal.evidence);
  const at = signal.summary.indexOf(". ");
  const headline = at < 0 ? signal.summary : signal.summary.slice(0, at + 1);
  const rest = at < 0 ? "" : signal.summary.slice(at + 2);
  return { headline, method: [rest, str(e.description)].filter(Boolean), limits: str(e.not_computed) };
}

/** One line for the FullCheck integrated-ownership band: each regime's
 *  result, side by side. Empty when the run has no such signal. */
export function sanctionsOwnershipBandNote(signals: RiskSignal[] | undefined): string {
  const sig = sanctionsOwnershipSignal(signals);
  if (!sig) return "";
  const parts = arr(obj(sig.evidence).regimes).map((raw) => {
    const r = obj(raw);
    const result = str(r.result);
    const words: Record<string, string> = {
      meets: "meets",
      may_meet: "may meet",
      not_met: "not met",
      no_designated_holder: "no designated holder",
    };
    const confirmed = r.if_confirmed === true && result !== "meets" ? " (would meet if a name-only match were confirmed)" : "";
    const control = obj(arr(r.sources)[0]).test === "control" ? " through control" : "";
    return `${str(r.label) || str(r.regime)}: ${words[result] ?? result}${control}${confirmed}`;
  });
  return (
    `Sanctions ownership test, computed separately — ${parts.join("; ")}. ` +
    "Not the figures above: the test counts a company caught by the rule at its whole holding, " +
    "not multiplied. Voting rights and board power are read for the EU, the UK and Canada, not for OFAC; " +
    "see Risk signals for the regimes, rules and holders."
  );
}
