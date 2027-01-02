/**
 * signalTally — how many signals a lookup found, counted one way everywhere.
 *
 * The mirror of `backend/opencheck/signal_tally.py`; both run the cases in
 * `signalTallyCases.json`, and `tests/test_signal_tally.py` parses the lead
 * codes below against `verdict.py`. Read the backend module's docstring for
 * the ticket that made it (one lookup, five different counts).
 *
 * The one rule, the verdict's:
 *
 * - **Risk findings**: distinct codes of `kind: "risk"` signals that are not
 *   name-only leads.
 * - **Name-only leads**: counted by **party** — one person against
 *   five records is one lead. Listed for review, never a finding.
 * - **Structural context**: distinct codes of `kind: "context"` signals.
 *
 * Every count of signals on the page reads `tallySignals`. Do not count
 * `risk_signals` any other way.
 */
import type { RiskSignal } from "./api";

/** Codes a name match can raise (`verdict._LEAD_CODES`). */
export const LEAD_CODES: readonly string[] = [
  "OFFSHORE_LEAKS",
  "SANCTIONED",
  "SANCTIONS_CONTROLLED",
  "SANCTIONS_LINKED",
  "EXPORT_CONTROLLED",
  "EXPORT_CONTROL_LINKED",
  "EXPORT_RISK",
  "DEBARMENT",
  "COUNTER_SANCTIONED",
  "RELATED_PEP",
  "RELATED_SANCTIONED",
  "RELATED_SANCTIONS_CONTROLLED",
  "RELATED_SANCTIONS_LINKED",
  "RELATED_DEBARMENT",
  "RELATED_EXPORT_CONTROLLED",
  "RELATED_EXPORT_CONTROL_LINKED",
  "RELATED_EXPORT_RISK",
  "RELATED_COUNTER_SANCTIONED",
];

/** `verdict.SUBJECT_PARTY`: the looked-up company, matched on its own name. */
const SUBJECT_PARTY = "subject";

type Evidence = Record<string, unknown>;

function evidenceOf(signal: RiskSignal): Evidence {
  return (signal.evidence ?? {}) as Evidence;
}

/** `verdict.is_name_only_lead`: a match where nothing but the name agrees,
 *  whatever its confidence — a lead to review, never a finding. */
export function isNameOnlyLead(signal: RiskSignal): boolean {
  if ((signal.kind ?? "risk") !== "risk" || !LEAD_CODES.includes(signal.code)) return false;
  const ev = evidenceOf(signal);
  if (ev.identifier_match) return false;
  if (ev.name_match_only) return true;
  // ICIJ's person matches carry the jurisdiction gate instead of the flag.
  if (signal.code === "OFFSHORE_LEAKS" && ev.kind === "person") {
    const gate = (ev.jurisdiction_gate ?? {}) as Evidence;
    return gate.status !== "corroborated";
  }
  return false;
}

/** `verdict.lead_party_keys`: which party each lead is about. Leads share a
 *  party when they share a statement of it or the upstream record they
 *  matched, unless that record matches two people. */
export function leadPartyKeys(signals: RiskSignal[]): string[] {
  const root = new Map<string, string>();
  const find = (x: string): string => {
    while ((root.get(x) ?? x) !== x) x = root.get(x)!;
    return x;
  };
  const firsts = signals.map((signal, i) => {
    const ev = evidenceOf(signal);
    if (ev.subject) return SUBJECT_PARTY;
    const many = Array.isArray(ev.subject_statement_ids) ? ev.subject_statement_ids : [];
    const keys = [ev.subject_statement_id, ...many].filter(Boolean).map((x) => `statement:${String(x)}`);
    if (keys.length === 0) keys.push(ev.search_name ? `name:${String(ev.search_name)}` : `#${i}`);
    if (ev.upstream_record_id && !ev.record_also_matches) keys.push(`record:${String(ev.upstream_record_id)}`);
    for (const k of keys.slice(1)) {
      const [from, to] = [find(k), find(keys[0])];
      if (from !== to) root.set(from, to);
    }
    return keys[0];
  });
  return firsts.map(find);
}

export interface SignalTally {
  /** Distinct risk-finding codes, in first-seen order. */
  riskCodes: string[];
  /** Distinct codes carrying at least one name-only lead. */
  leadCodes: string[];
  /** Distinct parties with a name-only lead, the company itself included. */
  leadParties: number;
  /** One of those parties is the looked-up company, on its own name. */
  leadSubject: boolean;
  /** Distinct structural-context codes. */
  contextCodes: string[];
}

export function tallySignals(signals: RiskSignal[] | null | undefined): SignalTally {
  const risk: string[] = [];
  const leads: string[] = [];
  const context: string[] = [];
  const leadSignals: RiskSignal[] = [];
  (signals ?? []).forEach((sig) => {
    if (!sig.code) return;
    if (sig.kind === "context") {
      if (!context.includes(sig.code)) context.push(sig.code);
    } else if (isNameOnlyLead(sig)) {
      if (!leads.includes(sig.code)) leads.push(sig.code);
      leadSignals.push(sig);
    } else if (!risk.includes(sig.code)) {
      risk.push(sig.code);
    }
  });
  const parties = new Set(leadPartyKeys(leadSignals));
  return {
    riskCodes: risk,
    leadCodes: leads,
    leadParties: parties.size,
    leadSubject: parties.has(SUBJECT_PARTY),
    contextCodes: context,
  };
}

/** The shape `signal_tally.SignalTally.as_dict` serialises — for the parity
 *  cases and for anything that compares with the backend's numbers. */
export function tallyAsDict(t: SignalTally) {
  return {
    risk: t.riskCodes.length,
    risk_codes: t.riskCodes,
    name_only_leads: t.leadParties,
    lead_subject: t.leadSubject,
    lead_codes: t.leadCodes,
    context: t.contextCodes.length,
    context_codes: t.contextCodes,
  };
}

/** "3 related parties with possible name-only matches" — the words the
 *  backend's `lead_phrase` uses. `parties` includes the company itself when
 *  `subject` is true. */
export function leadPhrase(parties: number, subject = false): string {
  const related = parties - (subject ? 1 : 0);
  if (subject && related === 0) return "a possible name-only match on the company itself";
  const noun = related === 1 ? "related party" : "related parties";
  if (subject) return `the company itself and ${related} ${noun} with possible name-only matches`;
  return related === 1
    ? `1 ${noun} with a possible name-only match`
    : `${related} ${noun} with possible name-only matches`;
}
