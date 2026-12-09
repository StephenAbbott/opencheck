/**
 * The Dominican Republic DGCP card's words (dgcp_dominican source).
 *
 * `ACTION_WORDS` and `GROUNDS_WORDS` copy the backend's tables in
 * `opencheck/sources/dgcp_dominican.py`; `tests/test_dgcp_dominican.py`
 * parses this file and fails if they drift.
 */

export const ACTION_WORDS: Record<string, string> = {
  debarment: "debarred (inhabilitación)",
  suspension: "suspended",
  prohibition: "under the Art. 99 prohibitions regime",
  cancelled_at_request: "cancelled at the supplier's request",
  cancellation: "registration cancelled",
  breach: "action for breach of contract",
  duplicate: "duplicate registration cancelled",
  other: "registration taken out of use (reason not classified)",
};

export const GROUNDS_WORDS: Record<string, string> = {
  false_documents: "false or altered documents",
  breach: "breach of contract",
  withdrawal: "withdrawing without justification",
  other: "",
};

export interface DgcpAction {
  kind: string;
  recorded?: string | null;
  start?: string | null;
  until?: string | null;
  resolution?: string | null;
  grounds?: string | null;
  permanent?: boolean;
  current?: boolean;
}

/** One action in words, without dates: "debarred (inhabilitación), false
 * or altered documents, resolution DGCP44-2023-001234". */
export function actionWords(a: DgcpAction): string {
  const grounds = a.grounds ? GROUNDS_WORDS[a.grounds] ?? "" : "";
  return [
    ACTION_WORDS[a.kind] ?? ACTION_WORDS.other,
    grounds,
    a.permanent ? "permanent" : "",
    a.resolution ? `resolution ${a.resolution}` : "",
  ]
    .filter(Boolean)
    .join(", ");
}

/** "DOP 405,941,065" — whole pesos, as the authorities published them. */
export function dop(value: number | null | undefined): string {
  return `DOP ${Math.round(Number(value ?? 0)).toLocaleString("en-GB")}`;
}
