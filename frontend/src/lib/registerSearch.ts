/**
 * Companies with no LEI, found by name on the national registers (the "Find
 * companies with no LEI by name" ticket, step 2).
 *
 * The picker asks GLEIF and `/search/registers/stream` together. GLEIF's
 * results stay first; register rows that carry no LEI go in their own section
 * underneath, headed `REGISTER_SECTION_HEADING` (Stephen, 1 Dec 2026). A row
 * opens the register-anchored report at `?scheme=&id=`.
 *
 * Pure apart from `streamRegisterSearch`, so the wording and the ordering can
 * be pinned in the logic-only suite.
 */
import { registerSubjectRef } from "./registerSubject";

export interface RegisterRow {
  name: string;
  register: { scheme: string; id: string; source_id: string; register_name: string };
  status: string | null;
  status_rank: number;
  jurisdiction: string | null;
  match: string;
  match_rank: number;
  summary: string;
  lei: string | null;
  lei_source?: string | null;
  lei_candidates?: string[];
  lei_registration_status?: string;
  matched_former_name?: string;
}

export interface RegisterSearchState {
  query: string;
  /** Every row so far, ordered as the backend orders its whole answer. */
  rows: RegisterRow[];
  /** Sources asked, and how many have answered. */
  asked: number;
  answered: number;
  /** Names of the registers that ran out of time or failed. */
  unanswered: string[];
  /** False when the LEI bridge was not read: "no LEI" was then not checked. */
  leiChecked: boolean;
  done: boolean;
  /** The stream itself failed; rows already shown stay. */
  failed: boolean;
}

export const REGISTER_SECTION_HEADING = "On national registers (no LEI)";

/** How many rows show before "Show all". */
export const REGISTER_ROWS_SHOWN = 10;

export function emptyRegisterSearch(query: string): RegisterSearchState {
  return { query, rows: [], asked: 0, answered: 0, unanswered: [], leiChecked: true, done: false, failed: false };
}

/** Add one source's rows, keeping the backend's order: match tier, then
 *  register status, then a row with an LEI before one without, then arrival.
 *  A copy of `order_rows` / `ROW_ORDER_FIELDS` in
 *  `backend/opencheck/register_search.py`: `test_register_row_order.py`
 *  parses this comparator, and both sides run `registerRowOrderCases.json`,
 *  so change the two together. */
export function mergeRegisterRows(prev: RegisterRow[], incoming: RegisterRow[]): RegisterRow[] {
  const seen = new Set(prev.map(rowKey));
  const all = [...prev, ...incoming.filter((r) => !seen.has(rowKey(r)))];
  const order = new Map(all.map((r, i) => [r, i]));
  return all.sort(
    (a, b) =>
      a.match_rank - b.match_rank ||
      a.status_rank - b.status_rank ||
      (a.lei ? 0 : 1) - (b.lei ? 0 : 1) ||
      (order.get(a) ?? 0) - (order.get(b) ?? 0),
  );
}

function rowKey(r: RegisterRow): string {
  return `${r.register.scheme}:${r.register.id}`;
}

/** The rows for the no-LEI section: no LEI of their own and none the bridge
 *  found. A row with an LEI is GLEIF's to show; one whose number several LEIs
 *  name is left out rather than offered as a company with none. A jurisdiction
 *  filter on the GLEIF search narrows these too. */
export function noLeiRows(rows: RegisterRow[], jurisdiction?: string | null): RegisterRow[] {
  const j = (jurisdiction ?? "").trim().toUpperCase();
  return rows.filter(
    (r) =>
      !r.lei &&
      !(r.lei_candidates && r.lei_candidates.length) &&
      (!j || (r.jurisdiction ?? "").toUpperCase() === j || (r.jurisdiction ?? "").toUpperCase().startsWith(`${j}-`)),
  );
}

/** "No LEI · Companies House GB-COH OC346224 · active". When the LEI bridge
 *  was not read the row says the LEI was not checked, never "no LEI". */
export function registerRowLine(row: RegisterRow, leiChecked: boolean): string {
  const parts = [
    leiChecked ? "No LEI" : "LEI not checked",
    `${row.register.register_name} ${row.register.scheme} ${row.register.id}`,
  ];
  if (row.status) parts.push(row.status);
  return parts.join(" · ");
}

/** The subject reference a row opens. */
export function registerRowSubject(row: RegisterRow): string {
  return registerSubjectRef(row.register.scheme, row.register.id);
}

/** The line under the section while registers are still answering, or once
 *  they have and some did not. Null when there is nothing to say. */
export function registerProgressLine(s: RegisterSearchState): string | null {
  if (s.failed) return "The register search stopped before every register answered.";
  if (!s.done) {
    return s.asked
      ? `Asking ${s.asked} national register${s.asked === 1 ? "" : "s"}… ${s.answered} answered.`
      : "Asking the national registers…";
  }
  return null;
}

/** Said when the search is over and no row has no LEI. "Not found" covers
 *  only the registers that answered. */
export function noRegisterRowsLine(query: string, someUnanswered = false): string {
  const where = someUnanswered ? "registers that answered" : "national registers OpenCheck searches";
  return `No company without an LEI named “${query}” on the ${where}.`;
}

/** Names the registers that did not answer, once the search is over, so that
 *  a missing company is not read as one that does not exist. */
export function unansweredLine(s: RegisterSearchState): string | null {
  if (!s.done || s.unanswered.length === 0) return null;
  const names = [...s.unanswered].sort((a, b) => a.localeCompare(b));
  const last = names.pop() as string;
  const list = names.length ? `${names.join(", ")} and ${last}` : last;
  return `No answer from ${list}. A company registered there may be missing from this list.`;
}

/** Open `/search/registers/stream` and fold its events into state. Returns a
 *  function that closes the stream. */
export function streamRegisterSearch(
  baseUrl: string,
  query: string,
  onState: (s: RegisterSearchState) => void,
): () => void {
  let state = emptyRegisterSearch(query);
  const names = new Map<string, string>();
  const es = new EventSource(`${baseUrl}/search/registers/stream?${new URLSearchParams({ q: query })}`);
  const emit = (next: RegisterSearchState) => {
    state = next;
    onState(next);
  };
  es.addEventListener("started", (e) => {
    const data = JSON.parse((e as MessageEvent).data) as { sources?: { source_id: string; source_name: string }[] };
    for (const s of data.sources ?? []) names.set(s.source_id, s.source_name);
    emit({ ...state, asked: data.sources?.length ?? 0 });
  });
  es.addEventListener("rows", (e) => {
    const data = JSON.parse((e as MessageEvent).data) as {
      source_id: string;
      outcome: string;
      rows: RegisterRow[];
      lei_checked: boolean;
    };
    const ok = data.outcome === "answered";
    emit({
      ...state,
      rows: mergeRegisterRows(state.rows, data.rows ?? []),
      answered: state.answered + (ok ? 1 : 0),
      unanswered: ok ? state.unanswered : [...state.unanswered, names.get(data.source_id) ?? data.source_id],
      leiChecked: data.lei_checked,
    });
  });
  es.addEventListener("done", (e) => {
    const data = JSON.parse((e as MessageEvent).data) as { lei_checked: boolean };
    emit({ ...state, leiChecked: data.lei_checked, done: true });
    es.close();
  });
  es.onerror = () => {
    if (!state.done) emit({ ...state, failed: true, done: true });
    es.close();
  };
  return () => es.close();
}
