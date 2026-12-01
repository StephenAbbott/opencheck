/**
 * A company with no LEI, checked by its register number (the "Find companies
 * with no LEI by name" ticket, step 3).
 *
 * The backend has run register-anchored checks since Phase 290
 * (`/lookup-register-stream?scheme=&id=`); this is the page's side. The run's
 * subject reference is `SCHEME:id` (`GB-COH:OC346224`) — the backend's own
 * replay key — and the page carries it where an LEI run carries the LEI, so
 * every panel, export and save names the subject one way. Anything that must
 * tell the two apart asks here, never by testing the string's length.
 *
 * Stephen's decision (1 Dec 2026): such a report offers QuickCheck,
 * BackgroundCheck, FullCheck, the PDF/Markdown/BODS exports and saved
 * reports. The watchlist, the share card and the AI summary are keyed on an
 * LEI and are not offered, and the page says so in one sentence.
 */
import type { CheckMode } from "./checkMode";

export interface RegisterSubject {
  scheme: string;
  id: string;
}

/** `SCHEME:id` — the subject reference the backend keys the run on. */
export function registerSubjectRef(scheme: string, id: string): string {
  return `${scheme.trim().toUpperCase()}:${id.trim()}`;
}

/** The scheme and number of a register subject reference, or null for an LEI. */
export function parseRegisterSubject(ref: string | null | undefined): RegisterSubject | null {
  if (!ref) return null;
  const at = ref.indexOf(":");
  if (at <= 0) return null;
  const scheme = ref.slice(0, at).trim();
  const id = ref.slice(at + 1).trim();
  if (!/^[A-Z][A-Z0-9_]*(?:-[A-Z0-9_]+)*$/.test(scheme) || !id) return null;
  return { scheme, id };
}

export function isRegisterSubject(ref: string | null | undefined): boolean {
  return parseRegisterSubject(ref) !== null;
}

/** The query parameters that name the subject: `lei`, or `scheme` + `id`. */
export function subjectParams(ref: string): Record<string, string> {
  const reg = parseRegisterSubject(ref);
  return reg ? { scheme: reg.scheme, id: reg.id } : { lei: ref };
}

/** How the number reads on the page: "GB-COH OC346224". */
export function registerSubjectLabel(s: RegisterSubject): string {
  return `${s.scheme} ${s.id}`;
}

/** The modes a report of a company with no LEI offers. Subsidiaries, History
 *  and Climate & ESG read lists keyed on an LEI. */
export const REGISTER_MODES: readonly CheckMode[] = ["quick", "full", "background"];

export function modeForRegisterSubject(mode: CheckMode): boolean {
  return REGISTER_MODES.includes(mode);
}

/** The one sentence that says what this report leaves out, and why. */
export const NO_LEI_SENTENCE =
  "This company has no LEI, so OpenCheck checked it by its register number. The watchlist, the share card and the AI summary need an LEI, so they are not offered here.";

/** In place of a tab a register-anchored report does not offer. */
export function notForRegisterSubject(label: string): string {
  return `${label} reads lists keyed on an LEI, and this company has none, so it is not offered for a check by register number.`;
}

/** The subject reference of a saved report: its LEI, or `SCHEME:id`. */
export function savedSubjectRef(meta: {
  lei: string | null;
  scheme?: string | null;
  id?: string | null;
}): string {
  if (meta.lei) return meta.lei;
  return meta.scheme && meta.id ? registerSubjectRef(meta.scheme, meta.id) : "";
}

/** A subject reference as typed or linked: a register reference keeps its
 *  number's case; an LEI is upper-cased. */
export function normaliseSubjectRef(raw: string): string {
  const at = raw.indexOf(":");
  if (at > 0) {
    const ref = registerSubjectRef(raw.slice(0, at), raw.slice(at + 1));
    if (parseRegisterSubject(ref)) return ref;
  }
  return raw.trim().toUpperCase();
}

/** The subject an address names: `?lei=`, or `?scheme=` + `?id=`. */
export function subjectFromSearch(search: string): string | null {
  const params = new URLSearchParams(search);
  const lei = (params.get("lei") ?? "").trim().toUpperCase();
  if (lei) return lei;
  const scheme = (params.get("scheme") ?? "").trim();
  const id = (params.get("id") ?? "").trim();
  if (!scheme || !id) return null;
  const ref = registerSubjectRef(scheme, id);
  return parseRegisterSubject(ref) ? ref : null;
}

/** Write the subject into an address, removing the other form. */
export function setSubjectParams(url: URL, ref: string): void {
  const reg = parseRegisterSubject(ref);
  if (reg) {
    url.searchParams.delete("lei");
    url.searchParams.set("scheme", reg.scheme);
    url.searchParams.set("id", reg.id);
  } else {
    url.searchParams.delete("scheme");
    url.searchParams.delete("id");
    url.searchParams.set("lei", ref);
  }
}

/** Countries on the National ID tab whose number cannot be checked on its
 *  register directly: Canada's federal register is not the only one (no
 *  `REG-CA` hop), and KvK's open data names no company, so a report anchored
 *  on it would carry no name. `test_register_reports.py` checks every other
 *  country resolves. */
export const NO_REGISTER_CHECK: ReadonlySet<string> = new Set(["CA", "NL"]);

/** The subject reference for "check this number on its register", or null.
 *  `REG-<country>` names the country's one register; the backend answers with
 *  that register's own scheme. */
export function registerCheckRef(country: string, number: string): string | null {
  const c = country.trim().toUpperCase();
  if (!c || NO_REGISTER_CHECK.has(c) || !number.trim()) return null;
  return registerSubjectRef(`REG-${c}`, number);
}
