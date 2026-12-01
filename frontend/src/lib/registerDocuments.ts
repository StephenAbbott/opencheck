/**
 * Links to a register's own documents on a source card (the "Link to
 * registers' own documents on source cards" ticket, 1 Dec 2026).
 *
 * The backend builds the list (`backend/opencheck/sources/documents.py`) from
 * what each adapter already read: filed accounts, a gazette's act, a filing.
 * OpenCheck never fetches or stores the documents; it links the register's
 * own URL. The list rides on the hit, so a saved report shows the links of
 * the day of the run.
 *
 * `KIND_WORDS` mirrors the backend's and is parsed by
 * `backend/tests/test_register_documents.py` — change both together.
 */

import type { SourceHit } from "./api";
import { readableDate, readableDatesIn } from "./readableDate";

export type DocumentKind =
  | "accounts"
  | "annual_return"
  | "incorporation"
  | "articles"
  | "extract"
  | "gazette_notice"
  | "ownership_filing"
  | "filing";

export interface RegisterDocument {
  title: string;
  kind: DocumentKind;
  date?: string | null;
  url: string;
  access?: "open" | "login" | "paid";
  format?: string | null;
}

export const KIND_WORDS: Record<DocumentKind, string> = {
  accounts: "Accounts",
  annual_return: "Annual return",
  incorporation: "Incorporation",
  articles: "Articles",
  extract: "Register extract",
  gazette_notice: "Gazette notice",
  ownership_filing: "Ownership filing",
  filing: "Filing",
};

/** Said once under the list: what the links are and what they are not. */
export const DOCUMENTS_NOTE =
  "The register's own documents, linked where it publishes them. OpenCheck has not read them.";

/** How many lines show before the rest are behind a disclosure. */
export const DOCUMENTS_SHOWN = 3;

/** "12 Mar 2024" from an ISO day (the shared reader's form). */
export function documentDate(day: string | null | undefined): string | null {
  return readableDate(day) || null;
}

/** The documents on a hit, only those with an https URL. */
export function documentsOf(hit: Pick<SourceHit, "documents">): RegisterDocument[] {
  return (hit.documents ?? []).filter(
    (d): d is RegisterDocument => !!d && typeof d.url === "string" && d.url.startsWith("https://"),
  );
}

/** One line's text, before the link: "Accounts · 12 Mar 2024". */
export function documentMeta(doc: RegisterDocument): string {
  const kind = KIND_WORDS[doc.kind] ?? "Document";
  const date = documentDate(doc.date);
  return date ? `${kind} · ${date}` : kind;
}

/** The link's words, with the format where it is known: "Annual accounts 2025 (PDF)". */
export function documentLabel(doc: RegisterDocument): string {
  const fmt = doc.format ? ` (${doc.format.toUpperCase()})` : "";
  return `${readableDatesIn(doc.title)}${fmt}`;
}

/** Said when the source listed more than the card carries. */
export function documentsCutNote(hit: Pick<SourceHit, "documents" | "documents_total">): string | null {
  const shown = documentsOf(hit).length;
  const total = hit.documents_total ?? shown;
  if (total <= shown) return null;
  return `The ${shown} most recent of ${total} documents.`;
}
