/**
 * The sections of the /api page an address can name (`/api#mcp`), and the
 * one a given fragment names.
 *
 * The page is a lazy chunk, so the browser's own fragment scroll runs before
 * React has drawn it: `/api#mcp` opened fresh landed at the top of the page,
 * some 7,000px above the MCP section (the homepage's "Connect over MCP" link,
 * 2 Dec 2026). The page scrolls itself once mounted, as /features does
 * (Phase 345). Only a known section id is honoured, so a stray or crafted
 * fragment does nothing.
 */
export const API_SECTION_IDS = [
  "rest",
  "reference",
  "quickstart",
  "sample-data",
  "limits",
  "mcp",
  "mcp-order",
  "gemini-enterprise",
] as const;

export type ApiSectionId = (typeof API_SECTION_IDS)[number];

export function apiSectionFromHash(hash: string): ApiSectionId | null {
  const raw = hash.startsWith("#") ? hash.slice(1) : hash;
  if (!raw) return null;
  let id: string;
  try {
    id = decodeURIComponent(raw);
  } catch {
    return null;
  }
  return (API_SECTION_IDS as readonly string[]).includes(id) ? (id as ApiSectionId) : null;
}
