/**
 * Sources a provider pays for (Step 6 of the "OpenCheck Out" ticket; the
 * backend is `opencheck/paid_sources.py`).
 *
 * Two states a source on a provider's own instance can be in that the open
 * sources never were:
 *
 *  - **on demand**: it applies to this company and was not asked, because
 *    each request to it costs the provider. Its card offers Fetch, which calls
 *    `/lookup-source` for that one source;
 *  - **pending**: it took an order (a UBO report, say) whose answer is not
 *    ready yet. Its card says so and asks `/lookup-source` again when the
 *    wait the source gave is over, up to `MAX_POLLS` times; then it offers
 *    Check again and stops asking on its own.
 *
 * On opencheck.world no source is either, so none of this is ever shown.
 */
import type { OnDemandSource } from "./api";

export type { OnDemandSource };

/** A source whose order is not ready: its own sentence, the wait it asked
 *  for, and how many times the page has asked since the run. */
export interface PendingSource {
  message: string;
  retryAfterS: number;
  polls: number;
}

/** How many times the page asks on its own before handing it to the reader. */
export const MAX_POLLS = 20;

const MIN_WAIT_S = 5;
const MAX_WAIT_S = 600;

/** Milliseconds until the next automatic ask, within five seconds and ten
 *  minutes whatever the source said. */
export function pollDelayMs(retryAfterS: number | null | undefined): number {
  const s = Number.isFinite(retryAfterS) ? Number(retryAfterS) : 60;
  return Math.min(MAX_WAIT_S, Math.max(MIN_WAIT_S, Math.round(s))) * 1000;
}

/** Whether the page should ask again by itself. */
export function shouldPoll(p: PendingSource): boolean {
  return p.polls < MAX_POLLS;
}

/** "about 45 seconds", "about 2 minutes", "about 1 hour". */
export function waitPhrase(seconds: number): string {
  const s = Math.max(0, Math.round(seconds));
  if (s < 90) return `about ${s} second${s === 1 ? "" : "s"}`;
  const m = Math.round(s / 60);
  if (m < 90) return `about ${m} minute${m === 1 ? "" : "s"}`;
  const h = Math.round(m / 60);
  return `about ${h} hour${h === 1 ? "" : "s"}`;
}

/** The line on an on-demand source's card. */
export function onDemandLine(name: string): string {
  return (
    `Not asked yet. This service fetches ${name} only when you ask, because ` +
    "each request to it is paid for. Nothing from it is in the report until you do."
  );
}

/** The line on a pending source's card. The source's own sentence comes
 *  first, then what the page will do about it. */
export function pendingLine(p: PendingSource): string {
  const own = p.message.trim().replace(/\.$/, "");
  const lead = own ? own.charAt(0).toUpperCase() + own.slice(1) + "." : "Ordered.";
  if (!shouldPoll(p)) {
    return `${lead} The page has stopped checking by itself; use Check again when you want to ask.`;
  }
  return `${lead} The page will check again in ${waitPhrase(pollDelayMs(p.retryAfterS) / 1000)}.`;
}

/** The on-demand list without `sourceId` — once fetched, it is a source like
 *  any other, with its own card. */
export function withoutSource(list: readonly OnDemandSource[], sourceId: string): OnDemandSource[] {
  return list.filter((s) => s.source_id !== sourceId);
}

/** The pending map with `sourceId` set to a fresh wait, counting one more poll. */
export function stillPending(
  prev: Record<string, PendingSource>,
  sourceId: string,
  message: string,
  retryAfterS: number | null | undefined,
): Record<string, PendingSource> {
  const polls = (prev[sourceId]?.polls ?? 0) + 1;
  return { ...prev, [sourceId]: { message, retryAfterS: retryAfterS ?? 60, polls } };
}

/** The pending map without `sourceId`. */
export function notPending(
  prev: Record<string, PendingSource>,
  sourceId: string,
): Record<string, PendingSource> {
  if (!(sourceId in prev)) return prev;
  const next = { ...prev };
  delete next[sourceId];
  return next;
}
