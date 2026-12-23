/**
 * What the Risk signals section says while a run is still looking.
 *
 * A lookup sends `signals_found` each time a source or a screen of the
 * connected people and companies adds something, and `risk_signals`, with the
 * verdict, once everything is in. Until then a list of signals, or an empty
 * one, is not an answer, and this line says so beside it.
 */
import { sourceLabel } from "./vocab";

/** A related-party screen that has not finished: counts only, never a name. */
export interface PendingScreen {
  check: string;
  source_ids: string[];
  /** Connected people and companies it is reading; 0 when not known. */
  names: number;
}

/** The database's own name; ICIJ is the publisher, not a source card. */
function label(id: string, names: Record<string, string>): string {
  return id === "icij" ? "Offshore Leaks" : sourceLabel(id, names);
}

function list(items: string[]): string {
  if (items.length < 2) return items.join("");
  return `${items.slice(0, -1).join(", ")} and ${items[items.length - 1]}`;
}

export function screeningNote({
  complete,
  streaming,
  pending,
  found,
  sourceNames = {},
}: {
  /** The run's `risk_signals` event has arrived. */
  complete: boolean;
  streaming: boolean;
  pending: readonly PendingScreen[];
  /** Whether any signal is on screen. */
  found: boolean;
  sourceNames?: Record<string, string>;
}): string | null {
  if (complete) return null;
  // The connection dropped: what is here is real, and it is not all of it.
  if (!streaming) return "The check stopped before the screening ended, so there may be more to find.";
  if (pending.length === 0) {
    return found ? "The sources are still answering, so there may be more to find." : null;
  }
  // Each screen reads its own number of parties, so a count is given only
  // when it is one screen's.
  const n = pending.length === 1 ? pending[0].names : 0;
  const who = n === 1 ? "1 connected person or company" : `${n > 0 ? `${n} ` : ""}connected people and companies`;
  const against = list(pending.flatMap((p) => p.source_ids).map((id) => label(id, sourceNames)));
  return `Still screening ${who} against ${against}.`;
}
