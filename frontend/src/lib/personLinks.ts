import type { CrossSourceLink } from "./api";
import { bridgeKeyLabel, sourceLabel } from "./vocab";

/**
 * What a person check says about records that may describe one person.
 *
 * `cross_source_links` mixes two claims, and the panel used to word both as
 * "describe the same record — matched on shared identifier": two records that
 * give the same identifier, and two whose names merely agree. The second is
 * evidence to weigh, never an identity, so it gets its own heading and words.
 *
 * A link with a single record is left out. The reconciler emits one for a
 * Wikidata QID only Wikidata carries (the entity report's identifier table
 * wants it), but one record is not the same person as anything; the match row
 * carries the QID instead.
 */
export function personLinkSentences(links: CrossSourceLink[]): {
  same: string[];
  possible: string[];
} {
  const same: string[] = [];
  const possible: string[] = [];
  for (const link of links) {
    if (link.hits.length < 2) continue;
    const records = recordList(link);
    if (link.confidence === "strong" && link.key !== "name") {
      same.push(
        `${records} describe the same person: each gives the ${bridgeKeyLabel(link.key)} ${link.key_value}.`,
      );
    } else {
      possible.push(
        `${records} may describe the same person: the names agree, but no shared identifier confirms it.`,
      );
    }
  }
  return { same, possible };
}

/** "2 UK Companies House records", "OpenSanctions and Wikidata", or
 *  "OpenAleph (2 records) and Wikidata": each source once. */
function recordList(link: CrossSourceLink): string {
  const counts = new Map<string, number>();
  for (const h of link.hits) counts.set(h.source_id, (counts.get(h.source_id) ?? 0) + 1);
  const sources = [...counts];
  if (sources.length === 1) return `${sources[0][1]} ${sourceLabel(sources[0][0])} records`;
  const labels = sources.map(([id, n]) => sourceLabel(id) + (n > 1 ? ` (${n} records)` : ""));
  return `${labels.slice(0, -1).join(", ")} and ${labels[labels.length - 1]}`;
}
