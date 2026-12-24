/**
 * One word per concept (Phase 124).
 *
 * The Phase 122 audit's finding was that a glossary pass would do more for
 * comprehension than any visual change, and the Phase 124 sweep found the
 * collisions were concrete rather than stylistic:
 *
 * - The same array was called **results** on one line of `SourceBucketCard` and
 *   **hits** 54 lines later; elsewhere the same thing is a *match*.
 * - **statements** meant BODS records in eleven places and narrative claims in
 *   three, and both render on the QuickCheck page at once.
 * - Four verbs for one action: *Search*, *Look up*, *Screen*, *Run background
 *   check* — one button even said "Look up" idle and "Searching…" pending.
 * - **`signpost · not in graph`** and **`context · not in graph`** are the same
 *   statement about the same kind of data, in two nouns, one of which leaks an
 *   internal field name and the other of which collides with `Chip`'s `context`
 *   tone.
 * - Raw `source_id` slugs reached users as prose — "companies_house and
 *   opensanctions describe the…" — although a display-name map already existed
 *   and was used correctly two files away.
 *
 * These live in `lib/` because the frontend suite is logic-only (no jsdom): a
 * term that is only a string literal inside JSX cannot be pinned, and unpinned
 * is how the four verbs happened. Adding a synonym to `BANNED_SYNONYMS` fails
 * the build until the caller is switched to the canonical term.
 *
 * Acronyms are the other half. `expandOnFirstUse` is deliberately *not* a
 * tooltip: the expansion goes in the sentence the first time a surface says the
 * word, because a reader who does not know what BODS is will not hover a word
 * they cannot read.
 */

import { readableDate } from "./readableDate";

// ---------------------------------------------------------------------------
// Canonical terms
// ---------------------------------------------------------------------------

/** What a source returned about the subject. Never "hit" — that is the field
 *  name (`bucket.hits`), not the word for a reader. */
export function resultCount(n: number): string {
  return `${n} result${n === 1 ? "" : "s"}`;
}

/** A BODS record. Always qualified, because the narrative panel calls its own
 *  claims "statements" too and the two render on one page. */
export function bodsRecordCount(n: number): string {
  return `${n} BODS record${n === 1 ? "" : "s"}`;
}

/**
 * What the diagram chip on a source row says, from the graph's own split.
 *
 * It said "**7 parties**", counted from `breakdown.entities` alone — so every
 * natural person the source disclosed was standing in the diagram and missing
 * from the number that described it. A reader who opened a UK Companies House
 * row saw seven in the label and eleven nodes on screen.
 *
 * Two decisions, both narrower than they look:
 *
 * - **"entities", not "parties".** A party is whatever the graph holds, and
 *   using it for a count that excludes half of them is the overclaim. BODS
 *   itself splits `entity` from `person`, and so does the label.
 * - **People are named when there are any.** Suppressing the clause at zero
 *   keeps the common case short, and "· 0 people" reads as a finding about
 *   disclosure rather than as an empty count.
 */
export function graphPartiesLabel(entities: number, persons = 0): string {
  const e = `${entities} ${entities === 1 ? "entity" : "entities"}`;
  if (persons <= 0) return e;
  return `${e} · ${persons} ${persons === 1 ? "person" : "people"}`;
}

/** The one verb for starting a check on a company. */
export const LOOKUP_VERB = "Search";

/** The one verb for starting a check on a person. Distinct from `LOOKUP_VERB`
 *  on purpose — it is a different action against a different index — but it is
 *  now the *only* word for it, replacing "Screen person" / "Run background
 *  check" / "Screening…". */
export const PERSON_VERB = "Run BackgroundCheck";

/** Data a source publishes that OpenCheck does not map into the BODS graph.
 *  Replaces both "signpost · not in graph" and "context · not in graph". */
export const NOT_IN_GRAPH = "published elsewhere · not in the graph";

/**
 * **Exact labels** that must not reappear, mapped to what to render instead.
 * Enforced by `scripts/lint-design-system.mjs` on the same ratchet as the token
 * and type-scale rules.
 *
 * These are phrases, not words, and that distinction was learned the hard way.
 * The first version banned single words — `screen`, `hit`, `stub` — and every
 * one of them turned out to have legitimate uses the moment a lint was pointed
 * at them: "an empty result here is not a clean screen", "a fast screen of the
 * subject", the SSE event literally named `"hit"`, and `Liveness = "stub"`.
 * Banning the word would have forced rewrites of correct English to satisfy a
 * rule aimed at something else.
 *
 * What actually regressed was a **label a reader sees**: a button that said
 * "Screen person" while another said "Run background check" for the same
 * action, and an empty state that said "No hits." forty lines from one that
 * said "3 results". So the rule bans those strings and leaves the language
 * alone.
 */
export const BANNED_SYNONYMS: Record<string, string> = {
  "No hits.": "No results.",
  "Screen person": PERSON_VERB,
  "Run background check": PERSON_VERB,
  "Look up": LOOKUP_VERB,
  "Looking up…": "Searching…",
  "signpost · not in graph": NOT_IN_GRAPH,
  "context · not in graph": NOT_IN_GRAPH,
  "frontier companies": "companies at the edge of the network so far",
  "node cap reached": "the size limit was reached",
  "person-capable source": "source that holds people",
  "GLEIF mapped": "Mapped by GLEIF",
};

// ---------------------------------------------------------------------------
// Declared lists that OpenCheck has not matched (EITI Company Assessment)
// ---------------------------------------------------------------------------

/**
 * The caption above EITI's declared-subsidiary list.
 *
 * **Visible, never a `title` attribute.** A list of 156 company names with no
 * caption reads as a list of companies OpenCheck has identified; it is a list of
 * strings a company typed into a form. The sentence has to be on the screen the
 * whole time the list is, which is why the markup test asserts it renders
 * whenever a row does.
 */
export const EITI_DECLARED_CAPTION =
  "Self-declared by the company in its EITI Company Assessment. Names only — " +
  "EITI publishes no identifier for these, so OpenCheck has not matched them " +
  "to companies.";

/**
 * Phase 180. A subsidiary network the backend chose to answer from its GLEIF
 * mirror (`snapshot_source: "mirror"`) rather than the live API. Nothing was
 * refused, so it is not a degradation and must not read as one — but the
 * reader is owed the date of the Golden Copy it came from. `snapshotDate` is
 * the mirror's `YYYY-MM-DD` watermark; without one the sentence still says
 * where the rows came from.
 */
export function mirrorCaption(snapshotDate: string | null | undefined): string {
  const dated = snapshotDate ? ` (GLEIF Golden Copy of ${readableDate(snapshotDate)})` : "";
  return `Read from OpenCheck's GLEIF mirror${dated} rather than the live API. Counts and children are as GLEIF published them at that date.`;
}

/**
 * Phase 188. How the corporate-PSC chain above a UK subject was found. With
 * `OPENCHECK_CH_GRAPH_FIRST` on, OpenCheck's local copy of the PSC register
 * proposes the chain in one index walk and then asks Companies House for
 * every company on it at once — so the records shown are the register's own,
 * as they always were, and only the serial hop-by-hop dependency is gone.
 *
 * The sentence says that, and it says how the proposal did: a company the
 * register's chain reached that the graph did not know is the graph running
 * behind the register, and the reader is owed it rather than a claim of
 * completeness. `missed` of zero is not a boast, so it goes unsaid — the
 * absence of the caveat is the good case.
 */
export function chainSourceCaption(chain: {
  source?: string;
  related?: number;
  missed?: number;
  snapshot_date?: string | null;
  stream_published_at?: string | null;
} | null | undefined): string | null {
  if (!chain || chain.source !== "graph") return null;
  const dated = chain.snapshot_date ? ` (snapshot of ${readableDate(chain.snapshot_date)}` : "";
  const streamed =
    dated && chain.stream_published_at
      ? `, stream to ${readableDate(chain.stream_published_at.slice(0, 10))} ${chain.stream_published_at.slice(11, 16)})`
      : dated
        ? ")"
        : "";
  const missed = chain.missed ?? 0;
  const caveat =
    missed > 0
      ? ` ${missed} compan${missed === 1 ? "y" : "ies"} in the chain ${
          missed === 1 ? "was" : "were"
        } not in the local copy yet and ${missed === 1 ? "was" : "were"} found live.`
      : "";
  return (
    `Chain found in OpenCheck's copy of the UK PSC register${dated}${streamed}, ` +
    `then every company on it read from Companies House.${caveat}`
  );
}

/** Why a name-only comparison is a comparison and not an identification. */
export const NAME_ONLY_COMPARISON =
  "Compared on name alone. A name that appears in both lists is not proof the " +
  "two records are the same company.";

/**
 * One list against another, in numbers — and in **both** directions.
 *
 * The direction of the difference is the whole finding and it is the easy thing
 * to hide: counting only from the EITI side produces "48 declared · 12 matched"
 * and leaves a reader to assume the other list is the complete one. It is not.
 * For Shell, MEIP lists 294 subsidiaries to EITI's 156 overlapping on 19 —
 * neither list contains the other, and a card that implied otherwise would
 * misrepresent both.
 */
export function crossListSummary(
  declared: number,
  label: string,
  overlap: number,
  eitiOnly: number,
): string {
  return (
    `${declared} declared to EITI · ${overlap} also appear in ${label} · ` +
    `${eitiOnly} declared to EITI only`
  );
}

/** The sentence that says which way the two lists differ, and why they do. */
export function crossListDirection(args: {
  declared: number;
  label: string;
  listed: number;
  overlap: number;
  onlyInList: number;
  eitiOnly: number;
  measures: string;
}): string {
  const { declared, label, listed, overlap, onlyInList, eitiOnly, measures } = args;
  const shape =
    onlyInList > 0 && eitiOnly > 0
      ? "neither list contains the other"
      : onlyInList > 0
        ? `every name EITI declares is also in ${label}, which holds ${onlyInList} more`
        : eitiOnly > 0
          ? `${label} holds nothing EITI does not also declare`
          : "the two lists agree";
  const counted =
    overlap > 0
      ? `${label} holds ${listed} for this company to EITI's ${declared}, overlapping on ${overlap} — ${shape}.`
      : `${label} holds ${listed} for this company and EITI declares ${declared}, with no name in both.`;
  return `${counted} They measure different things: ${measures}.`;
}

// ---------------------------------------------------------------------------
// Comparing names across sources
// ---------------------------------------------------------------------------

/**
 * The key two free-text company names are compared on.
 *
 * Case, punctuation and spacing are folded. **Legal-form suffixes are
 * deliberately not stripped**, although stripping them would match more rows:
 * the builder for this source found that suffix-stripping makes a group head
 * exactly equal to its own subsidiary (`Glencore` → GLENCORE AG) and to
 * unrelated companies (`Teck` → TECK GmbH). This comparison is shown to a
 * reader as a fact about two lists, so it takes the misses rather than the
 * false matches.
 */
export function compareKey(name: string): string {
  return (name ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

// ---------------------------------------------------------------------------
// Acronyms
// ---------------------------------------------------------------------------

export const ACRONYMS: Record<string, string> = {
  BODS: "Beneficial Ownership Data Standard",
  LEI: "Legal Entity Identifier",
  PEP: "politically exposed person",
  PSC: "person with significant control",
  UBO: "ultimate beneficial owner",
  FATF: "Financial Action Task Force",
  AMLA: "the EU Anti-Money Laundering Authority",
  GLEIF: "Global Legal Entity Identifier Foundation",
  OGL: "Open Government Licence",
  RA: "registration authority",
};

/**
 * `BODS` → `BODS (Beneficial Ownership Data Standard)` the first time a surface
 * uses it, and bare afterwards.
 *
 * `seen` is the caller's per-surface set, so "first use" means first on this
 * page rather than first in the session — a reader who lands directly on a
 * report has not read the homepage.
 */
export function expandOnFirstUse(term: string, seen: Set<string>): string {
  const expansion = ACRONYMS[term];
  if (!expansion || seen.has(term)) return term;
  seen.add(term);
  return `${term} (${expansion})`;
}

// ---------------------------------------------------------------------------
// Source names
// ---------------------------------------------------------------------------

/**
 * A source's display name, from the map the lookup response carries.
 *
 * Four call sites bypassed the map and rendered the raw slug — `via
 * companies_house`, `Source: opensanctions/Q123`, and worst,
 * `companies_house and opensanctions describe the…` as English prose. The
 * fallback prettifies rather than showing snake_case: an unmapped source is a
 * missing registry entry, not a reason to show a reader a variable name.
 */
/** Segments of a source id that are abbreviations, so they uppercase rather
 *  than title-case. An explicit set, not a length rule: "≤3 characters means an
 *  abbreviation" turns `brand_new_source` into "Brand NEW Source". */
const ID_ABBREVIATIONS = new Set([
  "eu", "uk", "us", "ted", "cvr", "kvk", "cro", "ur", "jar", "rpo", "rpvs",
  "bce", "krs", "cac", "acra", "inpi", "sec", "bods", "gleif", "lei", "psc",
  "esg", "gem", "icij", "amla", "fatf", "oc", "ftm", "rdf", "api",
]);

/**
 * The registry's own names, published once so a component that has a source id
 * but no map still says the source's name.
 *
 * The map arrives on `/sources` and was threaded down as a `sourceNames` prop.
 * Threading is fine where it reaches; the problem is where it does not. A risk
 * chip's expanded evidence read "Source: Opensanctions", the ESG cards and the
 * source legend the same way — the registry calls it **OpenSanctions**, and
 * `everypolitician` prettifies to "Everypolitician", `climatetrace` to
 * "Climatetrace" against a registry name of "Global Energy Monitor / Climate
 * TRACE". The prettifier is a fallback for a source the registry does not
 * know, and using it for one the registry *does* know invents a brand name —
 * the defect `sourceList` had with "Openfigi".
 *
 * Module-scoped for the same reason the "as filed" toggle is: it is one fact
 * about the deployment, not per-component state, and every card must agree.
 * An explicit prop still wins, so nothing that already threads the map
 * changes behaviour.
 */
let REGISTRY_NAMES: Record<string, string> = {};

/** Publish the registry's names. Called once when `/sources` resolves. */
export function setSourceNames(names: Record<string, string>): void {
  REGISTRY_NAMES = { ...names };
}

/** The names currently published — for tests and for callers that need the
 *  whole map rather than one label. */
export function getSourceNames(): Record<string, string> {
  return REGISTRY_NAMES;
}

/**
 * Names for source ids that reach the page but are not registered adapters,
 * so `/sources` cannot name them. `opencheck` is the id a degradation carries
 * when the limit is OpenCheck's own (Phase 279); it prettified to
 * "Opencheck" (Phase 332). Every entry must match `_UNREGISTERED_NAMES` in
 * `backend/opencheck/sources/__init__.py` — `test_phase332_degraded_names.py`
 * parses this table. `icij` is deliberately not here yet: the risk chips say
 * "From ICIJ", and renaming that is its own decision.
 */
export const UNREGISTERED_NAMES: Record<string, string> = {
  opencheck: "OpenCheck",
};

export function sourceLabel(sourceId: string, names?: Record<string, string>): string {
  const mapped = names?.[sourceId] ?? REGISTRY_NAMES[sourceId] ?? UNREGISTERED_NAMES[sourceId];
  if (mapped) return mapped;
  return sourceId
    .split(/[_-]/)
    .filter(Boolean)
    .map((w) =>
      ID_ABBREVIATIONS.has(w.toLowerCase()) ? w.toUpperCase() : w[0].toUpperCase() + w.slice(1)
    )
    .join(" ");
}

/** "Companies House, OpenSanctions and Wikidata" — an English list, never a
 *  `.join(" and ")` over raw slugs. */
export function sourceList(ids: string[], names?: Record<string, string>): string {
  const labels = [...new Set(ids)].map((id) => sourceLabel(id, names));
  if (labels.length === 0) return "";
  if (labels.length === 1) return labels[0];
  return `${labels.slice(0, -1).join(", ")} and ${labels[labels.length - 1]}`;
}

/** Human-readable label for each key the reconciler links records on. */
const BRIDGE_KEY_LABELS: Record<string, string> = {
  lei: "Legal Entity Identifier (LEI)",
  wikidata_qid: "Wikidata QID",
  gb_coh: "Companies House number",
  opensanctions_id: "OpenSanctions ID",
  name: "Name match",
};

export function bridgeKeyLabel(key: string): string {
  return BRIDGE_KEY_LABELS[key] ?? key.replace(/_/g, " ");
}

// ---------------------------------------------------------------------------
// OpenAleph topics
// ---------------------------------------------------------------------------

/**
 * FollowTheMoney topic slugs, in English.
 *
 * OpenAleph topic ids reached the archive-matches list verbatim — a reader saw
 * `corp.disqual`, `poi`, `crime.fin`. These are FollowTheMoney topic slugs; the
 * mapping is upstream's own vocabulary, so it is a translation and not an
 * inference. An unmapped id is prettified rather than hidden: the fact that a
 * collection was tagged is still information.
 *
 * **The backend owns this list.** `opencheck/topics.py` carries the same map
 * for the two strings built server-side — the OpenSanctions summary line and
 * its finding sentence — and `tests/test_topic_labels.py` fails the build when
 * the two disagree or when either drops a topic OpenSanctions publishes. Two
 * hand-kept copies of one vocabulary is how `export_control` and
 * `asset__frozen` sat here for three phases: neither is a FollowTheMoney slug
 * (they are `export.control` and `asset.frozen`), so the two topics this map
 * existed to translate fell through to the prettifier.
 */
export const OPENALEPH_TOPIC: Record<string, string> = {
  // Sanctions and adjacent designations.
  sanction: "sanctions listing",
  "sanction.linked": "linked to a sanctions listing",
  "sanction.control": "owned or controlled by a sanctioned party",
  "sanction.counter": "counter-sanctions listing",
  // Export controls and trade restrictions.
  "export.control": "export control listing",
  "export.control.control": "owned or controlled by an export-controlled party",
  "export.control.linked": "linked to an export control listing",
  "export.risk": "trade risk",
  // Investment restrictions.
  "invest.ban": "investment ban",
  "invest.risk": "investment risk",
  // Exclusion lists of every kind, not only public contracts, and corporate disqualification.
  debarment: "exclusion or debarment listing",
  "corp.disqual": "disqualified",
  "corp.clone": "clone of a real firm",
  // Political exposure.
  "role.pep": "politically exposed person",
  "role.rca": "relative or close associate",
  "role.oligarch": "oligarch",
  // Criminality — the category the record was filed under, so bare nouns.
  crime: "crime",
  "crime.boss": "organised crime",
  "crime.fin": "financial crime",
  "crime.fraud": "fraud",
  "crime.terror": "terrorism",
  "crime.theft": "theft",
  "crime.traffick": "trafficking",
  "crime.war": "war crimes",
  wanted: "wanted by law enforcement",
  // Maritime risk.
  "mare.shadow": "shadow-fleet vessel",
  "mare.detained": "detained vessel",
  // Regulatory action and residual watchlisting.
  "reg.action": "regulatory action",
  "reg.warn": "regulatory warning",
  poi: "person of interest",
  "geo.risk": "high-risk area",
  // Beyond OpenSanctions' target topics: the rest of FtM's topic list.
  "asset.frozen": "frozen asset",
  "role.diplo": "diplomatic service",
  "role.judge": "judiciary",
  // Corporate form and listing. The register's own words for what the record is.
  "corp.offshore": "offshore company",
  "corp.public": "public listed company",
  "corp.shell": "shell company",
  // Further crime categories, bare nouns like the ones above.
  "crime.cyber": "cybercrime",
  "crime.env": "environmental violations",
  "crime.traffick.drug": "drug trafficking",
  "crime.traffick.human": "human trafficking",
  "forced.labor": "forced labour",
  // Financial services. "fin.adivsor" is spelled as upstream publishes it.
  fin: "financial services",
  "fin.adivsor": "financial advisor",
  "fin.bank": "bank",
  "fin.fund": "fund",
  // Government and the state.
  gov: "government",
  "gov.admin": "civil service",
  "gov.executive": "executive branch of government",
  "gov.financial": "central banking and financial integrity",
  "gov.head": "head of government or state",
  "gov.igo": "intergovernmental organisation",
  "gov.judicial": "judicial branch of government",
  "gov.legislative": "legislative branch of government",
  "gov.muni": "municipal government",
  "gov.national": "national government",
  "gov.religion": "religious leadership",
  "gov.security": "security services",
  "gov.soe": "state-owned enterprise",
  "gov.state": "state government",
  mil: "military",
  // Maritime activity.
  "mare.sts": "ship-to-ship transfer",
  // Political and civil-society organisations.
  "pol.party": "political party",
  "pol.union": "union",
  rel: "religion",
  // Occupations and roles. A PEP's level keeps the full phrase.
  "role.acct": "accountant",
  "role.act": "activist",
  "role.civil": "civil servant",
  "role.journo": "journalist",
  "role.lawyer": "lawyer",
  "role.lobby": "lobbyist",
  "role.pep.frmr": "former politically exposed person",
  "role.pep.intl": "international politically exposed person",
  "role.pep.natl": "national politically exposed person",
  "role.pol": "politician",
  "role.spy": "spy",
};

export function topicLabel(topic: string): string {
  return OPENALEPH_TOPIC[topic] ?? topic.replace(/[._]/g, " ");
}

/** The topics on one match, as readable text. */
export function topicList(topics: string[]): string {
  return [...new Set(topics.map(topicLabel))].join(", ");
}
