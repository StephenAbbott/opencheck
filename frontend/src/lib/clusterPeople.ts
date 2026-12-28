/**
 * BackgroundCheck person clustering — Cluster UI ticket, Phase 1.
 *
 * Groups the connected people that MAY be one individual into candidate
 * clusters, scored, with per-pair evidence. Nothing is merged: a cluster is a
 * review affordance layered over the untouched `ConnectedPerson` records
 * (every statementId is still theirs, every card still screens independently).
 *
 * This supersedes `possiblySamePeople`, whose flag only caught identical
 * normalised names with a missing birth year — blind to name variants and to
 * conflicting birth years. Here:
 *   - names are compared WORD BY WORD, never as one string of letters: a shared
 *     surname says two people may be related, not that they are one person
 *     (three Kershaws of one family company were offered as one until
 *     28 Dec 2026);
 *   - birth dates that disagree rule a pair out, unless the names agree and the
 *     years are at most one apart — then the disagreement is shown;
 *   - a shared company or nationality never makes a pair: everyone on the page
 *     is connected to the same company;
 *   - a group never holds two records whose names or birth dates rule each
 *     other out, however many other records link them;
 *   - a shared hard identifier (Companies House officer id, Wikidata Q-id)
 *     DOMINATES and can carry a pair to High even across a birth-date conflict;
 *   - two different values of a one-person-per-value scheme (the Estonian
 *     register's person key, a Wikidata item) are never a candidate pair;
 *   - name similarity ALONE never reaches High — that needs an identifier, or a
 *     near-exact name plus corroboration (matching birth year AND shared
 *     nationality or company).
 *
 * Pure and deterministic — unit-tested in clusterPeople.test.ts.
 */

import {
  ONE_PERSON_PER_VALUE_SCHEMES,
  nameTokens,
  type ConnectedPerson,
} from "./backgroundCheck";

/** A ConnectedPerson optionally carrying normalised "scheme:value" identifiers. */
export type ClusterablePerson = ConnectedPerson & { identifiers?: string[] };

export type PairConfidence = "high" | "medium";
export type BirthYearRelation = "match" | "conflict" | "one-missing" | "both-missing";

export interface PersonClusterPair {
  aKey: string;
  bKey: string;
  /** 0..1, the order in which pairs are joined into groups. */
  score: number;
  confidence: PairConfidence;
  nameNote: string;
  birthYearRelation: BirthYearRelation;
  sharedIdentifiers: string[];
  /** One-line human-readable justification for the grouping. */
  evidence: string;
}

export interface PersonCluster {
  /** Keys of the ConnectedPerson members (>= 2). */
  keys: string[];
  size: number;
  confidence: PairConfidence;
  pairs: PersonClusterPair[];
}

export interface ClusterResult {
  clusters: PersonCluster[];
  /** Keys of people that stand alone. */
  singletons: string[];
}

// ---- name similarity -------------------------------------------------------

function tokens(name: string): string[] {
  return nameTokens(name);
}

/** Spellings of one sound, folded so that "Dmitry" and "Dmitri" are one word.
 *  The safe subset of `_SPELLING_FOLDS` in the backend's `names.py`: nothing
 *  here joins two given names ("Julia" / "Julie" stay apart). */
const SPELLING_FOLDS: ReadonlyArray<[RegExp, string]> = [
  [/ph/g, "f"],
  [/th/g, "t"],
  [/ck/g, "k"],
  [/c(?!h)/g, "k"],
  [/w/g, "v"],
  [/z/g, "s"],
  [/(?!^)[yj]/g, "i"],
  [/ae|aa/g, "a"],
  [/oe/g, "o"],
  [/ue/g, "u"],
  [/(.)\1+/g, "$1"],
];

function spellingKey(token: string): string {
  return SPELLING_FOLDS.reduce((t, [pattern, to]) => t.replace(pattern, to), token);
}

function editDistance(a: string, b: string): number {
  let row = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const next = [i];
    for (let j = 1; j <= b.length; j++) {
      next[j] = Math.min(
        row[j] + 1,
        next[j - 1] + 1,
        row[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1)
      );
    }
    row = next;
  }
  return row[b.length];
}

const sameWord = (a: string, b: string): boolean => spellingKey(a) === spellingKey(b);

const initialOf = (a: string, b: string): boolean =>
  (a.length === 1 || b.length === 1) && a[0] === b[0];

/** One letter apart in a word of five or more, two in a word of eight or more. */
function nearWord(a: string, b: string): boolean {
  const shortest = Math.min(a.length, b.length);
  if (shortest < 5) return false;
  return editDistance(spellingKey(a), spellingKey(b)) <= (shortest >= 8 ? 2 : 1);
}

/** Pair every word of `few` with its own word of `many`, best kind of match
 *  first. Null when a word is left over: the two names contradict. */
function alignWords(few: string[], many: string[]): { near: number; full: number } | null {
  const free = [...many];
  let left = [...few];
  let near = 0;
  let full = 0;
  const pass = (matches: (a: string, b: string) => boolean, count: () => void): void => {
    left = left.filter((word) => {
      const at = free.findIndex((other) => matches(word, other));
      if (at < 0) return true;
      free.splice(at, 1);
      count();
      return false;
    });
  };
  pass(sameWord, () => (full += 1));
  pass(initialOf, () => undefined);
  pass(nearWord, () => (near += 1));
  return left.length === 0 ? { near, full } : null;
}

/** First given name and family name. "KERSHAW, Joan Mary" marks its family
 *  name with the comma; otherwise it is taken to be the last word. */
function givenAndFamily(name: string): { given: string; family: string } {
  const words = tokens(name);
  const comma = name.indexOf(",");
  if (comma > 0) {
    const family = tokens(name.slice(0, comma));
    const given = tokens(name.slice(comma + 1));
    // "Carolyn Fairbairn, Dame": only a title follows the comma.
    if (family.length > 0 && given.length > 0 && given.every((g) => words.includes(g))) {
      return { given: given[0], family: family[family.length - 1] };
    }
  }
  return { given: words[0] ?? "", family: words[words.length - 1] ?? "" };
}

/**
 * What the two names allow.
 * - `agree`: the same name, give or take word order, spacing, one sound's
 *   spelling, a middle name or an initial.
 * - `close`: near enough to be one person only if the birth years agree too.
 * - `differ`: two people, unless an identifier says otherwise.
 */
export type NameAgreement = "agree" | "close" | "differ";

export interface NameSimilarity {
  score: number;
  note: string;
  agreement: NameAgreement;
}

export function nameSimilarity(aName: string, bName: string): NameSimilarity {
  const ta = tokens(aName);
  const tb = tokens(bName);
  const differ: NameSimilarity = { score: 0, note: "names differ", agreement: "differ" };
  if (ta.length === 0 || tb.length === 0) return differ;

  if (ta.join(" ") === tb.join(" ")) {
    return { score: 1, note: "identical name", agreement: "agree" };
  }
  if ([...ta].sort().join(" ") === [...tb].sort().join(" ")) {
    return { score: 0.97, note: "same name, order differs", agreement: "agree" };
  }
  if (ta.join("") === tb.join("")) {
    return { score: 0.97, note: "same name, spacing differs", agreement: "agree" };
  }

  const [few, many] = ta.length <= tb.length ? [ta, tb] : [tb, ta];
  if (few.length < 2) return differ;
  const words = alignWords(few, many);
  // One whole word must be the same, and at most one may only be near.
  if (!words || words.full === 0 || words.near > 1) return differ;

  if (words.near === 1) {
    return { score: 0.8, note: "names very similar", agreement: "close" };
  }
  const a = givenAndFamily(aName);
  const b = givenAndFamily(bName);
  const sameEnds =
    (sameWord(a.given, b.given) || initialOf(a.given, b.given)) && sameWord(a.family, b.family);
  if (ta.length === tb.length && words.full === few.length) {
    return { score: 0.95, note: "same name, spelling differs", agreement: "agree" };
  }
  if (sameEnds) {
    return {
      score: 0.9,
      note: "differs only by a middle name or initial",
      agreement: "agree",
    };
  }
  // "Mary Kershaw" and "Joan Mary Kershaw": one person using a middle name,
  // or a daughter named after her mother.
  return { score: 0.8, note: "one name holds all the words of the other", agreement: "close" };
}

// ---- other pairwise signals ------------------------------------------------

export function birthYearRelation(
  a: ClusterablePerson,
  b: ClusterablePerson
): BirthYearRelation {
  if (a.birthYear === undefined && b.birthYear === undefined) return "both-missing";
  if (a.birthYear === undefined || b.birthYear === undefined) return "one-missing";
  return a.birthYear === b.birthYear ? "match" : "conflict";
}

/** Birth month, when the record gives one ("1964-07", "1964-07-12"). */
function birthMonthOf(p: ClusterablePerson): number | undefined {
  const m = p.birthDate?.match(/^\d{4}-(\d{2})(?!\d)/);
  return m ? Number(m[1]) : undefined;
}

const MONTHS = [
  "January", "February", "March", "April", "May", "June",
  "July", "August", "September", "October", "November", "December",
];

/** The two birth months, when the years agree and the months do not. */
function differingMonths(a: ClusterablePerson, b: ClusterablePerson): [string, string] | null {
  if (birthYearRelation(a, b) !== "match") return null;
  const am = birthMonthOf(a);
  const bm = birthMonthOf(b);
  if (am === undefined || bm === undefined || am === bm) return null;
  const an = MONTHS[am - 1];
  const bn = MONTHS[bm - 1];
  return an && bn ? [an, bn] : null;
}

function overlap(a: string[] = [], b: string[] = []): string[] {
  const B = new Set(b.map((x) => x.toLowerCase()));
  return a.filter((x) => B.has(x.toLowerCase()));
}

function sharedIdentifiers(a: ClusterablePerson, b: ClusterablePerson): string[] {
  return overlap(a.identifiers ?? [], b.identifiers ?? []);
}

/**
 * The two records carry different values of a scheme that names one person per
 * value (the Estonian register's person key, a Wikidata item): the source has
 * already said they are different people, so they are never a candidate pair.
 */
export function distinctByIdentifier(a: ClusterablePerson, b: ClusterablePerson): boolean {
  const bySchemes = (p: ClusterablePerson): Map<string, Set<string>> => {
    const m = new Map<string, Set<string>>();
    for (const id of p.identifiers ?? []) {
      const key = id.toLowerCase();
      const at = key.indexOf(":");
      if (at <= 0) continue;
      const scheme = key.slice(0, at);
      if (!ONE_PERSON_PER_VALUE_SCHEMES.has(scheme)) continue;
      const set = m.get(scheme) ?? new Set<string>();
      set.add(key);
      m.set(scheme, set);
    }
    return m;
  };
  const A = bySchemes(a);
  const B = bySchemes(b);
  for (const [scheme, values] of A) {
    const other = B.get(scheme);
    if (!other) continue;
    if (![...values].some((v) => other.has(v))) return true;
  }
  return false;
}

/** The companies a person holds a role in, each named once: a director who
 *  is also the secretary has two roles in one company, and the evidence line
 *  read "shared role in PROFELIUM LIMITED, PROFELIUM LIMITED". */
function companiesOf(p: ClusterablePerson): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const r of p.roles ?? []) {
    const name = r.subjectName?.trim();
    if (!name || seen.has(name.toLowerCase())) continue;
    seen.add(name.toLowerCase());
    out.push(name);
  }
  return out;
}

// ---- pair scoring ----------------------------------------------------------

/** Years this far apart can be one person recorded twice; further apart is two
 *  people, a father and son of one name included. The tolerance the backend's
 *  `cross_check` uses. */
const BIRTH_YEAR_TOLERANCE = 1;

/** The names or the birth dates say these are two people. A shared identifier
 *  is stronger, so callers check that first. */
function ruledOut(a: ClusterablePerson, b: ClusterablePerson, name: NameSimilarity): boolean {
  if (name.agreement === "differ") return true;
  const byr = birthYearRelation(a, b);
  if (name.agreement === "close") return byr !== "match" || differingMonths(a, b) !== null;
  return (
    byr === "conflict" &&
    Math.abs((a.birthYear as number) - (b.birthYear as number)) > BIRTH_YEAR_TOLERANCE
  );
}

export function scorePair(
  a: ClusterablePerson,
  b: ClusterablePerson
): PersonClusterPair | null {
  const ids = sharedIdentifiers(a, b);
  const identifierDominant = ids.length > 0;
  if (!identifierDominant && distinctByIdentifier(a, b)) return null;
  const name = nameSimilarity(a.name, b.name);
  if (!identifierDominant && ruledOut(a, b, name)) return null;

  const byr = birthYearRelation(a, b);
  const months = differingMonths(a, b);
  const nats = overlap(a.nationalities, b.nationalities);
  const cos = overlap(companiesOf(a), companiesOf(b));

  let score = name.score;
  if (byr === "match" && !months) score += 0.1;
  if (byr === "conflict" || months) score = Math.min(score, 0.7);
  score = Math.min(score, 1);
  if (identifierDominant) score = Math.max(score, 0.95);

  const highOnMerit =
    name.score >= 0.9 && byr === "match" && !months && (nats.length > 0 || cos.length > 0);
  const confidence: PairConfidence =
    identifierDominant || highOnMerit ? "high" : "medium";

  const byrNote =
    months
      ? `both born ${a.birthYear}, in different months (${months[0]} and ${months[1]})`
      : byr === "match"
      ? `both born ${a.birthYear}`
      : byr === "conflict"
      ? `birth years differ (${a.birthYear} vs ${b.birthYear})`
      : byr === "one-missing"
      ? "birth year missing on one record"
      : "no birth year on either record";

  const parts: string[] = [];
  if (ids.length) parts.push(`shared identifier ${ids.join(", ")}`);
  parts.push(name.note);
  parts.push(byrNote);
  if (nats.length) parts.push(`both ${nats.join("/")}`);
  if (cos.length) parts.push(`shared role in ${cos.join(", ")}`);

  return {
    aKey: a.key,
    bKey: b.key,
    score: Number(score.toFixed(3)),
    confidence,
    nameNote: name.note,
    birthYearRelation: byr,
    sharedIdentifiers: ids,
    evidence: parts.join("; "),
  };
}

// ---- clustering (union-find over candidate pairs) --------------------------

function contradict(a: ClusterablePerson, b: ClusterablePerson): boolean {
  if (sharedIdentifiers(a, b).length > 0) return false;
  return ruledOut(a, b, nameSimilarity(a.name, b.name));
}

export function clusterConnectedPeople(people: ClusterablePerson[]): ClusterResult {
  const parent = people.map((_, i) => i);
  const find = (i: number): number => {
    while (parent[i] !== i) {
      parent[i] = parent[parent[i]];
      i = parent[i];
    }
    return i;
  };
  const union = (i: number, j: number): void => {
    parent[find(i)] = find(j);
  };

  const candidates: { i: number; j: number; pair: PersonClusterPair }[] = [];
  for (let i = 0; i < people.length; i++) {
    for (let j = i + 1; j < people.length; j++) {
      const pair = scorePair(people[i], people[j]);
      if (!pair) continue;
      candidates.push({ i, j, pair });
    }
  }

  // Strongest first, and a group is only joined to another when no two of
  // their records rule each other out: "J. Smith" may be Jane or John, but
  // must not put Jane and John in one group.
  const pairs = candidates.map((c) => c.pair);
  candidates.sort((x, y) => y.pair.score - x.pair.score);
  for (const { i, j } of candidates) {
    const [a, b] = [find(i), find(j)];
    if (a === b) continue;
    const indexes = people.map((_, n) => n);
    const left = indexes.filter((n) => find(n) === a);
    const right = indexes.filter((n) => find(n) === b);
    if (!left.some((x) => right.some((y) => contradict(people[x], people[y])))) union(i, j);
  }

  const groups = new Map<number, string[]>();
  for (let i = 0; i < people.length; i++) {
    const root = find(i);
    const g = groups.get(root) ?? [];
    g.push(people[i].key);
    groups.set(root, g);
  }

  const clusters: PersonCluster[] = [];
  const clustered = new Set<string>();
  for (const keys of groups.values()) {
    if (keys.length < 2) continue;
    keys.forEach((k) => clustered.add(k));
    const memberSet = new Set(keys);
    const clusterPairs = pairs.filter(
      (p) => memberSet.has(p.aKey) && memberSet.has(p.bKey)
    );
    const confidence: PairConfidence = clusterPairs.some(
      (p) => p.confidence === "high"
    )
      ? "high"
      : "medium";
    clusters.push({ keys, size: keys.length, confidence, pairs: clusterPairs });
  }

  const singletons = people
    .map((p) => p.key)
    .filter((k) => !clustered.has(k));
  return { clusters, singletons };
}
