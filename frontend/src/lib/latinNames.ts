/**
 * A name filed in another script, with its Latin form beside it.
 *
 * The backend chooses the Latin form (`opencheck/latin_names.py`): the
 * source's own Latin name, then GLEIF's, then a transliteration. It carries
 * the choice as an annotation on the entity or person statement, so nothing is
 * worked out here. The filed name always comes first and is never replaced.
 */

export const LATIN_NAME_PROPERTY = "latinName";

export type LatinBasis = "source_name" | "gleif_name" | "transliteration";

export interface LatinName {
  name: string;
  basis: LatinBasis;
  /** The name it reads, as filed. */
  filed: string;
}

type Stmt = Record<string, unknown>;

const BASIS_WORDS: Record<LatinBasis, string> = {
  source_name: "The name in Latin letters that the source gives",
  gleif_name: "The name in Latin letters on the GLEIF record",
  transliteration: "A transliteration: the filed name spelled in Latin letters",
};

/** Where the Latin form comes from, for a hover title and a screen reader. */
export function basisWords(basis: string | null | undefined): string {
  return BASIS_WORDS[basis as LatinBasis] ?? "";
}

/** Whether most of the letters are outside the Latin script. */
export function needsLatin(name: string | null | undefined): boolean {
  const letters = (name ?? "").match(/\p{L}/gu) ?? [];
  const latin = letters.filter((ch) => /\p{Script=Latin}/u.test(ch)).length;
  return letters.length > 0 && latin * 2 < letters.length;
}

function isLatinName(value: unknown): value is LatinName {
  const v = value as LatinName | null;
  return Boolean(v && typeof v === "object" && v.name && v.filed && basisWords(v.basis));
}

export function isLatinNameAnnotation(annotation: unknown): boolean {
  return Boolean(annotation && typeof annotation === "object" && LATIN_NAME_PROPERTY in annotation);
}

function filedName(stmt: Stmt): string {
  const rd = (stmt.recordDetails ?? {}) as Stmt;
  const names = rd.names as Stmt[] | undefined;
  return String(rd.name ?? names?.[0]?.fullName ?? "");
}

/** The Latin form of `name` (by default the statement's own name) that the
 *  statement carries. */
export function latinNameOf(stmt: unknown, name?: string): LatinName | undefined {
  if (!stmt || typeof stmt !== "object") return undefined;
  const wanted = name ?? filedName(stmt as Stmt);
  for (const a of ((stmt as Stmt).annotations ?? []) as Stmt[]) {
    const latin = a?.[LATIN_NAME_PROPERTY];
    if (isLatinName(latin) && latin.filed === wanted) return latin;
  }
  return undefined;
}

/** The Latin form of a legal name, as the anchor event carries it. */
export function legalNameLatinOf(row: {
  legal_name: string | null;
  legal_name_latin?: string | null;
  legal_name_latin_basis?: string | null;
}): LatinName | null {
  const latin = { name: row.legal_name_latin, basis: row.legal_name_latin_basis, filed: row.legal_name };
  return isLatinName(latin) ? latin : null;
}

/** "Поночевна Олена Вікторівна (Ponochevna Olena Viktorivna)". */
export function bothNames(filed: string, latin?: string | null): string {
  return filed && latin && latin !== filed ? `${filed} (${latin})` : filed;
}

/** The statement's name with its Latin form in brackets. */
export function shownNameOf(stmt: unknown, name?: string): string {
  const filed = name ?? (stmt && typeof stmt === "object" ? filedName(stmt as Stmt) : "");
  return bothNames(filed, latinNameOf(stmt, filed)?.name);
}

/** Adds the Latin form to any name the statements file in another script. Two
 *  parties with one filed name and different readings get neither. */
export function nameReader(statements: readonly unknown[]): (name: string) => string {
  const latin = new Map<string, string | null>();
  for (const stmt of statements) {
    const found = latinNameOf(stmt);
    if (!found) continue;
    const seen = latin.get(found.filed);
    latin.set(found.filed, seen === undefined || seen === found.name ? found.name : null);
  }
  return (name) => bothNames(name, latin.get(name));
}

/**
 * The Latin form a merged company keeps: the one its shown name was given by a
 * source, then the name of a member filed in Latin letters, then a
 * transliteration. The backend's order (`LatinNames`), so the graph and the
 * answer agree.
 */
export function mergedLatinName(name: string, members: readonly Stmt[]): Stmt | undefined {
  if (!needsLatin(name)) return undefined;
  const isGleif = (m: Stmt) =>
    ["gleif", "bods_gleif"].includes(String((m.source as Stmt | undefined)?.opencheckSourceId ?? ""));
  let best: { rank: number; latin: LatinName } | undefined;
  for (const m of members) {
    const filed = filedName(m);
    if (!filed) continue;
    const gleif = isGleif(m);
    let latin: LatinName | undefined;
    let rank: number;
    if (needsLatin(filed)) {
      latin = latinNameOf(m);
      if (!latin) continue;
      if (latin.basis === "transliteration") rank = filed === name ? 5 : 6;
      else rank = gleif ? 1 : filed === name ? 0 : 3;
    } else {
      latin = { name: filed, basis: gleif ? "gleif_name" : "source_name", filed };
      rank = gleif ? 1 : 2;
    }
    if (!best || rank < best.rank) best = { rank, latin };
  }
  if (!best) return undefined;
  const latin = { ...best.latin, filed: name };
  return {
    statementPointerTarget: "/recordDetails/name",
    motivation: latin.basis === "transliteration" ? "transformation" : "commenting",
    description: `Filed as ${name}. In Latin letters: ${latin.name}.`,
    [LATIN_NAME_PROPERTY]: latin,
  };
}
