/**
 * The glossary's data, as the `/glossary` page reads it.
 *
 * `glossary.json` is GENERATED from `backend/opencheck/glossary.py`, the one
 * place each definition is written, by `backend/scripts/generate_okf.py`
 * (whose `--check` fails CI on drift). Never edit the JSON, and never type a
 * definition here: change the backend module and regenerate.
 */
import data from "./glossary.json";

export interface GlossaryTerm {
  id: string;
  term: string;
  definition: string;
  names: string[];
  seeAlso: { id: string; label: string }[];
  authority: { title: string; url: string };
}

export interface GlossaryGroup {
  id: string;
  title: string;
  lead: string;
  terms: GlossaryTerm[];
}

export interface GlossarySignal {
  code: string;
  label: string;
  kind: string;
  meaning: string;
  retired: boolean;
}

export interface Glossary {
  title: string;
  description: string;
  lead: string;
  groups: GlossaryGroup[];
  signals: {
    id: string;
    title: string;
    lead: string;
    authority: { title: string; url: string };
    codes: GlossarySignal[];
  };
}

export const GLOSSARY = data as Glossary;

/** Every anchor on the page: each section, each term and the signal table. */
export function glossaryAnchors(g: Glossary = GLOSSARY): string[] {
  return [
    ...g.groups.flatMap((group) => [group.id, ...group.terms.map((t) => t.id)]),
    g.signals.id,
  ];
}

/** The anchor a `#fragment` names, or null when the page has no such anchor. */
export function glossaryIdFromHash(hash: string, g: Glossary = GLOSSARY): string | null {
  const id = decodeURIComponent(hash.replace(/^#/, ""));
  return glossaryAnchors(g).includes(id) ? id : null;
}

/**
 * A definition split on its code spans: `kind: risk` is written with
 * backticks in the source, the one piece of Markdown a definition may use.
 */
export function definitionParts(text: string): { text: string; code: boolean }[] {
  return text
    .split("`")
    .map((part, i) => ({ text: part, code: i % 2 === 1 }))
    .filter((p) => p.text !== "");
}
