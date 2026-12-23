/**
 * No raw date reaches the screen — the 22 Dec 2026 project check.
 *
 * Four tickets fixed "2026-12-22" on screen string by string, and each left
 * the surfaces it did not look at: this time the watchlist ("Watching since
 * 2026-12-22") and seven contract lists ("awarded 2026-05-29"). The scan here
 * is whole-class. It parses every source file and fails on a date field that
 * is *printed as it came*: written into JSX, into a template string, or into
 * an array that is joined into a line, without going through a formatter
 * (`readableDate`, `utcDate`, `dayText`…).
 *
 * It reads names, not types, because every date here is typed `string`: a
 * field called `signed`, `last_day` or `retrieved_at` is a date. A variable is
 * followed to what it was set from, so `const day = x.slice(0, 10)` is caught
 * and `const day = readableDate(x)` is not.
 */
import ts from "typescript";
import { describe, expect, it } from "vitest";

/** Every source file's text, by its path from `src/`. */
const SOURCES = Object.entries(
  import.meta.glob("../**/*.{ts,tsx}", { query: "?raw", import: "default", eager: true }) as Record<string, string>,
)
  .map(([path, text]) => [path.replace(/^\.\.\//, "").replace(/^\.\//, "lib/"), text] as const)
  .filter(([path]) => !/\.test\./.test(path));

/** Printed raw on purpose: `file: text of the expression` → why. */
const ALLOWED: Record<string, string> = {
  "components/ChangesPage.tsx: line.before": "the old value of any field, not a date",
  "components/SourcesPage.tsx: summary.sweptAt": "already worded by formatSweepTime",
  "components/cdd/ProductionLocationsCard.tsx: view.asOf": "already worded in productionLocationsView",
  "lib/backgroundCheck.ts: start.slice(0, 10)": "matched against the register's own text, never shown",
  "lib/batch.ts: now.toISOString().slice(0, 10)": "a file name",
  "lib/batch.ts: row.lei_registration?.since": "a CSV column, for machines",
  "lib/historyMode.ts: span.from": "a year",
  "lib/historyMode.ts: span.to": "a year",
  "lib/reconcile.ts: birth": "a merge key, never shown",
  "lib/vocab.ts: chain.stream_published_at": "the hour of a moment whose day is worded beside it",
};

const SNAKE =
  /(?:^|_)(?:date|day|at|on|as_of|since|until|from|to|start|end|before|after|signed|awarded|published|posted|cut|watermark|publish|effective)$/;
const CAMEL = /[a-z](?:Date|Day|At|AsOf|Since|Until|From|To|Cut|Watermark)$/;
const isDateName = (name: string) => SNAKE.test(name) || CAMEL.test(name) || name === "asOf";

/** String methods that leave a date a raw date. */
const KEEPS_RAW = new Set(["slice", "substring", "trim", "replace"]);

/** `x.slice(0, 10)`: whatever it is cut from, what is left is an ISO day. */
function isDayCut(e: ts.CallExpression): boolean {
  return (
    ts.isPropertyAccessExpression(e.expression) &&
    e.expression.name.text === "slice" &&
    e.arguments[0]?.getText() === "0" &&
    e.arguments[1]?.getText() === "10"
  );
}

/** The parts of an expression whose value is what gets printed. */
function printed(e: ts.Expression): ts.Expression[] {
  if (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isNonNullExpression(e)) return printed(e.expression);
  if (ts.isConditionalExpression(e)) return [...printed(e.whenTrue), ...printed(e.whenFalse)];
  if (ts.isBinaryExpression(e)) {
    const op = e.operatorToken.kind;
    if (op === ts.SyntaxKind.AmpersandAmpersandToken) return printed(e.right);
    if (op === ts.SyntaxKind.BarBarToken || op === ts.SyntaxKind.QuestionQuestionToken || op === ts.SyntaxKind.PlusToken)
      return [...printed(e.left), ...printed(e.right)];
    return [];
  }
  if (ts.isCallExpression(e)) {
    const callee = e.expression;
    if (ts.isPropertyAccessExpression(callee) && KEEPS_RAW.has(callee.name.text)) {
      // `.slice(0, 4)` is a year, which reads the same in every style.
      if (callee.name.text === "slice" && e.arguments[1]?.getText() === "4") return [];
      if (isDayCut(e)) return [e];
      return printed(callee.expression);
    }
    if (ts.isIdentifier(callee) && callee.text === "String") return e.arguments.flatMap(printed);
  }
  return [e];
}

/** What a name was last set from, looking outwards from where it is used. */
function initialiserOf(id: ts.Identifier): ts.Expression | null {
  for (let scope: ts.Node | undefined = id.parent; scope; scope = scope.parent) {
    if (!ts.isBlock(scope) && !ts.isSourceFile(scope)) continue;
    for (const s of scope.statements) {
      if (!ts.isVariableStatement(s)) continue;
      for (const d of s.declarationList.declarations)
        if (ts.isIdentifier(d.name) && d.name.text === id.text) return d.initializer ?? null;
    }
  }
  return null;
}

/** What a function declared at the top of the same file returns. */
function returnsOf(callee: ts.Identifier): ts.Expression[] {
  const out: ts.Expression[] = [];
  const collect = (n: ts.Node) => {
    if (ts.isReturnStatement(n) && n.expression) out.push(n.expression);
    else if (!ts.isFunctionLike(n)) ts.forEachChild(n, collect);
  };
  for (const s of callee.getSourceFile().statements)
    if (ts.isFunctionDeclaration(s) && s.name?.text === callee.text && s.body) ts.forEachChild(s.body, collect);
  return out;
}

function isRawDate(e: ts.Expression, depth = 0): boolean {
  if (ts.isPropertyAccessExpression(e)) return isDateName(e.name.text);
  if (ts.isCallExpression(e)) {
    const callee = e.expression;
    if (ts.isPropertyAccessExpression(callee)) return isDayCut(e);
    // The BODS reader: stmtStr(rd, "birthDate").
    if (callee.getText() === "stmtStr") return e.arguments.some((a) => ts.isStringLiteral(a) && isDateName(a.text));
    // A helper of the same file that only trims: the watchlist's old `day()`.
    if (ts.isIdentifier(callee) && depth < 4)
      return returnsOf(callee).some((r) => printed(r).some((p) => isRawDate(p, depth + 1)));
    return false;
  }
  if (ts.isIdentifier(e) && depth < 4) {
    const init = initialiserOf(e);
    return init !== null && printed(init).some((p) => isRawDate(p, depth + 1));
  }
  return false;
}

/** Inside a React key, a link or another attribute nobody reads. */
function isUnread(n: ts.Node): boolean {
  for (let p: ts.Node | undefined = n.parent; p; p = p.parent) {
    if (ts.isPropertyAssignment(p) && p.name.getText() === "key") return true;
    if (ts.isJsxAttribute(p)) return !readAttribute(p);
    if (ts.isJsxElement(p) || ts.isJsxFragment(p)) return false;
  }
  return false;
}

const READ_ATTRIBUTES = new Set(["value", "label", "title", "aria-label", "description", "aside", "summary"]);

function readAttribute(a: ts.JsxAttribute): boolean {
  const tag = a.parent.parent.tagName.getText();
  const name = a.name.getText();
  if (name === "value" && /^[a-z]/.test(tag)) return false; // <option value>, <input value>
  return READ_ATTRIBUTES.has(name);
}

/** Is this array literal turned into one line of text with `.join()`? */
function isJoined(a: ts.ArrayLiteralExpression): boolean {
  let n: ts.Node = a;
  while (ts.isPropertyAccessExpression(n.parent) && ts.isCallExpression(n.parent.parent)) {
    if (n.parent.name.text === "join") return true;
    n = n.parent.parent;
  }
  return false;
}

export function rawDatesIn(fileName: string, text: string): { line: number; code: string }[] {
  const sf = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const out: { line: number; code: string }[] = [];
  const check = (e: ts.Expression | undefined) => {
    if (!e || isUnread(e)) return;
    for (const p of printed(e))
      if (isRawDate(p)) out.push({ line: sf.getLineAndCharacterOfPosition(p.getStart()).line + 1, code: p.getText() });
  };
  const visit = (n: ts.Node) => {
    if (ts.isJsxExpression(n)) check(n.expression);
    // `${day}T00:00:00Z` is a stamp being built for a parser, not a sentence.
    else if (ts.isTemplateSpan(n) && !n.literal.text.startsWith("T00:")) check(n.expression);
    else if (ts.isArrayLiteralExpression(n) && isJoined(n)) n.elements.forEach(check);
    ts.forEachChild(n, visit);
  };
  visit(sf);
  return out;
}

describe("a date on screen is written in words", () => {
  it("prints no date field as it came", () => {
    const seen = new Set<string>();
    const offenders: string[] = [];
    expect(SOURCES.length).toBeGreaterThan(100);
    for (const [file, text] of SOURCES) {
      for (const { line, code } of rawDatesIn(file, text)) {
        const key = `${file}: ${code}`;
        if (key in ALLOWED) seen.add(key);
        else offenders.push(`${file}:${line}: ${code}`);
      }
    }
    expect(offenders, "write it with readableDate (lib/readableDate.ts), or add it to ALLOWED with the reason").toEqual([]);
    // An allowance nothing uses any more is removed, so the list only shrinks.
    expect(Object.keys(ALLOWED).filter((k) => !seen.has(k))).toEqual([]);
  });
});

describe("the scan itself", () => {
  const caught = (code: string) => rawDatesIn("x.tsx", code).length;

  it("catches each way the last four tickets printed one", () => {
    expect(caught("const a = `awarded ${c.awarded}`;")).toBe(1);
    expect(caught('const a = [c.buyer, c.date].filter(Boolean).join(" · ");')).toBe(1);
    expect(caught("const a = <p>Since {w.added_at.slice(0, 10)}</p>;")).toBe(1);
    expect(caught("const a = <FieldRow label='Founded' value={r.foundingDate} />;")).toBe(1);
    expect(caught("function f() { const day = t.last_at.slice(0, 10); return day ? ` on ${day}` : ''; }")).toBe(1);
    expect(caught('function day(x) { return x ? x.slice(0, 10) : "—"; } const a = <p>Since {day(w.added)}</p>;')).toBe(1);
    expect(caught('const b = stmtStr(rd, "birthDate"); const a = <b>{b}</b>;')).toBe(1);
  });

  it("leaves a formatted date, a year, a key and a field that is not a date", () => {
    expect(caught("const a = `awarded ${readableDate(c.awarded)}`;")).toBe(0);
    expect(caught("const a = `since ${c.first_date.slice(0, 4)}`;")).toBe(0);
    expect(caught("const a = <li key={`${r.lei}-${r.as_of}`} />;")).toBe(0);
    expect(caught("const a = <option value={d.day} />;")).toBe(0);
    expect(caught("function f() { const day = readableDate(t.last_at); return `on ${day}`; }")).toBe(0);
    expect(caught("const a = `${n} ${c.status}`;")).toBe(0);
    expect(caught("function day(x) { return readableDate(x); } const a = <p>Since {day(w.added)}</p>;")).toBe(0);
  });
});
