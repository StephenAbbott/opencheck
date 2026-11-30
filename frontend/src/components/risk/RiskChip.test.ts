import { describe, it, expect } from "vitest";
import { RISK_PRESENTATION } from "./RiskChip";
import { SIGNAL_STYLE } from "../BODSGraph";

/**
 * The two presentation maps are hand-maintained mirrors of the backend's
 * signal codes, in two separate files. A backend code with no entry renders
 * as a bare, unstyled code string; a graph badge with no chip is worse
 * still — the node lights up with nothing to explain it.
 */
describe("risk signal presentation maps", () => {
  it("gives every graph badge a matching chip", () => {
    const missing = Object.keys(SIGNAL_STYLE).filter(
      (code) => !(code in RISK_PRESENTATION),
    );
    expect(missing).toEqual([]);
  });

  it("covers the whole sanction family", () => {
    // Emitted by risk.py (subject) and cross_check.py / openaleph_check.py
    // (related parties). SANCTIONS_CONTROLLED must outrank SANCTIONS_LINKED
    // in the graph's worst-severity-wins badge stacking: being owned by a
    // designated party is a stronger fact than standing next to one.
    for (const code of [
      "SANCTIONED",
      "COUNTER_SANCTIONED",
      "SANCTIONS_CONTROLLED",
      "SANCTIONS_LINKED",
      "RELATED_SANCTIONED",
      "RELATED_COUNTER_SANCTIONED",
      "RELATED_SANCTIONS_CONTROLLED",
      "RELATED_SANCTIONS_LINKED",
    ]) {
      expect(RISK_PRESENTATION[code], `no chip for ${code}`).toBeDefined();
      expect(SIGNAL_STYLE[code], `no graph badge for ${code}`).toBeDefined();
    }

    expect(SIGNAL_STYLE.SANCTIONED.severity).toBeGreaterThan(
      SIGNAL_STYLE.SANCTIONS_CONTROLLED.severity,
    );
    expect(SIGNAL_STYLE.SANCTIONS_CONTROLLED.severity).toBeGreaterThan(
      SIGNAL_STYLE.DEBARMENT.severity,
    );
    expect(SIGNAL_STYLE.DEBARMENT.severity).toBeGreaterThan(
      SIGNAL_STYLE.SANCTIONS_LINKED.severity,
    );
    // A counter-designation ranks below plain adjacency. It is a direct
    // listing structurally, but by a regime the reader owes no obligation
    // to — so it must never win the graph's worst-severity-wins stacking
    // over a signal that carries an actual compliance consequence.
    expect(SIGNAL_STYLE.SANCTIONS_LINKED.severity).toBeGreaterThan(
      SIGNAL_STYLE.COUNTER_SANCTIONED.severity,
    );
    expect(SIGNAL_STYLE.COUNTER_SANCTIONED.severity).toEqual(
      SIGNAL_STYLE.RELATED_COUNTER_SANCTIONED.severity,
    );
  });

  it("covers the whole export-control family", () => {
    // Emitted by risk.py (subject) and cross_check.py / openaleph_check.py
    // (related parties) since Phase 118. An export-control listing is a
    // restriction on the party itself, so it must outrank debarment and
    // plain sanction adjacency in the graph's worst-severity-wins stacking,
    // while staying below sanction control (ownership by a designated
    // party). Adjacency ties the sanctions-linked tier; "Trade risk"
    // (export.risk) sits one below that.
    for (const code of [
      "EXPORT_CONTROLLED",
      "EXPORT_CONTROL_LINKED",
      "EXPORT_RISK",
      "RELATED_EXPORT_CONTROLLED",
      "RELATED_EXPORT_CONTROL_LINKED",
      "RELATED_EXPORT_RISK",
    ]) {
      expect(RISK_PRESENTATION[code], `no chip for ${code}`).toBeDefined();
      expect(SIGNAL_STYLE[code], `no graph badge for ${code}`).toBeDefined();
    }

    expect(SIGNAL_STYLE.SANCTIONS_CONTROLLED.severity).toBeGreaterThan(
      SIGNAL_STYLE.EXPORT_CONTROLLED.severity,
    );
    expect(SIGNAL_STYLE.EXPORT_CONTROLLED.severity).toBeGreaterThan(
      SIGNAL_STYLE.DEBARMENT.severity,
    );
    expect(SIGNAL_STYLE.EXPORT_CONTROL_LINKED.severity).toEqual(
      SIGNAL_STYLE.SANCTIONS_LINKED.severity,
    );
    expect(SIGNAL_STYLE.EXPORT_CONTROL_LINKED.severity).toBeGreaterThan(
      SIGNAL_STYLE.EXPORT_RISK.severity,
    );
    // Related-party variants rank identically to the subject codes.
    for (const code of [
      "EXPORT_CONTROLLED",
      "EXPORT_CONTROL_LINKED",
      "EXPORT_RISK",
    ]) {
      expect(SIGNAL_STYLE[code].severity).toEqual(
        SIGNAL_STYLE[`RELATED_${code}`].severity,
      );
    }
  });

  it("keeps counter-sanctions out of the sanctions colour ramp", () => {
    // The whole point of the split: "Counter-sanctioned" must not read as a
    // shade of "Sanctioned". Both chips are rose-family; these must not be.
    for (const code of ["COUNTER_SANCTIONED", "RELATED_COUNTER_SANCTIONED"]) {
      const classes = RISK_PRESENTATION[code].classes;
      expect(classes, `${code} must not be rose`).not.toMatch(/rose/);
      expect(classes, `${code} must not be amber`).not.toMatch(/amber/);
    }
    expect(RISK_PRESENTATION.COUNTER_SANCTIONED.label).toEqual(
      "Counter-sanctioned",
    );
  });
});

/**
 * Phase 160 — the chip's accessible name is its label; the sentence is its
 * description. Rendered to static markup (no DOM needed) and read back the
 * way an accessibility tree would: text inside the button is the name,
 * `aria-describedby` points at the description.
 */
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { RiskChip, describedText } from "./RiskChip";
import type { RiskSignal } from "../../lib/api";

const RELATED_PEP: RiskSignal = {
  code: "RELATED_PEP",
  confidence: "high",
  source_id: "opensanctions",
  hit_id: "Q1",
  summary:
    "Jane Holl Lute, a director, matches a politically exposed person record: a former United States Deputy Secretary of Homeland Security.",
  evidence: {},
};

function buttonText(html: string): string {
  const m = html.match(/<button[^>]*>([\s\S]*?)<\/button>/);
  if (!m) throw new Error(`no button in ${html}`);
  return m[1].replace(/<[^>]+>/g, "").replace(/\s+/g, " ").trim();
}

describe("RiskChip accessible name and description", () => {
  const description = describedText(RELATED_PEP);

  it("keeps the summary out of the name and reachable as a description (self-expanding chip)", () => {
    const html = renderToStaticMarkup(createElement(RiskChip, { signal: RELATED_PEP, compact: true }));
    const name = buttonText(html);
    expect(name).toBe("●High confidence: Related PEP");
    expect(name).not.toContain("Jane Holl Lute");
    const id = html.match(/aria-describedby="([^"]+)"/)?.[1];
    expect(id, "button carries aria-describedby").toBeTruthy();
    expect(html).toContain(`<span id="${id}" hidden="">${description}</span>`);
    expect(description).toMatch(/ Source: \w+\.$/);
  });

  it("does the same on the selectable chip, which the Risk signals section renders", () => {
    const html = renderToStaticMarkup(
      createElement(RiskChip, { signal: RELATED_PEP, compact: true, onSelect: () => {} }),
    );
    expect(html).toContain('aria-pressed="false"');
    expect(buttonText(html)).not.toContain("Jane Holl Lute");
    const id = html.match(/aria-describedby="([^"]+)"/)?.[1];
    expect(html).toContain(`<span id="${id}" hidden="">${description}</span>`);
  });

  it("reads the summary once, after the label, on a static chip — and not at all when it is the label", () => {
    const html = renderToStaticMarkup(
      createElement(RiskChip, { signal: RELATED_PEP, compact: true, interactive: false }),
    );
    expect(html).not.toContain("aria-describedby");
    expect(html).toContain(`<span class="sr-only">${description}</span>`);
    const bare = renderToStaticMarkup(
      createElement(RiskChip, {
        signal: { ...RELATED_PEP, source_id: "", summary: "Related PEP" },
        compact: true,
        interactive: false,
      }),
    );
    expect(bare.match(/Related PEP/g)).toHaveLength(1);
  });

  it("keeps the EU tax list below the AML lists and out of their palette", () => {
    // Phase 319. Annex I of the EU list of non-cooperative jurisdictions for
    // tax purposes is a tax-governance list with no AML enhanced-due-
    // diligence obligation: it must never outrank an AML list on a node, and
    // must never wear the red/rose/orange/amber the AML lists and sanctions do.
    const tax = RISK_PRESENTATION.EU_TAX_NON_COOPERATIVE;
    expect(tax).toBeDefined();
    expect(tax.label).toBe("EU tax list");
    expect(tax.classes).not.toMatch(/red|rose|orange|amber/);
    expect(SIGNAL_STYLE.EU_TAX_NON_COOPERATIVE.severity).toBeLessThan(
      SIGNAL_STYLE.FATF_GREY_LIST.severity,
    );
    expect(SIGNAL_STYLE.EU_TAX_NON_COOPERATIVE.severity).toBeGreaterThan(0);
    expect(SIGNAL_STYLE.EU_HIGH_RISK_THIRD_COUNTRY.severity).toBeGreaterThan(
      SIGNAL_STYLE.EU_TAX_NON_COOPERATIVE.severity,
    );
  });
});

describe("a chip never claims corroboration it cannot see", () => {
  // Weekly production explorer, 30 Nov 2026: GLEIF_REPORTING_EXCEPTION and
  // RECORD_CONSISTENCY (one source each, confidence "high") rendered as
  // "Corroborated by two or more sources" on every QuickCheck page checked.
  const single = (code: string, kind: "risk" | "context", confidence: RiskSignal["confidence"], source_id: string): RiskSignal => ({
    code,
    kind,
    confidence,
    source_id,
    hit_id: "x",
    summary: `${code} summary.`,
    evidence: {},
  });
  const cases = [
    single("GLEIF_REPORTING_EXCEPTION", "context", "high", "gleif"),
    single("RECORD_CONSISTENCY", "context", "high", "opencheck"),
    single("SANCTIONED", "risk", "high", "opensanctions"),
    single("FATF_GREY_LIST", "risk", "medium", "gleif"),
    single("OFFSHORE_LEAKS", "risk", "low", "icij"),
  ];

  for (const sig of cases) {
    for (const mode of ["self", "select", "static"] as const) {
      it(`${sig.code} (${mode}) never says "two or more" or "corroborated"`, () => {
        const props =
          mode === "select"
            ? { signal: sig, onSelect: () => {} }
            : mode === "static"
              ? { signal: sig, interactive: false }
              : { signal: sig };
        const html = renderToStaticMarkup(createElement(RiskChip, props));
        expect(html).not.toMatch(/two or more/i);
        expect(html).not.toMatch(/corroborat/i);
      });
    }
  }

  it("draws no confidence glyph on structural context", () => {
    for (const sig of cases.filter((s) => s.kind === "context")) {
      const html = renderToStaticMarkup(createElement(RiskChip, { signal: sig, onSelect: () => {} }));
      expect(buttonText(html)).not.toMatch(/[●◐○]/);
      expect(buttonText(html)).not.toMatch(/confidence/i);
    }
  });

  it("still draws the glyph and names the level on a risk finding", () => {
    const html = renderToStaticMarkup(createElement(RiskChip, { signal: cases[2], onSelect: () => {} }));
    expect(buttonText(html)).toBe("●High confidence: Sanctioned");
  });
});
