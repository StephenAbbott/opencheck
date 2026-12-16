import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render } from "@testing-library/react";

import GlossaryPage from "./GlossaryPage";
import { GLOSSARY, glossaryAnchors } from "../lib/glossary";

afterEach(cleanup);

describe("GlossaryPage", () => {
  it("gives every term and section exactly one element to link to", () => {
    const { container } = render(<GlossaryPage />);
    for (const id of glossaryAnchors()) {
      expect(container.querySelectorAll(`[id="${id}"]`)).toHaveLength(1);
    }
  });

  it("renders each term once, as a definition-list entry", () => {
    const { container } = render(<GlossaryPage />);
    const count = GLOSSARY.groups.reduce((n, g) => n + g.terms.length, 0);
    expect(container.querySelectorAll("dt")).toHaveLength(count);
    expect(container.querySelectorAll("dd")).toHaveLength(count);
  });

  it("lists every signal code with its kind", () => {
    const { container } = render(<GlossaryPage />);
    expect(container.querySelectorAll("tbody tr")).toHaveLength(GLOSSARY.signals.codes.length);
    const row = Array.from(container.querySelectorAll("tbody tr")).find((tr) =>
      tr.textContent?.includes("NON_EU_JURISDICTION"),
    );
    expect(row?.textContent).toContain("context");
  });

  it("links every see-also to an anchor on the page, and sources open a new tab", () => {
    const { container } = render(<GlossaryPage />);
    for (const a of Array.from(container.querySelectorAll('dd a[href^="#"]'))) {
      const id = a.getAttribute("href")!.slice(1);
      expect(container.querySelector(`[id="${id}"]`)).not.toBeNull();
    }
    const ext = container.querySelector('dd a[target="_blank"]');
    expect(ext?.textContent).toMatch(/opens in new tab/);
  });
});
