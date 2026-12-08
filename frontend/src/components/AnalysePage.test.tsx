import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen } from "@testing-library/react";

import AnalysePage from "./AnalysePage";
import { ANALYSE_CARDS } from "../lib/analyse";

afterEach(cleanup);

describe("AnalysePage", () => {
  it("renders one card per format group, each addressable by its anchor", () => {
    const { container } = render(<AnalysePage />);
    for (const c of ANALYSE_CARDS) {
      const card = container.querySelector(`article#${c.id}`);
      expect(card).not.toBeNull();
      expect(card?.getAttribute("aria-labelledby")).toBe(`${c.id}-title`);
    }
    expect(container.querySelectorAll("article")).toHaveLength(ANALYSE_CARDS.length);
  });

  it("says untested out loud and marks external links as opening a new tab", () => {
    render(<AnalysePage />);
    expect(screen.getAllByText("Not yet tested").length).toBeGreaterThanOrEqual(2);
    const gdotv = screen.getByRole("link", { name: /gdotv/ });
    expect(gdotv.getAttribute("target")).toBe("_blank");
    expect(gdotv.textContent).toMatch(/opens in new tab/);
  });

  it("links every question to a section on the page", () => {
    const { container } = render(<AnalysePage />);
    const links = Array.from(container.querySelectorAll("tbody a"));
    expect(links.length).toBeGreaterThan(0);
    for (const a of links) {
      const id = a.getAttribute("href")!.slice(1);
      expect(container.querySelector(`#${id}`)).not.toBeNull();
    }
  });
});
