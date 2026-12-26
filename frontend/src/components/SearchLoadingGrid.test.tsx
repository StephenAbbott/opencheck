/**
 * The loading grid: a run waiting for a slot (Phase 238), and the tiles
 * matching the count above them.
 *
 * The sentence is pinned in `lib/lookupProgress.test.ts`; what this tier pins
 * is the markup — that the waiting line is what the grid shows and announces,
 * that no source chips are drawn for a run that has not started, and that the
 * line gives way to the run's own progress once it has.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import SearchLoadingGrid from "./SearchLoadingGrid";

describe("SearchLoadingGrid while queued", () => {
  it("shows and announces the place in the queue, with no chips", () => {
    render(<SearchLoadingGrid sources={[]} queuePosition={2} />);
    const line = "OpenCheck is busy — waiting for a free slot, 1 check ahead of yours…";
    // Once visible (aria-hidden) and once in the throttled live region.
    expect(screen.getAllByText(line)).toHaveLength(2);
    expect(screen.getByRole("status").textContent).toBe(line);
    expect(screen.queryAllByRole("listitem")).toHaveLength(0);
  });

  it("drops the queue line once the run has started", () => {
    render(
      <SearchLoadingGrid sources={[]} queuePosition={1} started={new Set(["gleif"])} />,
    );
    expect(screen.queryByText(/free slot/)).toBeNull();
    expect(screen.getByRole("status").textContent).toBe("Resolving the entity in GLEIF…");
  });
});

describe("SearchLoadingGrid tiles and the count above them", () => {
  // News Corporation, 26 Dec 2026: "7 of 7 sources answered" above six tiles.
  // GLEIF was counted and had no tile.
  const applicable = ["opensanctions", "openaleph", "sec_edgar"];
  const props = {
    sources: [],
    anchored: true,
    applicable,
    started: new Set(["gleif", ...applicable]),
  };
  const tiles = () => screen.getAllByRole("listitem").map((li) => li.textContent ?? "");

  it("draws GLEIF first, answered, so there are as many tiles as the count says", () => {
    render(<SearchLoadingGrid {...props} completed={new Set(["gleif", ...applicable])} />);
    expect(screen.getByRole("status").textContent).toBe("4 of 4 sources answered");
    expect(tiles()).toHaveLength(4);
    expect(tiles()[0]).toMatch(/GLEIF.*answered/);
  });

  it("has as many answered tiles as the count while sources are still running", () => {
    render(<SearchLoadingGrid {...props} completed={new Set(["gleif", "openaleph"])} />);
    expect(screen.getByRole("status").textContent).toBe("Querying — 2 of 4 sources answered");
    expect(tiles().filter((t) => t.endsWith("— answered"))).toHaveLength(2);
  });

  it("draws no GLEIF tile for a check on a register number, which never asks GLEIF", () => {
    render(
      <SearchLoadingGrid {...props} gleifAnchor={false} completed={new Set(applicable)} />,
    );
    expect(screen.getByRole("status").textContent).toBe("3 of 3 sources answered");
    expect(tiles()).toHaveLength(3);
    expect(tiles().join()).not.toMatch(/GLEIF/i);
  });

  it("draws no tile between GLEIF answering and the stream saying which sources apply", () => {
    render(<SearchLoadingGrid {...props} applicable={[]} />);
    expect(screen.queryAllByRole("listitem")).toHaveLength(0);
  });
});
