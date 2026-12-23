/** The path to the top, and how FullCheck puts it beside the graph. */
import { afterEach, describe, expect, it, vi } from "vitest";
import { render, renderHook, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { LONG, PATHS } from "../../lib/ownershipPathsFixture";

vi.mock("../../lib/api", () => ({
  BASE_URL: "",
  expandLayer: vi.fn(),
  fetchExpandSchemes: () => Promise.resolve(new Set<string>()),
  downloadNetwork: vi.fn(),
}));
vi.mock("../BODSGraph", () => ({
  default: ({ highlightPath, onSelect, selectedId }: {
    highlightPath?: { nodes: Set<string> } | null;
    onSelect: (id: string) => void;
    selectedId: string | null;
  }) => (
    <div data-testid="canvas" data-selected={selectedId ?? ""}>
      {highlightPath ? [...highlightPath.nodes].join(" ") : "all equal"}
      <button type="button" onClick={() => onSelect("recon:g")}>circle g</button>
    </div>
  ),
}));

import BodsGraphExplorer from "../BodsGraphExplorer";
import { useOwnershipPaths } from "../../hooks/useOwnershipPaths";
import PathToTop from "./PathToTop";

const entity = (id: string) => ({
  statementId: id, recordId: id, recordType: "entity",
  recordDetails: { entityType: { type: "registeredEntity" }, name: id }, source: { description: "GLEIF" },
});
const STATEMENTS = ["p", "a", "g", "T"].map(entity);
const ready = { paths: PATHS, updating: false, failed: false };
const explorer = (state: typeof ready | null = ready) =>
  render(<BodsGraphExplorer statements={STATEMENTS} fullCheck pathState={state} />);

const realMatchMedia = window.matchMedia;
afterEach(() => {
  window.matchMedia = realMatchMedia;
  vi.unstubAllGlobals();
});

describe("beside the graph", () => {
  it("reads as text from the owner down, with the other paths named", () => {
    explorer();
    const list = screen.getByRole("list", { name: "The path from Ann Alder down to the company you checked" });
    expect(within(list).getAllByRole("button").map((b) => b.textContent)).toEqual([
      "Ann Alder",
      "Alpha LtdPrivate limited company, United Kingdom",
      "Target LtdThe company you checked, Private limited company, United Kingdom",
    ]);
    expect(within(list).getAllByText("owns 75–100% of")).toHaveLength(2);
    expect(screen.getByRole("heading", { name: "1 more path" })).toBeInTheDocument();
    expect(screen.getByTestId("canvas")).toHaveTextContent("recon:p recon:a recon:T");
  });

  it("finds a pressed step in the graph", async () => {
    explorer();
    const step = screen.getByRole("button", { name: /^Alpha Ltd/ });
    await userEvent.click(step);
    expect(screen.getByTestId("canvas")).toHaveAttribute("data-selected", "recon:a");
    expect(step).toHaveAttribute("aria-pressed", "true");
  });

  it("opens the path of a circle pressed in the graph", async () => {
    explorer();
    await userEvent.click(screen.getByRole("button", { name: "circle g" }));
    expect(screen.getByRole("list", { name: /^The path from Gulf PJSC/ })).toBeInTheDocument();
    expect(screen.getByText("This is accounting, not ownership.")).toBeInTheDocument();
  });

  it("opens another path in place, and focus goes with it", async () => {
    explorer();
    await userEvent.click(screen.getByRole("button", { name: /^Gulf PJSC/ }));
    const list = screen.getByRole("list", { name: /^The path from Gulf PJSC/ });
    expect(document.activeElement).toContainElement(list);
    expect(screen.getByText(/Run FullCheck to look further up/)).toBeInTheDocument();
  });

  it("can draw everything equally", async () => {
    explorer();
    await userEvent.click(screen.getByRole("button", { name: "Show all equally" }));
    expect(screen.getByTestId("canvas")).toHaveTextContent("all equal");
    await userEvent.click(screen.getByRole("button", { name: "Show the path" }));
    expect(screen.getByTestId("canvas")).toHaveTextContent("recon:p recon:a recon:T");
  });

  it("leaves the graph as it was where there is no path to show", () => {
    explorer(null);
    expect(screen.queryByText("Path to the top")).toBeNull();
    expect(screen.queryByText("Whole network")).toBeNull();
    expect(screen.getByTestId("canvas")).toHaveTextContent("all equal");
  });
});

describe("on a phone", () => {
  it("puts the path first and the network one press away", async () => {
    window.matchMedia = ((q: string) => ({ matches: q.includes("max-width"), media: q })) as never;
    explorer();
    expect(screen.queryByTestId("canvas")).toBeNull();
    // Nothing to find yet, so a step is text and not a control.
    expect(screen.queryByRole("button", { name: /^Alpha Ltd/ })).toBeNull();
    const heading = screen.getByRole("heading", { name: "Path to the top" });
    const run = screen.getByRole("button", { name: /Run FullCheck/ });
    expect(heading.compareDocumentPosition(run) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await userEvent.click(screen.getByRole("button", { name: "Show the whole network" }));
    expect(screen.getByTestId("canvas")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /^Alpha Ltd/ })).toBeInTheDocument();
  });
});

describe("a step with many parties", () => {
  it("shows five and opens the rest", async () => {
    const many = Array.from({ length: 8 }, (_, n) => ({ ...LONG.levels[1].parties[0], id: `h${n}`, name: `Holder ${n}` }));
    const path = { ...LONG, levels: [{ ...LONG.levels[0], parties: many, more: 4 }, LONG.levels[2]] };
    render(
      <PathToTop state={{ ...ready, paths: { ...PATHS, paths: [path] } }} open={0} onOpen={() => {}} canRun nodes={new Map()} selectedNode={null} />,
    );
    expect(screen.queryByText("Holder 5")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Show the other 3" }));
    expect(screen.getByText("Holder 7")).toBeInTheDocument();
    expect(screen.getByText("4 more on this step, in the network.")).toBeInTheDocument();
  });
});

describe("useOwnershipPaths", () => {
  const grown = { ...PATHS, heading: "One path, five steps, then it stops" };
  const network = (over = {}) => ({ all: STATEMENTS, expanded: ["a"], busy: false, ...over });
  const answers = (ok: boolean) => {
    const f = vi.fn(() => Promise.resolve({ ok, status: ok ? 200 : 500, statusText: "", json: () => Promise.resolve(grown) }));
    vi.stubGlobal("fetch", f);
    return f;
  };
  const run = (over = {}, answer: typeof PATHS | null = PATHS, frozen = false) => {
    const net = network(over);
    const ids = ["T"];
    return renderHook(() => useOwnershipPaths({ answer, network: net, subjectIds: ids, frozen }));
  };

  it("keeps the lookup's own paths until the network grows", () => {
    const f = answers(true);
    expect(run({ expanded: [] }).result.current).toEqual(ready);
    expect(f).not.toHaveBeenCalled();
  });

  it("asks again once a run has finished, never during it", async () => {
    const f = answers(true);
    expect(run({ busy: true }).result.current.updating).toBe(true);
    expect(f).not.toHaveBeenCalled();
    const { result } = run();
    await waitFor(() => expect(result.current.paths?.heading).toBe(grown.heading));
    expect(f).toHaveBeenCalledTimes(1);
  });

  it("keeps the earlier path and says so when the new one cannot be had", async () => {
    answers(false);
    const { result } = run();
    await waitFor(() => expect(result.current.failed).toBe(true));
    expect(result.current.paths).toBe(PATHS);
  });

  it("never asks for a saved report", () => {
    const f = answers(true);
    expect(run({}, PATHS, true).result.current.paths).toBe(PATHS);
    expect(f).not.toHaveBeenCalled();
  });
});
