import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { PaidSourceCards } from "./PaidSourceCards";

describe("PaidSourceCards", () => {
  it("renders nothing when no source is on demand or pending", () => {
    const { container } = render(
      <PaidSourceCards onDemand={[]} pending={{}} sourceNames={{}} busy={new Set()} onAsk={vi.fn()} />,
    );
    expect(container).toBeEmptyDOMElement();
  });

  it("offers Fetch for an on-demand source and asks it when pressed", () => {
    const onAsk = vi.fn();
    render(
      <PaidSourceCards
        onDemand={[{ source_id: "acme", source_name: "Acme Data" }]}
        pending={{}}
        sourceNames={{}}
        busy={new Set()}
        onAsk={onAsk}
      />,
    );
    expect(screen.getByRole("heading", { name: "Acme Data" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Fetch from Acme Data" }));
    expect(onAsk).toHaveBeenCalledWith("acme");
  });

  it("shows one card for a source that is both on demand and pending", () => {
    render(
      <PaidSourceCards
        onDemand={[{ source_id: "acme", source_name: "Acme Data" }]}
        pending={{ acme: { message: "ordered", retryAfterS: 60, polls: 1 } }}
        sourceNames={{ acme: "Acme Data" }}
        busy={new Set()}
        onAsk={vi.fn()}
      />,
    );
    expect(screen.getAllByRole("heading", { name: "Acme Data" })).toHaveLength(1);
    expect(screen.getByText("Ordered")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Check again" })).toBeInTheDocument();
  });

  it("asks nothing on a saved report", () => {
    render(
      <PaidSourceCards
        onDemand={[{ source_id: "acme", source_name: "Acme Data" }]}
        pending={{}}
        sourceNames={{}}
        busy={new Set()}
      />,
    );
    expect(screen.queryByRole("button")).toBeNull();
  });
});
