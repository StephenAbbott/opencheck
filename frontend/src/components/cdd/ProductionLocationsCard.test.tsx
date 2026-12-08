/**
 * ProductionLocationsCard — the Open Supply Hub card on the Climate & ESG
 * tab. Checked here: nothing renders without a payload, each OS ID links to
 * its Open Supply Hub profile, the note saying a parent link is not
 * ownership is always visible, and the list expands past twenty.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { ProductionLocationsCard } from "./ProductionLocationsCard";
import type { ProductionLocationsPayload } from "../../lib/api";

function payload(n: number): ProductionLocationsPayload {
  const locations = Array.from({ length: n }, (_, i) => {
    const os_id = `CN2023001A${String(i).padStart(5, "0")}`;
    return { os_id, level: i === 0 ? ("parent" as const) : ("site" as const), url: `https://opensupplyhub.org/facilities/${os_id}` };
  });
  return {
    status: "found",
    total: n,
    site: n - 1,
    parent: 1,
    locations,
    file_name: null,
    as_of: "2026-11-23",
    source_url: "https://www.gleif.org/en/lei-data/lei-mapping/download-osid-to-lei-relationship-files",
    summary: "Open Supply Hub links some production locations to this LEI.",
  };
}

describe("ProductionLocationsCard", () => {
  it("renders nothing without a payload", () => {
    const { container } = render(<ProductionLocationsCard payload={null} />);
    expect(container).toBeEmptyDOMElement();
  });

  it("links each OS ID and keeps the note visible", () => {
    render(<ProductionLocationsCard payload={payload(3)} />);
    const link = screen.getByRole("link", { name: "CN2023001A00001" });
    expect(link).toHaveAttribute("href", "https://opensupplyhub.org/facilities/CN2023001A00001");
    expect(screen.getByText(/it is not a statement of ownership/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /OS ID to LEI mapping by GLEIF and Open Supply Hub/ })).toBeInTheDocument();
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("expands past twenty", async () => {
    render(<ProductionLocationsCard payload={payload(24)} />);
    const osLinks = () => screen.getAllByRole("link").filter((a) => a.textContent?.startsWith("CN"));
    expect(osLinks()).toHaveLength(20);
    await userEvent.click(screen.getByRole("button", { name: "Show all 24 locations" }));
    expect(osLinks()).toHaveLength(24);
  });
});
