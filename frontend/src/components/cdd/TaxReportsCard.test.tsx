/**
 * TaxReportsCard — the Taxplorer card on the Climate & ESG tab. Checked here:
 * nothing renders without a payload, each group links to its own page, and
 * the match strength and the note about it are always visible.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";

import { TaxReportsCard } from "./TaxReportsCard";
import type { TaxReportsPayload } from "../../lib/api";

const payload: TaxReportsPayload = {
  status: "found",
  reports: [
    { group: "FCC", parent: "Control Empresarial de Capitales", url: "https://www.taxplorer.eu/company/fcc/" },
    { group: "INMOCEMENTO", parent: "Control Empresarial de Capitales", url: "https://www.taxplorer.eu/company/inmocemento/" },
  ],
  match_basis: "legal name and country",
  matched_on: "2026-12-22",
  source_url: "https://www.taxplorer.eu/",
  summary: "Taxplorer has pages on two groups.",
};

describe("TaxReportsCard", () => {
  it("renders nothing without a payload", () => {
    const { container } = render(<TaxReportsCard payload={null} />);
    expect(container).toBeEmptyDOMElement();
  });

  it("links each group to its own page and says how it was matched", () => {
    render(<TaxReportsCard payload={payload} />);
    expect(screen.getByRole("link", { name: /^FCC:/ })).toHaveAttribute(
      "href",
      "https://www.taxplorer.eu/company/fcc/",
    );
    expect(screen.getByRole("link", { name: /^INMOCEMENTO:/ })).toHaveAttribute(
      "href",
      "https://www.taxplorer.eu/company/inmocemento/",
    );
    expect(screen.getByText("Possible match")).toBeInTheDocument();
    expect(screen.getByText(/Taxplorer publishes no LEI/)).toBeInTheDocument();
  });
});
