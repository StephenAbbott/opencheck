/**
 * BgPpaContractsList — the CAIS EOP card lists the contracts themselves, the
 * way the Compras.gov.br card lists its awards. Checked here: each contract
 * shows its buyer, value in the currency published, signing day and
 * procedure, and links the procurement's page; a shared contract says the
 * value is the whole contract's; the totals are said per currency and never
 * added; and the list expands past five.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { BgPpaContractsList } from "./SourceBucketCard";
import type { SourceHit } from "../../lib/api";

function contract(i: number, over: Record<string, unknown> = {}) {
  return {
    key: `27295${i}`,
    signed: `2026-11-${String(28 - i).padStart(2, "0")}`,
    buyer: "ОБЩИНА ПРИМОРСКО",
    title: `Доставка на горива ${i}`,
    value: 1000 * (i + 1),
    currency: "EUR",
    procedure: "Open procedure",
    url: `https://app.eop.bg/today/28058${i}`,
    ted: false,
    eu_funded: false,
    other_suppliers: 0,
    ...over,
  };
}

function hit(contracts: unknown[], over: Record<string, unknown> = {}): SourceHit {
  return {
    source_id: "bg_ppa",
    hit_id: "831913775",
    kind: "entity",
    name: "PARAFLOW COMMUNICATIONS",
    summary: "",
    identifiers: {},
    is_stub: false,
    raw: {
      eik: "831913775",
      supplier: {
        contracts: 214,
        value_bgn: 12345678,
        value_eur: 98765,
        first_date: "2020-03-02",
        no_value: 2,
      },
      contracts,
      link: "https://app.eop.bg/today/reporting/open-data",
      ...over,
    },
  } as SourceHit;
}

describe("BgPpaContractsList", () => {
  it("shows the buyer, value with its currency, signing day and procedure", () => {
    render(<BgPpaContractsList hit={hit([contract(0)])} />);
    const meta = screen.getByText(/ОБЩИНА ПРИМОРСКО/).textContent ?? "";
    expect(meta).toContain("EUR 1,000");
    expect(meta).toContain("signed 28 Nov 2026");
    expect(meta).toContain("Open procedure");
    expect(meta).not.toContain("shared with");
    expect(screen.getByText(/214 contracts since 2020/)).toBeTruthy();
    expect(screen.getByText(/BGN 12,345,678 and EUR 98,765/)).toBeTruthy();
    expect(screen.getByText(/never added together/)).toBeTruthy();
    expect(screen.getByText(/2 contracts were published with no value/)).toBeTruthy();
  });

  it("links each contract's procurement page, and says a shared value is whole", () => {
    render(
      <BgPpaContractsList
        hit={hit([contract(0, { other_suppliers: 2, currency: "BGN", eu_funded: true })])}
      />,
    );
    const meta = screen.getByText(/ОБЩИНА ПРИМОРСКО/).textContent ?? "";
    expect(meta).toContain("BGN 1,000");
    expect(meta).toContain("EU-funded");
    expect(meta).toContain("shared with 2 other suppliers (whole contract value)");
    const link = screen.getByRole("link", { name: /Доставка на горива 0/ });
    expect(link.getAttribute("href")).toBe("https://app.eop.bg/today/280580");
  });

  it("says a framework agreement's value is the agreement's and left out of the totals", () => {
    render(
      <BgPpaContractsList
        hit={hit([contract(0, { framework: true, other_suppliers: 15, value: 2555702419, currency: "BGN" })], {
          supplier: { contracts: 3, value_bgn: 500, framework: 1, first_date: "2025-01-02" },
        })}
      />,
    );
    const meta = screen.getByText(/ОБЩИНА ПРИМОРСКО/).textContent ?? "";
    expect(meta).toContain("framework agreement (the agreement's value, not in the totals)");
    expect(meta).toContain("with 15 other suppliers");
    expect(meta).not.toContain("whole contract value");
    expect(screen.getByText(/1 framework agreement is counted but not summed/)).toBeTruthy();
  });

  it("shows five and expands to the rest", async () => {
    const all = [0, 1, 2, 3, 4, 5, 6].map((i) => contract(i));
    render(<BgPpaContractsList hit={hit(all)} />);
    expect(screen.getAllByText(/^contract$/)).toHaveLength(5);
    await userEvent.click(screen.getByRole("button"));
    expect(screen.getAllByText(/^contract$/)).toHaveLength(7);
  });

  it("renders nothing for another source", () => {
    const other = { ...hit([contract(0)]), source_id: "compras_gov_br" } as SourceHit;
    const { container } = render(<BgPpaContractsList hit={other} />);
    expect(container.innerHTML).toBe("");
  });
});
