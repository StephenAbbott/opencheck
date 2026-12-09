/**
 * DgcpContractsList — the Dominican DGCP card lists contracts and the
 * supplier register's actions. Checked here: each contract links to its
 * page, a cancelled contract says so, the footnote states OpenCheck's sum
 * and the match, a current debarment is marked, and an index that was not
 * read is said rather than shown as no actions.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";

import { DgcpContractsList } from "./SourceBucketCard";
import type { SourceHit } from "../../lib/api";

function contract(i: number, over: Record<string, unknown> = {}) {
  return {
    code: `MICM-2026-0000${i}`,
    process: `MICM-CCC-CP-2026-000${i}`,
    status: "Activo",
    award_status: "Adjudicado",
    awarded: `2026-10-${String(20 - i).padStart(2, "0")}`,
    currency: "DOP",
    value: 1_000_000 * (i + 1),
    description: `Servicio de telecomunicaciones ${i}`,
    buyer: "Ministerio de Industria, Comercio y Mipymes",
    url: `https://comunidad.comprasdominicana.gob.do/Public/Tendering/ContractNoticePhases/View?PPI=${i}`,
    ...over,
  };
}

function hit(raw: Record<string, unknown>): SourceHit {
  return {
    source_id: "dgcp_dominican",
    hit_id: "101001577",
    kind: "entity",
    name: "CLARO",
    summary: "",
    identifiers: {},
    is_stub: false,
    raw: {
      rnc: "101001577",
      rnc_display: "1-01-00157-7",
      matched_via: "rnc",
      totals: {
        contracts: 124,
        value_dop: 405941065,
        cancelled: 2,
        other_currency: 1,
        buyers: 34,
        first_date: "2016-03-01",
        last_date: "2026-10-20",
      },
      contracts: [contract(0)],
      actions: [],
      actions_read: true,
      truncated: false,
      ...raw,
    },
  } as SourceHit;
}

describe("DgcpContractsList", () => {
  it("links each contract and states the sum and the match", () => {
    render(<DgcpContractsList hit={hit({})} />);
    const link = screen.getByRole("link", { name: /Servicio de telecomunicaciones 0/ });
    expect(link.getAttribute("href")).toContain("comunidad.comprasdominicana.gob.do");
    expect(screen.getByText(/DOP 1,000,000/)).toBeTruthy();
    expect(screen.getByText(/DOP 405,941,065/)).toBeTruthy();
    expect(screen.getByText(/leaving out 2 cancelled/)).toBeTruthy();
    expect(screen.getByText(/counted, not converted/)).toBeTruthy();
    expect(screen.getByText(/Matched on the RNC 1-01-00157-7/)).toBeTruthy();
  });

  it("says a cancelled contract is cancelled", () => {
    render(<DgcpContractsList hit={hit({ contracts: [contract(0, { status: "Cancelado" })] })} />);
    expect(screen.getByText("cancelled")).toBeTruthy();
  });

  it("marks a current debarment and lists a suspension plainly", () => {
    render(
      <DgcpContractsList
        hit={hit({
          actions: [
            {
              kind: "debarment",
              start: "2025-01-10",
              until: null,
              resolution: "DGCP44-2025-000123",
              grounds: "false_documents",
              permanent: false,
              current: true,
            },
            { kind: "suspension", start: "2023-05-01", until: "2023-06-01", current: false },
          ],
        })}
      />,
    );
    expect(screen.getByText("current debarment")).toBeTruthy();
    expect(screen.getByText(/false or altered documents, resolution DGCP44-2025-000123/)).toBeTruthy();
    expect(screen.getAllByText(/suspended/).length).toBeGreaterThan(0);
  });

  it("says when the register's actions were not read", () => {
    render(<DgcpContractsList hit={hit({ actions_read: false })} />);
    expect(screen.getByText(/suspensions and debarments were not read/)).toBeTruthy();
  });

  it("names a register-number match", () => {
    render(<DgcpContractsList hit={hit({ matched_via: "register_number" })} />);
    expect(screen.getByText(/Matched on the register number GLEIF files/)).toBeTruthy();
  });

  it("renders nothing for another source", () => {
    const { container } = render(
      <DgcpContractsList hit={{ ...hit({}), source_id: "kimdis_greece" } as SourceHit} />,
    );
    expect(container.textContent).toBe("");
  });
});
