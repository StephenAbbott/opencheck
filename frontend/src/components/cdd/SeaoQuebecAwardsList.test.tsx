/**
 * SeaoQuebecAwardsList — the SEAO card lists the awards themselves, each
 * linked to its SEAO notice. Checked here: each award shows its buyer with
 * municipal or provincial, value, method and amendments; an award with no
 * published value says so; the values are said not to be money paid; and the
 * list expands past five.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { SeaoQuebecAwardsList } from "./SourceBucketCard";
import type { SourceHit } from "../../lib/api";

const NOTICE = "https://seao.gouv.qc.ca/avis-resultat-recherche/consulter?ItemId=";

function award(i: number, over: Record<string, unknown> = {}) {
  return {
    key: `ocds-ec9k95-${i}/${i}`,
    url: `${NOTICE}0000000${i}-0000-0000-0000-000000000000`,
    awarded: `2026-10-${String(28 - i).padStart(2, "0")}`,
    buyer: "Ville de Laval",
    buyer_kind: "Municipal",
    title: `Installation de porte-fusibles ${i}`,
    value_cad: 1000 * (i + 1),
    method: "Direct award (gré à gré)",
    category: "Goods",
    amendments: 0,
    other_suppliers: 0,
    ...over,
  };
}

function hit(awards: unknown[]): SourceHit {
  return {
    source_id: "seao_quebec",
    hit_id: "8811141181",
    kind: "entity",
    name: "HYDRO-QUÉBEC",
    summary: "",
    identifiers: {},
    is_stub: false,
    raw: {
      neq: "8811141181",
      supplier: { awards: 301, value_cad: 169383123, first_date: "2017-02-08", no_value: 1, amended: 2 },
      awards,
      link: "https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao",
    },
  } as SourceHit;
}

describe("SeaoQuebecAwardsList", () => {
  it("shows the buyer, value, method and amendments, linked to the notice", () => {
    render(<SeaoQuebecAwardsList hit={hit([award(0, { amendments: 2 })])} />);
    const meta = screen.getByText(/Ville de Laval/).textContent ?? "";
    expect(meta).toContain("Ville de Laval (municipal)");
    expect(meta).toContain("CAD 1,000");
    expect(meta).toContain("Direct award (gré à gré)");
    expect(meta).toContain("2 amendments");
    const notice = screen.getByRole("link", { name: /Installation de porte-fusibles 0/ });
    expect(notice.getAttribute("href")).toContain(NOTICE);
    expect(screen.getByText(/301 awards since 2017/)).toBeTruthy();
    expect(screen.getByText(/not money paid/)).toBeTruthy();
    expect(screen.getByText(/2 contracts were amended/)).toBeTruthy();
  });

  it("says when an award was published with no value", () => {
    render(<SeaoQuebecAwardsList hit={hit([award(0, { value_cad: null })])} />);
    expect(screen.getByText(/Ville de Laval/).textContent).toContain("no value published");
  });

  it("shows five awards, then the rest on request", async () => {
    render(<SeaoQuebecAwardsList hit={hit(Array.from({ length: 8 }, (_, i) => award(i)))} />);
    expect(screen.getAllByText(/Installation de porte-fusibles/)).toHaveLength(5);
    await userEvent.click(screen.getByRole("button"));
    expect(screen.getAllByText(/Installation de porte-fusibles/)).toHaveLength(8);
  });

  it("renders nothing with no awards", () => {
    const { container } = render(<SeaoQuebecAwardsList hit={hit([])} />);
    expect(container.textContent).toBe("");
  });
});
