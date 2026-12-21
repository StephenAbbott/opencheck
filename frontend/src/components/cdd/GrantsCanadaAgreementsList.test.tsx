/**
 * GrantsCanadaAgreementsList — the federal funding card lists the agreements
 * themselves, each linked to its record on open.canada.ca. Checked here: each
 * agreement shows its department, value, program, dates in the house style
 * and kind; one with no published value says so; names that differ from the
 * company's are given; the list expands past five; and a report saved before
 * the list existed (a count where the list now is) renders nothing.
 */
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { GrantsCanadaAgreementsList } from "./SourceBucketCard";
import type { SourceHit } from "../../lib/api";

const RECORD = "https://search.open.canada.ca/grants/record/";

function agreement(i: number, over: Record<string, unknown> = {}) {
  return {
    key: `eccc,A-${i}`,
    url: `${RECORD}eccc%2CA-${i}%2Ccurrent`,
    title: `Wetland conservation ${i}`,
    program: "Habitat Stewardship Program",
    department: "Environment and Climate Change Canada",
    type: "Contribution",
    value_cad: 1000 * (i + 1),
    start: "2026-04-20",
    end: "2026-08-29",
    amendments: 0,
    ...over,
  };
}

function hit(agreements: unknown, over: Record<string, unknown> = {}): SourceHit {
  return {
    source_id: "grants_canada",
    hit_id: "118888957",
    kind: "entity",
    name: "DUCKS UNLIMITED CANADA",
    summary: "",
    identifiers: {},
    is_stub: false,
    raw: {
      bn: "118888957",
      recipient: {
        agreements: 109,
        value_cad: 15210193,
        first_start: "2009-04-01",
        no_value: 1,
        names: ["Ducks Unlimited Canada"],
      },
      agreements,
      names_agree: true,
      link: "https://open.canada.ca/data/en/dataset/432527ab-7aac-45b5-81d6-7597107a7013",
      ...over,
    },
  } as SourceHit;
}

describe("GrantsCanadaAgreementsList", () => {
  it("shows department, value, program, dates and kind, linked to the record", () => {
    render(<GrantsCanadaAgreementsList hit={hit([agreement(0, { amendments: 2 })])} />);
    const meta = screen.getByText(/Environment and Climate Change Canada/).textContent ?? "";
    expect(meta).toContain("CAD 1,000");
    expect(meta).toContain("Habitat Stewardship Program");
    expect(meta).toContain("20 Apr 2026 to 29 Aug 2026");
    expect(meta).toContain("2 amendments");
    expect(meta).toContain("contribution");
    const record = screen.getByRole("link", { name: /Wetland conservation 0/ });
    expect(record.getAttribute("href")).toBe(`${RECORD}eccc%2CA-0%2Ccurrent`);
    expect(screen.getByText(/109 agreements since 2009/)).toBeTruthy();
    expect(screen.getByText(/CAD 15,210,193/)).toBeTruthy();
    expect(screen.getByText(/not money paid/)).toBeTruthy();
    expect(screen.queryByText(/differ from the company/)).toBeNull();
  });

  it("says when an agreement has no published value or no end date", () => {
    render(<GrantsCanadaAgreementsList hit={hit([agreement(0, { value_cad: null, end: null })])} />);
    const meta = screen.getByText(/Environment and Climate Change Canada/).textContent;
    expect(meta).toContain("no value published");
    expect(meta).toContain("from 20 Apr 2026");
  });

  it("gives the names entered when none agrees with the company's", () => {
    render(
      <GrantsCanadaAgreementsList
        hit={hit([agreement(0)], {
          names_agree: false,
          recipient: { agreements: 1, value_cad: 1000, names: ["AMI JUNIOR NISSAN"] },
        })}
      />,
    );
    expect(screen.getByText(/differ from the company's: AMI JUNIOR NISSAN/)).toBeTruthy();
  });

  it("shows five agreements, then the rest on request", async () => {
    render(
      <GrantsCanadaAgreementsList hit={hit(Array.from({ length: 12 }, (_, i) => agreement(i)))} />,
    );
    expect(screen.getAllByText(/Wetland conservation/)).toHaveLength(5);
    await userEvent.click(screen.getByRole("button", { name: /7 more agreements/ }));
    expect(screen.getAllByText(/Wetland conservation/)).toHaveLength(12);
  });

  it("renders nothing with no list, as in a report saved before it existed", () => {
    const { container } = render(<GrantsCanadaAgreementsList hit={hit(109)} />);
    expect(container.textContent).toBe("");
  });
});
