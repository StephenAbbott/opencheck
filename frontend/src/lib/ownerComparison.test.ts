import { describe, expect, it } from "vitest";

import { answerRows } from "./ownershipAnswer";
import { ANSWER, COMPARISON } from "./ownershipAnswerFixture";
import { citedHost, moreOwnersLabel, openedCells, tableRows } from "./ownerComparison";

const table = (comparison = COMPARISON) => tableRows(comparison, answerRows(ANSWER, []), []);

describe("tableRows", () => {
  it("keeps the bar's rows, order and colours, then the owners only another source names", () => {
    const { rows, more } = table();
    expect(rows.map((r) => r.label)).toEqual(["Alpha Bank", "Beta Bank", "Not settled by the ranges filed"]);
    expect(rows.every((r) => r.fill)).toBe(true);
    expect(more.map((r) => r.label)).toEqual(["Gamma Fund", "Delta Fund"]);
    expect(more.some((r) => r.fill)).toBe(false);
  });

  it("gives a part of the bar only its own source has that source's figure alone", () => {
    expect(table().rows[2].cells.map((c) => c.text)).toEqual(["25%", ""]);
  });

  it("puts a large owner only another source names after the bar's holders, never behind the fold", () => {
    const rowsWith = COMPARISON.rows.map((r) => (r.key === "w2" ? { ...r, large: true } : r));
    const { rows, more } = table({ ...COMPARISON, rows: rowsWith });
    expect(rows.map((r) => r.label)).toEqual(["Alpha Bank", "Beta Bank", "Delta Fund", "Not settled by the ranges filed"]);
    expect(more.map((r) => r.label)).toEqual(["Gamma Fund"]);
  });

  it("marks only the cells of an owner whose figures differ", () => {
    const { rows } = table();
    expect(rows[0].cells.map((c) => c.differs)).toEqual([true, true]);
    expect(rows[1].cells.map((c) => c.differs)).toEqual([false, false]);
  });
});

it("counts the owners below the table, and names the source only when it is one", () => {
  const { more } = table();
  expect(moreOwnersLabel(COMPARISON, more)).toBe("3 more owners named only by Wikidata");
  const both = more.map((r) => ({ ...r, cells: r.cells.map((c) => ({ ...c, named: true })) }));
  expect(moreOwnersLabel({ ...COMPARISON, more_rows: 0 }, both)).toBe("2 more owners");
});

it("opens only the cells whose source names the owner", () => {
  expect(openedCells(COMPARISON, [["t", "companies_house"], ["t", "wikidata"], ["gone", "wikidata"]])).toHaveLength(1);
});

it("names a cited document by its site", () => {
  expect(citedHost("https://www.example.org/a.pdf")).toBe("example.org");
  expect(citedHost("not a url")).toBe("not a url");
});
