/** One `ownership_answer` payload for the tests, with invented parties. */

import type { ComparisonCell, ComparisonRow, OwnerComparison } from "./ownerComparison";
import type { OwnershipAnswer } from "./ownershipAnswer";

const cell = (source_id: string, name: string, text: string, sentence: string, over: Partial<ComparisonCell> = {}): ComparisonCell => ({
  source_id, named: true, name, text, sentence, since: null, record_date: null, statement_ids: [], cites: [], ...over,
});
const none = (source_id: string, text = "not named"): ComparisonCell => ({ source_id, named: false, text });
const row = (key: string, label: string, cells: ComparisonCell[], over: Partial<ComparisonRow> = {}): ComparisonRow => ({
  key, party: key, kind: "entity", label, country: null, nominee: null, matched_by: null, differs: false, ids: [key], cells, ...over,
});

/** Two sources that differ about Alpha Bank; two owners only the second names. */
export const COMPARISON: OwnerComparison = {
  columns: [
    { id: "companies_house", label: "UK Companies House", short: "UK Companies House", official: true, dated: "record dated 16 May 2016" },
    { id: "wikidata", label: "Wikidata", short: "Wikidata", official: false, dated: "no date given" },
  ],
  rows: [
    row("m", "Alpha Bank", [
      cell("companies_house", "Alpha Bank", "50–75%", "Alpha Bank owns 50–75% of it.", { record_date: "2016-05-16", statement_ids: ["s1"] }),
      cell("wikidata", "Alpha Bank", "20%", "Alpha Bank owns 20% of it.", { since: "2019-02-01", cites: ["https://www.example.org/report.pdf"] }),
    ], { differs: true, matched_by: "name", ids: ["m", "m2"] }),
    row("t", "Beta Bank", [cell("companies_house", "Beta Bank", "25–50%", "Beta Bank owns 25–50% of it."), none("wikidata")]),
    row("w1", "Gamma Fund", [none("companies_house"), cell("wikidata", "Gamma Fund", "4%", "Gamma Fund owns 4% of it.")]),
    row("w2", "Delta Fund", [none("companies_house"), cell("wikidata", "Delta Fund", "3%", "Delta Fund owns 3% of it.")]),
  ],
  more_rows: 1,
  others: [{ source_id: "opensanctions", label: "OpenSanctions", text: "names no owner" }],
  summary: "Wikidata differs on one figure",
  difference: { text: "The two sources give different figures for Alpha Bank.", cells: [["m", "companies_house"], ["m", "wikidata"]] },
  why: "OpenCheck shows both figures and does not choose between them.",
  statements: { s1: { statementId: "s1", recordType: "relationship" } },
};

export const ANSWER: OwnershipAnswer = {
  template: 1,
  as_of: "2026-12-23",
  case: "holders",
  sentence: "Two companies registered in Iran own it: Alpha Bank (50–75%) and Beta Bank (25–50%).",
  said_by: "companies_house",
  source: { id: "companies_house", label: "UK Companies House", official: true, dated: "record dated 16 May 2016" },
  holders: [
    { party: "m", name: "Alpha Bank", kind: "entity", country: "IR", text: "50–75%", minimum: 50, maximum: 75, route: null, nominee: null, declared: false, ids: ["m", "m2"] },
    { party: "t", name: "Beta Bank", kind: "entity", country: "IR", text: "25–50%", minimum: 25, maximum: 50, route: null, nominee: null, declared: false, ids: ["t"] },
  ],
  more_holders: 0,
  bar: [
    { kind: "holder", label: "Alpha Bank", party: "m", text: "50–75%", width: 50 },
    { kind: "holder", label: "Beta Bank", party: "t", text: "25–50%", width: 25 },
    { kind: "range", label: "Not settled by the ranges filed", party: null, text: "25%", width: 25 },
  ],
  diagram: null,
  people: "No source read names a beneficial owner.",
  reach: { complete: false, text: "Stops at Alpha Bank and Beta Bank: no source read names their owners." },
  notes: [],
};
