/** One `ownership_answer` payload for the tests, with invented parties. */

import type { OwnershipAnswer } from "./ownershipAnswer";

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
