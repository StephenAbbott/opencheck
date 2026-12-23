/** One path-to-the-top payload for the tests, with invented parties. */

import type { OwnershipPath, OwnershipPaths, PathParty } from "./ownershipPaths";

const party = (id: string, name: string, over: Partial<PathParty> = {}): PathParty => ({
  id, name, kind: "entity", detail: "Private limited company, United Kingdom",
  figure: null, nominee: null, ids: [id, `${id}-record`], ...over,
});
const link = { kind: "own", text: "owns 75–100% of", source: "UK Companies House, since 6 Apr 2016", also: null, note: null } as const;
const subject = { parties: [party("subject", "Target Ltd", { kind: "subject", ids: ["T"] })], more: 0, link: null };

export const LONG: OwnershipPath = {
  levels: [
    { parties: [party("p", "Ann Alder", { kind: "person", detail: null })], more: 0, link },
    { parties: [party("a", "Alpha Ltd")], more: 0, link },
    subject,
  ],
  end: { kind: "person", label: "Ends at a person", text: null },
  steps: 2, top: "Ann Alder", short: "Two steps up, through Alpha Ltd", kind: "own", source: "UK Companies House", notes: [],
};

export const SHORT: OwnershipPath = {
  levels: [
    {
      parties: [party("g", "Gulf PJSC")], more: 0,
      link: { kind: "accounts", text: "includes in its accounts", source: "GLEIF, no date given", also: null, note: "This is accounting, not ownership." },
    },
    subject,
  ],
  end: { kind: "not_looked_up", label: "Not looked up yet", text: "This check has not looked above this company." },
  steps: 1, top: "Gulf PJSC", short: "includes it in its accounts", kind: "accounts", source: "GLEIF", notes: [],
};

export const PATHS: OwnershipPaths = {
  template: 1, as_of: "2026-12-23", heading: "Two paths, up to two steps",
  paths: [LONG, SHORT], more_paths: 0, note: null, end: null,
};
