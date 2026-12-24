/**
 * The two lists a person check gives records that may be one person (21 Dec
 * 2026). The page read "companies_house and companies_house describe the same
 * record — matched on shared identifier name = andrew stewart mackenzie": raw
 * ids, one source named twice, and a name presented as an identity.
 */
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";

import type { CrossSourceLink, PersonCheckResponse } from "../../lib/api";
import { setSourceNames } from "../../lib/vocab";
import { CheckResult } from "./BackgroundCheckPanel";

const hit = (source_id: string, hit_id: string, name = "Andrew Stewart MACKENZIE") => ({
  source_id,
  hit_id,
  name,
});

const nameLink: CrossSourceLink = {
  key: "name",
  key_value: "andrew stewart mackenzie",
  confidence: "possible",
  hits: [hit("companies_house", "a"), hit("companies_house", "b")],
};
const qidLink = (...sources: string[]): CrossSourceLink => ({
  key: "wikidata_qid",
  key_value: "Q15042554",
  confidence: "strong",
  hits: sources.map((s, i) => hit(s, `${s}-${i}`)),
});

function show(links: CrossSourceLink[], matches: PersonCheckResponse["matches"] = []) {
  render(
    <CheckResult
      fetchedAt="2026-12-21T12:00:00Z"
      result={{
        query: "ANDREW STEWART MACKENZIE",
        birth_year: null,
        matches,
        risk_signals: [],
        weak_match_count: 0,
        sources: [],
        caveats: [],
        cross_source_links: links,
      }}
    />,
  );
}

const itemsUnder = (heading: string) =>
  within(screen.getByText(heading).parentElement!)
    .getAllByRole("listitem")
    .map((li) => li.textContent);

describe("records that may be one person", () => {
  beforeEach(() =>
    setSourceNames({
      companies_house: "UK Companies House",
      opensanctions: "OpenSanctions",
      wikidata: "Wikidata",
    }),
  );
  afterEach(() => setSourceNames({}));

  it("words a name match as possible, naming the source once", () => {
    show([nameLink]);
    expect(itemsUnder("Possibly the same person")).toEqual([
      "2 UK Companies House records may describe the same person: the names agree, but no shared identifier confirms it.",
    ]);
    expect(screen.queryByText("Same person across sources")).toBeNull();
    expect(document.body.textContent).not.toMatch(/companies_house|andrew stewart mackenzie/);
  });

  it("names the sources and the identifier two records share", () => {
    show([qidLink("opensanctions", "wikidata")]);
    expect(itemsUnder("Same person across sources")).toEqual([
      "OpenSanctions and Wikidata describe the same person: each gives the Wikidata QID Q15042554.",
    ]);
    expect(screen.queryByText("Possibly the same person")).toBeNull();
  });

  it("counts the records of a source that has more than one beside another", () => {
    show([qidLink("opensanctions", "opensanctions", "wikidata")]);
    expect(itemsUnder("Same person across sources")[0]).toMatch(
      /^OpenSanctions \(2 records\) and Wikidata describe the same person/,
    );
  });

  it("says a same-name record with another birth year is a weaker match", async () => {
    show(
      [],
      [
        {
          hit: {
            ...hit("companies_house", "a"),
            kind: "person",
            summary: "2 appointment(s) · born 1956",
            identifiers: {},
            raw: {},
            is_stub: false,
          },
          name_score: 1,
          birth_year_checked: true,
          birth_year_compatible: false,
          match_level: "weak",
          strong: false,
        },
      ],
    );
    expect(screen.queryByText("Strong matches")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /1 weaker match .*different birth year/ }));
    const pill = screen.getByText(/birth year differs/);
    expect(pill.textContent).toMatch(/^weaker match · 100%/);
    expect(pill.textContent).not.toMatch(/threshold/);
  });

  it("does not call one record the same person, and keeps its QID on the match", () => {
    show(
      [qidLink("wikidata")],
      [
        {
          hit: {
            ...hit("wikidata", "Q15042554", "Andrew Mackenzie"),
            kind: "person",
            summary: "Scottish businessman",
            identifiers: { wikidata_qid: "Q15042554" },
            raw: {},
            is_stub: false,
          },
          name_score: 1,
          birth_year_checked: false,
          birth_year_compatible: null,
          match_level: "same_name",
          strong: false,
        },
      ],
    );
    // An exact name with no birth year compared is a name match, not a strong
    // one, and it is not said to differ on a year nobody compared.
    expect(screen.queryByText("Strong matches")).toBeNull();
    expect(itemsUnder("Name matches only")).toHaveLength(1);
    expect(screen.getByText(/^same name · 100%/).textContent).not.toMatch(/birth year/);
    expect(screen.queryByText("Same person across sources")).toBeNull();
    expect(screen.getByRole("link", { name: "Wikidata QID Q15042554" })).toHaveAttribute(
      "href",
      "https://www.wikidata.org/wiki/Q15042554",
    );
  });
});
