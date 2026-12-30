import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { AmlrAnswer } from "../../lib/ownershipAnswer";
import { AmlrSection } from "./AmlrSection";

afterEach(cleanup);

const amlr = (over: Partial<AmlrAnswer> = {}): AmlrAnswer => ({
  heading: "Under the EU AML Regulation",
  applies_from: "2027-07-10",
  in_force: false,
  sentence: "The Regulation's tests, which apply from 10 July 2027, reach one person in the records read.",
  groups: [
    {
      key: "control", title: "Reached through control", article: "53 and 54", more: 0, note: null,
      people: [{ party: "a", name: "Ada Invented", kind: "person", detail: "Controls Holdco, UK Companies House", uncertain: true }],
    },
    {
      key: "managers", title: "Senior managers, not beneficial owners", article: "63(4)", more: 3,
      note: "The register does not say which of them are executive.",
      people: [{ party: "b", name: "Bo Invented", kind: "person", detail: "Director since 1 Jan 2020", uncertain: false }],
    },
  ],
  note: "OpenCheck does not decide who a beneficial owner is.",
  ...over,
});

describe("AmlrSection", () => {
  it("puts each person under one heading that names its article", () => {
    render(<AmlrSection amlr={amlr()} />);
    const control = screen.getByRole("heading", { level: 3, name: /Reached through control \(Articles 53 and 54\)/ });
    expect(within(control.parentElement as HTMLElement).getAllByRole("listitem")).toHaveLength(1);
    expect(control.parentElement).toHaveTextContent("Ada Invented (possible)");
  });

  it("counts the people it does not list, and keeps a group's note", () => {
    render(<AmlrSection amlr={amlr()} />);
    const group = screen.getByRole("heading", { level: 3, name: /not beneficial owners/ }).parentElement as HTMLElement;
    expect(within(group).getByText("and 3 more")).toBeInTheDocument();
    expect(group).toHaveTextContent("does not say which of them are executive");
  });

  it("shows three people, with the rest behind Show more", () => {
    const people = Array.from({ length: 10 }, (_, i) => ({
      party: `p${i}`, name: `Person ${i}`, kind: "person" as const, detail: "Founder", uncertain: false,
    }));
    render(<AmlrSection amlr={amlr({ groups: [{ key: "positions", title: "Positions", article: "57", people, more: 2, note: null }] })} />);
    expect(screen.getAllByRole("listitem").map((li) => li.textContent)).toEqual([
      "Person 0Founder", "Person 1Founder", "Person 2Founder",
    ]);
    const button = screen.getByRole("button", { name: /^Show more \(9\)\s*: Positions$/ });
    expect(button).toHaveAttribute("aria-expanded", "false");
    fireEvent.click(button);
    expect(screen.getAllByRole("listitem")).toHaveLength(11);
    expect(screen.getByText("and 2 more")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /^Show less\s*: Positions$/ }));
    expect(screen.getAllByRole("listitem")).toHaveLength(3);
  });

  it("has no button for three people or fewer", () => {
    render(<AmlrSection amlr={amlr()} />);
    expect(screen.queryByRole("button", { name: /Show more/ })).toBeNull();
  });

  it("is one sentence and no list when nobody is reached", () => {
    render(<AmlrSection amlr={amlr({ groups: [] })} />);
    expect(screen.queryAllByRole("listitem")).toHaveLength(0);
    expect(screen.getByText(/reach one person/)).toBeInTheDocument();
  });
});
