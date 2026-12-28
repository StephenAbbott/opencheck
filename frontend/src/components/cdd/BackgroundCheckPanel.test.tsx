/**
 * Phase 203 — the tick on a BackgroundCheck card, and the sentence beside it.
 *
 * `lib/identityVerification.test.ts` pins what the sentence says and
 * `lib/backgroundCheck.test.ts` which record a merged row keeps. What only
 * rendering can show: the card that carries the tick also carries the words
 * (the tick is `aria-hidden`, so a card with a tick and no sentence would say
 * nothing to a screen reader and nothing a sighted reader can check), and a
 * card without the annotation says nothing about verification at all.
 */
import { describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";

const statements = [
  { statementId: "co", recordType: "entity", recordDetails: { name: "EXAMPLE PLC" } },
  {
    statementId: "p-acsp",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "VERIFIED, Alex" }] },
    source: { description: "UK Companies House" },
    annotations: [
      {
        statementPointerTarget: "/recordDetails",
        motivation: "commenting",
        identityVerification: {
          status: "verified",
          route: "authorisedCorporateServiceProvider",
          verifiedBy: { name: "EXAMPLE LLP ACSP" },
          identityVerifiedOn: "2025-07-28",
        },
      },
    ],
  },
  {
    statementId: "p-none",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "PENDING, Robin" }] },
    source: { description: "UK Companies House" },
  },
  {
    statementId: "p-late",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "LATE, Lee" }] },
    source: { description: "UK Companies House" },
    annotations: [
      {
        statementPointerTarget: "/recordDetails",
        motivation: "commenting",
        identityVerification: {
          status: "overdue",
          overdueRoles: 1,
          earliestVerificationStatementDueOn: "2026-01-14",
        },
      },
    ],
  },
  ...["p-acsp", "p-none", "p-late"].map((p) => ({
    statementId: `r-${p}`,
    recordType: "relationship",
    recordDetails: { interestedParty: p, subject: "co", interests: [{ type: "seniorManagingOfficial" }] },
    source: { description: "UK Companies House" },
  })),
  {
    statementId: "p-gone",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "Pat Unlisted" }] },
    source: { description: "Wikidata" },
  },
  {
    statementId: "r-gone",
    recordType: "relationship",
    recordDetails: {
      interestedParty: "p-gone",
      subject: "co",
      interests: [{ type: "seniorManagingOfficial", details: "board member" }],
    },
    source: { description: "Wikidata" },
    annotations: [
      {
        statementPointerTarget: "/recordDetails/interests/0",
        motivation: "commenting",
        description: "Not confirmed as current by the register: Wikidata gives no end date.",
      },
    ],
  },
  {
    statementId: "p-open",
    recordType: "person",
    recordDetails: { personType: "knownPerson", names: [{ fullName: "Sam Undated" }] },
    source: { description: "Wikidata" },
  },
  {
    statementId: "r-open",
    recordType: "relationship",
    recordDetails: {
      interestedParty: "p-open",
      subject: "co",
      interests: [{ type: "seniorManagingOfficial", details: "chief executive officer" }],
    },
    source: { description: "Wikidata" },
    annotations: [
      {
        statementPointerTarget: "/recordDetails/interests/0",
        motivation: "commenting",
        description: "Wikidata records no end date for this role.",
      },
    ],
  },
];

vi.mock("../../lib/api", () => ({
  lookup: () => Promise.resolve({ bods: statements }),
  personCheck: vi.fn(),
  personAppointments: vi.fn(),
  personPositions: vi.fn(),
}));

import BackgroundCheckPanel from "./BackgroundCheckPanel";

describe("BackgroundCheck identity verification", () => {
  it("puts the sentence on the verified person's card and nowhere else", async () => {
    render(<BackgroundCheckPanel lei="213800EXAMPLE0000000" legalName="EXAMPLE PLC" />);
    const sentence = await screen.findByText(
      "Identity verified with Companies House through EXAMPLE LLP ACSP on 28 July 2025."
    );
    expect(sentence.closest("div")!.textContent).toContain("VERIFIED, Alex");
    expect(screen.getAllByText(/Identity verified/)).toHaveLength(1);
    expect(screen.getByText("PENDING, Robin").closest("div")!.textContent).not.toMatch(/verif/i);
  });

  // The early-filing ticket (16 Dec 2026): an overdue statement is said in
  // words on the card of the officer concerned, with no tick and no warning.
  it("says an overdue statement on that person's card only", async () => {
    render(<BackgroundCheckPanel lei="213800EXAMPLE0000000" legalName="EXAMPLE PLC" />);
    const sentence = await screen.findByText(
      "Companies House shows no identity verification statement for one role; it was due on 14 Jan 2026."
    );
    expect(sentence.closest("div")!.textContent).toContain("LATE, Lee");
    expect(screen.getAllByText(/no identity verification statement/)).toHaveLength(1);
    expect(sentence.closest("div")!.textContent).not.toMatch(/Identity verified/);
  });
});

describe("BackgroundCheck former connections", () => {
  it("keeps a board member the register does not name out of the current list", async () => {
    render(<BackgroundCheckPanel lei="213800EXAMPLE0000000" legalName="EXAMPLE PLC" />);
    const toggle = await screen.findByRole("button", {
      name: /Show 1 former connection \(roles that have ended or that the register does not confirm\)/,
    });
    expect(screen.queryByText("Pat Unlisted")).toBeNull();
    fireEvent.click(toggle);
    expect(screen.getByText("Pat Unlisted")).toBeTruthy();
    expect(screen.getByText("(not confirmed as current)")).toBeTruthy();
  });
});

describe("BackgroundCheck roles with no end date on Wikidata", () => {
  it("shows them in the open, under their own heading, and does not count them as current", async () => {
    render(<BackgroundCheckPanel lei="213800EXAMPLE0000000" legalName="EXAMPLE PLC" />);
    expect(await screen.findByText("3 current connections, 1 with no end date")).toBeTruthy();
    const heading = screen.getByRole("heading", { name: "No end date on Wikidata (1)" });
    expect(heading.parentElement!.textContent).toContain("Sam Undated");
    expect(screen.getByText("(Wikidata records no end date)")).toBeTruthy();
  });
});
