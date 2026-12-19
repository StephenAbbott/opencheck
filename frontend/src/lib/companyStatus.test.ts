import { describe, expect, it } from "vitest";

import type { AppointmentItem } from "./api";
import { companyStatusCounts, statusWords } from "./companyStatus";

const appt = (company_number: string, company_status: string | null, role = "director"): AppointmentItem => ({
  company_name: `Company ${company_number}`,
  company_number,
  company_status,
  role,
  appointed_on: null,
  resigned_on: null,
});

describe("companyStatusCounts", () => {
  it("counts each company once, in the register's own words, most common first", () => {
    const rows = [
      appt("1", "active"),
      appt("1", "active", "secretary"), // two roles, one company
      appt("2", "dissolved"),
      appt("3", "dissolved"),
      appt("4", "liquidation"),
      appt("5", "active"),
    ];
    expect(companyStatusCounts(rows)).toBe(
      "Company status on the register now, for these 5 companies: 2 active, 2 dissolved, 1 liquidation.",
    );
  });

  it("never says insolvent, and never calls anything a pattern", () => {
    const text = companyStatusCounts([appt("1", "dissolved"), appt("2", "liquidation")]) ?? "";
    expect(text).not.toMatch(/insolv|pattern|indicator|risk|suspic|shell/i);
  });

  it("keeps the register's code as words and accounts for a missing status", () => {
    expect(statusWords("insolvency-proceedings")).toBe("insolvency proceedings");
    expect(companyStatusCounts([appt("1", "voluntary-arrangement"), appt("2", null)])).toBe(
      "Company status on the register now, for these 2 companies: 1 status not given, 1 voluntary arrangement.",
    );
    expect(companyStatusCounts([appt("1", "dissolved")])).toBe(
      "Company status on the register now, for this company: 1 dissolved.",
    );
    // All active says nothing the rows' own "active" marks do not.
    expect(companyStatusCounts([appt("1", "active"), appt("2", "active")])).toBeNull();
    expect(companyStatusCounts([])).toBeNull();
  });
});
