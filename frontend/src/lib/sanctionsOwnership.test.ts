/**
 * sanctionsOwnership (Phase 342) — the table rows, notes and FullCheck band
 * line, read from two signals the backend emits
 * (`sanctionsOwnershipFixture.json`, pinned by
 * `backend/tests/test_sanctions_ownership_phase342.py`).
 */
import { describe, expect, it } from "vitest";

import fixture from "./sanctionsOwnershipFixture.json";
import type { RiskSignal } from "./api";
import {
  RESULT_WORDS,
  sanctionsOwnershipBandNote,
  sanctionsOwnershipText,
  sanctionsOwnershipRows,
  sanctionsOwnershipSignal,
} from "./sanctionsOwnership";

const meets = fixture.meets as unknown as RiskSignal;
const possible = fixture.possible as unknown as RiskSignal;
const control = fixture.control as unknown as RiskSignal;
const canadaVotes = fixture.canada_votes as unknown as RiskSignal;

describe("sanctionsOwnership", () => {
  it("lists every regime side by side, with the caught company and who holds it", () => {
    const rows = sanctionsOwnershipRows(meets);
    expect(rows.map((r) => r.regime)).toEqual(["OFAC (US)", "EU", "UK", "Canada"]);
    expect(rows[0].resultWords).toBe(RESULT_WORDS.meets);
    expect(rows[0].holding).toBe("50%");
    expect(rows[0].holders).toBe("Holding A 50% (caught company: held by Designated P 60%)");
    expect(rows[1].result).toBe("no_designated_holder");
  });

  it("marks a result that a name-only match would change", () => {
    const [ofac] = sanctionsOwnershipRows(possible);
    expect(possible.kind).toBe("context");
    expect(ofac.result).toBe("not_met");
    expect(ofac.ifConfirmed).toBe(true);
  });

  it("shows Canada's votes limb in the holding and the holder", () => {
    const ca = sanctionsOwnershipRows(canadaVotes).find((r) => r.regime === "Canada");
    expect(ca?.result).toBe("meets");
    expect(ca?.holding).toBe("55% of the voting rights");
    expect(ca?.holders).toBe("Designated P 55% of the voting rights");
    expect(sanctionsOwnershipBandNote([canadaVotes])).toMatch(/Canada: meets/);
  });

  it("marks an EU or UK result that rests on control, and never one for OFAC", () => {
    expect(control.kind).toBe("context");
    const rows = sanctionsOwnershipRows(control);
    expect(rows.filter((r) => r.control).map((r) => r.regime)).toEqual(["EU", "UK"]);
    expect(rows.find((r) => r.regime === "UK")?.resultWords).toBe("May meet the control test");
    expect(sanctionsOwnershipBandNote([control])).toMatch(
      /OFAC \(US\): no designated holder; EU: may meet through control; UK: may meet through control/,
    );
  });

  it("says how it is computed and what it does not compute", () => {
    const text = sanctionsOwnershipText(meets)!;
    expect(text.headline).toBe(
      "Designated parties' stated holdings meet the sanctions ownership test for OFAC (US).",
    );
    // Nothing is dropped: the headline and the first method line are the summary.
    expect(`${text.headline} ${text.method[0]}`).toBe(meets.summary);
    expect(text.method.join(" ")).toMatch(/a sign of control, read as context only/);
    expect(text.method.join(" ")).toMatch(/not a determination/);
    expect(text.limits).toMatch(/^Not computed: control/);
  });

  it("gives the FullCheck band one line, and nothing for other signals", () => {
    expect(sanctionsOwnershipBandNote([meets])).toMatch(/^Sanctions ownership test, computed separately — OFAC \(US\): meets; EU: no designated holder/);
    expect(sanctionsOwnershipBandNote([possible])).toMatch(/would meet if a name-only match were confirmed/);
    const other = { ...meets, code: "SANCTIONED" } as RiskSignal;
    expect(sanctionsOwnershipBandNote([other])).toBe("");
    expect(sanctionsOwnershipSignal([other])).toBeNull();
    expect(sanctionsOwnershipRows(other)).toEqual([]);
  });
});
