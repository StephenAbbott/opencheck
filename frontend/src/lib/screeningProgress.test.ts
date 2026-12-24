import { describe, expect, it } from "vitest";
import { replayLookupEvents } from "./api";
import { screeningNote, type PendingScreen } from "./screeningProgress";

const leaks: PendingScreen = { check: "icij_offshore_leaks", source_ids: ["icij"], names: 30 };
const names: PendingScreen = {
  check: "cross_source_names",
  source_ids: ["opensanctions", "everypolitician"],
  names: 25,
};
const base = { complete: false, streaming: true, pending: [], found: true };

describe("screeningNote", () => {
  it("says who is still being screened, and against what", () => {
    expect(screeningNote({ ...base, pending: [leaks] })).toBe(
      "Still screening 30 connected people and companies against Offshore Leaks.",
    );
    expect(screeningNote({ ...base, pending: [{ ...leaks, names: 1 }] })).toBe(
      "Still screening 1 connected person or company against Offshore Leaks.",
    );
  });

  it("gives no count when the screens read different numbers", () => {
    const sourceNames = { opensanctions: "OpenSanctions", everypolitician: "EveryPolitician" };
    expect(screeningNote({ ...base, pending: [names, leaks], sourceNames })).toBe(
      "Still screening connected people and companies against OpenSanctions, EveryPolitician and Offshore Leaks.",
    );
  });

  it("never lets a dropped check read as a finished one", () => {
    expect(screeningNote({ ...base, streaming: false, found: false })).toMatch(/stopped before/);
  });

  it("says nothing once every screen is in", () => {
    expect(screeningNote({ ...base, complete: true, pending: [leaks] })).toBeNull();
  });
});

it("feeds signals_found to its own handler, not the final one", () => {
  const seen: string[] = [];
  replayLookupEvents(
    [{ event: "signals_found", data: { signals: [], pending: [leaks] } }],
    { onSignalsFound: () => seen.push("found"), onRiskSignals: () => seen.push("final") },
  );
  expect(seen).toEqual(["found"]);
});
