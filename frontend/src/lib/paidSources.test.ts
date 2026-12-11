import { describe, expect, it } from "vitest";
import {
  MAX_POLLS,
  notPending,
  onDemandLine,
  pendingLine,
  pollDelayMs,
  shouldPoll,
  stillPending,
  waitPhrase,
  withoutSource,
} from "./paidSources";

describe("paid sources (Step 6 of the OpenCheck Out ticket)", () => {
  it("waits between five seconds and ten minutes, whatever the source asks", () => {
    expect(pollDelayMs(45)).toBe(45_000);
    expect(pollDelayMs(0)).toBe(5_000);
    expect(pollDelayMs(86_400)).toBe(600_000);
    expect(pollDelayMs(undefined)).toBe(60_000);
    expect(pollDelayMs(Number.NaN)).toBe(60_000);
  });

  it("says a wait in words", () => {
    expect(waitPhrase(1)).toBe("about 1 second");
    expect(waitPhrase(45)).toBe("about 45 seconds");
    expect(waitPhrase(120)).toBe("about 2 minutes");
    expect(waitPhrase(7200)).toBe("about 2 hours");
  });

  it("counts polls and stops asking by itself after the limit", () => {
    let pending = stillPending({}, "acme", "the report has been ordered", 30);
    expect(pending.acme).toEqual({ message: "the report has been ordered", retryAfterS: 30, polls: 1 });
    expect(pendingLine(pending.acme)).toBe(
      "The report has been ordered. The page will check again in about 30 seconds.",
    );
    for (let i = 1; i < MAX_POLLS; i += 1) pending = stillPending(pending, "acme", "ordered", 30);
    expect(pending.acme.polls).toBe(MAX_POLLS);
    expect(shouldPoll(pending.acme)).toBe(false);
    expect(pendingLine(pending.acme)).toContain("stopped checking by itself");
    expect(notPending(pending, "acme")).toEqual({});
    expect(notPending(pending, "other")).toBe(pending);
  });

  it("names the source and why it was not asked", () => {
    expect(onDemandLine("Acme Data")).toContain("fetches Acme Data only when you ask");
    expect(
      withoutSource([{ source_id: "acme", source_name: "Acme" }, { source_id: "b", source_name: "B" }], "acme"),
    ).toEqual([{ source_id: "b", source_name: "B" }]);
  });
});
