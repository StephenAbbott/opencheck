import { describe, expect, it } from "vitest";
import type { SourceHit } from "./api";
import { rowLimits } from "./sourceNotes";

const latvian = (raw: Record<string, unknown>): SourceHit =>
  ({ source_id: "ur_latvia", hit_id: "40003372643", kind: "entity", name: "SIA FUDEKS", summary: "", identifiers: {}, raw, is_stub: false }) as SourceHit;

describe("rowLimits, Latvia", () => {
  it("says when former names come from the older copy", () => {
    expect(rowLimits(latvian({ former_names_as_of: "2025-03-24" }))).toEqual([
      "Former names are from an older copy, dated 24 Mar 2025. Later name changes were not read.",
    ]);
  });

  it("says nothing when the daily file was read", () => {
    expect(rowLimits(latvian({}))).toEqual([]);
  });
});
