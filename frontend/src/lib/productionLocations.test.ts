import { describe, expect, it } from "vitest";
import type { ProductionLocationsPayload } from "./api";
import {
  COLLAPSED_ROWS,
  hiddenCount,
  productionLocationsView,
  summaryLine,
  toggleLabel,
  visibleGroups,
} from "./productionLocations";

function payload(site: number, parent: number): ProductionLocationsPayload {
  const loc = (i: number, level: "site" | "parent") => {
    const os_id = `US2024155${level === "site" ? "S" : "P"}${String(i).padStart(5, "0")}`;
    return { os_id, level, url: `https://opensupplyhub.org/facilities/${os_id}` };
  };
  return {
    status: "found",
    total: site + parent,
    site,
    parent,
    locations: [
      ...Array.from({ length: site }, (_, i) => loc(i, "site")),
      ...Array.from({ length: parent }, (_, i) => loc(i, "parent")),
    ],
    file_name: "osid-lei-20261123T134310.zip",
    as_of: "2026-11-23",
    source_url: "https://www.gleif.org/en/lei-data/lei-mapping/download-osid-to-lei-relationship-files",
    summary: null,
  };
}

describe("productionLocationsView", () => {
  it("says nothing for no payload or no location", () => {
    expect(productionLocationsView(null)).toBeNull();
    expect(productionLocationsView({ ...payload(0, 0) })).toBeNull();
  });

  it("groups own locations before parent links and dates the file", () => {
    const view = productionLocationsView(payload(2, 1))!;
    expect(view.groups.map((g) => g.level)).toEqual(["site", "parent"]);
    expect(view.asOf).toBe("File of 23 Nov 2026");
    expect(view.summary).toBe(
      "Open Supply Hub links 3 production locations to this LEI: 2 as the location's own legal entity, 1 where the company is named as the parent company.",
    );
  });

  it("matches the backend's sentences for one kind only", () => {
    expect(summaryLine(payload(1, 0))).toBe(
      "Open Supply Hub links 1 production location to this LEI, as the location's own legal entity.",
    );
    expect(summaryLine(payload(0, 2))).toBe(
      "Open Supply Hub links 2 production locations to this LEI, naming the company as the parent company of each.",
    );
  });

  it("shows twenty across the groups until opened", () => {
    const view = productionLocationsView(payload(15, 10))!;
    const shown = visibleGroups(view, false);
    expect(shown.reduce((n, g) => n + g.locations.length, 0)).toBe(COLLAPSED_ROWS);
    expect(shown[1].locations).toHaveLength(5);
    expect(hiddenCount(view)).toBe(5);
    expect(toggleLabel(false, view)).toBe("Show all 25 locations");
    expect(visibleGroups(view, true)[1].locations).toHaveLength(10);
  });

  it("never claims ownership", () => {
    const view = productionLocationsView(payload(1, 1))!;
    const words = [view.summary, ...view.groups.map((g) => `${g.label} ${g.words}`)].join(" ").toLowerCase();
    for (const banned of ["owns", "owned", "owner", "subsidiar", "controls", "beneficial"]) {
      expect(words).not.toContain(banned);
    }
  });
});
