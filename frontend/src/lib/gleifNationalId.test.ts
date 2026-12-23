import { afterEach, describe, expect, it, vi } from "vitest";

import { searchByNationalId } from "./gleifNationalId";

const BP = {
  attributes: {
    lei: "213800LH1BZH3DI6G760",
    entity: { legalName: { name: "BP P.L.C." }, legalAddress: { country: "GB" } },
    registration: { status: "ISSUED" },
  },
};

/** GLEIF answering only for `known`; returns the numbers it was asked for. */
function stubGleif(known: string, status = 200): string[] {
  const asked: string[] = [];
  vi.stubGlobal("fetch", async (url: string) => {
    const id = new URL(url).searchParams.get("filter[entity.registeredAs]");
    if (id) asked.push(id);
    const data = id === known ? [BP] : [];
    return { ok: status === 200, json: async () => ({ data }) };
  });
  return asked;
}

afterEach(() => vi.unstubAllGlobals());

describe("searchByNationalId", () => {
  it("finds BP by its number without the leading zeros", async () => {
    const asked = stubGleif("00102498");
    const found = await searchByNationalId("RA000585", "102498");
    expect(found.map((r) => r.lei)).toEqual(["213800LH1BZH3DI6G760"]);
    expect(asked).toEqual(["00102498"]);
  });

  it("falls back to the number as typed", async () => {
    const asked = stubGleif("102498");
    expect(await searchByNationalId("RA000585", "102498")).toHaveLength(1);
    expect(asked).toEqual(["00102498", "102498"]);
  });

  it("answers an empty list only when GLEIF answered", async () => {
    stubGleif("none");
    expect(await searchByNationalId("RA000585", "00000001")).toEqual([]);
    stubGleif("none", 503);
    await expect(searchByNationalId("RA000585", "00000001")).rejects.toThrow(/did not answer/);
  });
});
