/**
 * Instance settings (Step 2 of "OpenCheck Out"): what a provider's own copy
 * says about itself, read from GET /instance, with opencheck.world's
 * behaviour as the default and as the answer to anything malformed.
 */
import { afterEach, describe, expect, it } from "vitest";
import {
  DEFAULT_INSTANCE,
  FALLBACK_SOURCE_COUNT,
  brandTitle,
  getInstance,
  parseInstance,
  setInstance,
  sourceCount,
} from "./instance";

afterEach(() => setInstance(DEFAULT_INSTANCE));

const ACME = {
  name: "Acme Data",
  reference: false,
  powered_by: "Acme Data, powered by OpenCheck",
  project_url: "https://github.com/StephenAbbott/opencheck",
  frontend_origin: "",
  features: { blog: false, analytics: false },
  source_count: 85,
};

describe("parseInstance", () => {
  it("reads a named instance", () => {
    const i = parseInstance(ACME);
    expect(i.name).toBe("Acme Data");
    expect(i.reference).toBe(false);
    expect(i.powered_by).toBe("Acme Data, powered by OpenCheck");
    expect(i.features).toEqual({ blog: false, analytics: false });
    expect(i.source_count).toBe(85);
  });

  it("keeps the defaults for anything malformed", () => {
    expect(parseInstance(null)).toEqual(DEFAULT_INSTANCE);
    expect(parseInstance("x")).toEqual(DEFAULT_INSTANCE);
    const i = parseInstance({ name: "  ", source_count: -1 });
    expect(i.name).toBe("OpenCheck");
    expect(i.reference).toBe(true);
    expect(i.source_count).toBeNull();
  });

  it("never shows a powered-by line on the reference instance", () => {
    expect(parseInstance({ name: "OpenCheck", powered_by: "x" }).powered_by).toBeNull();
  });

  it("switches the blog off on a named instance that does not say", () => {
    expect(parseInstance({ name: "Acme" }).features.blog).toBe(false);
  });
});

describe("brandTitle", () => {
  it("leaves the reference instance's titles alone", () => {
    expect(brandTitle("Sources — OpenCheck")).toBe("Sources — OpenCheck");
  });

  it("puts the instance's name in place of the brand word", () => {
    setInstance(parseInstance(ACME));
    expect(brandTitle("Sources — OpenCheck")).toBe("Sources — Acme Data");
    expect(brandTitle("SHELL PLC - OpenCheck")).toBe("SHELL PLC - Acme Data");
    expect(brandTitle("OpenChecker")).toBe("OpenChecker");
  });
});

describe("sourceCount", () => {
  it("falls back until the registry's count is known", () => {
    expect(sourceCount()).toBe(FALLBACK_SOURCE_COUNT);
    setInstance(parseInstance(ACME));
    expect(sourceCount(getInstance())).toBe(85);
  });
});
