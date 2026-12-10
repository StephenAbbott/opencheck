/**
 * The site chrome names the instance (Step 2 of "OpenCheck Out"): the
 * reference instance keeps its two-tone mark and its blog; a provider's own
 * copy shows its own name, a "powered by OpenCheck" link and no blog.
 */
import { act, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";

import { SiteFooter, SiteHeader } from "./SiteChrome";
import { DEFAULT_INSTANCE, parseInstance, setInstance } from "../lib/instance";

afterEach(() => act(() => setInstance(DEFAULT_INSTANCE)));

function renderChrome() {
  const noop = () => {};
  return render(
    <>
      <SiteHeader
        view="main"
        onNavigate={noop}
        onHome={noop}
        searchPanelsCollapsed={false}
        onOpenSearchPanel={noop}
        onSearch={noop}
      />
      <SiteFooter onNavigate={noop} />
    </>,
  );
}

describe("SiteChrome", () => {
  it("reads as OpenCheck on the reference instance", () => {
    renderChrome();
    expect(screen.getByRole("button", { name: "OpenCheck — back to homepage" })).toBeTruthy();
    expect(screen.getAllByRole("link", { name: "Blog" }).length).toBe(2);
    expect(screen.queryByText(/powered by OpenCheck/)).toBeNull();
  });

  it("names a provider's instance and credits OpenCheck", () => {
    act(() =>
      setInstance(
        parseInstance({
          name: "Acme Data",
          reference: false,
          powered_by: "Acme Data, powered by OpenCheck",
          features: { blog: false, analytics: false },
        }),
      ),
    );
    renderChrome();
    expect(screen.getByRole("button", { name: "Acme Data — back to homepage" })).toBeTruthy();
    const credit = screen.getByRole("link", { name: "Acme Data, powered by OpenCheck" });
    expect(credit.getAttribute("href")).toBe("https://github.com/StephenAbbott/opencheck");
    expect(screen.queryByRole("link", { name: "Blog" })).toBeNull();
  });
});
