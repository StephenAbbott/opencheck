import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import KnowabilityPage from "./KnowabilityPage";
import type { CountryPage, CountryRow } from "../lib/api";

const CYPRUS: CountryRow = {
  code: "CY",
  name: "Cyprus",
  slug: "cyprus",
  recorded: true,
  group: "authorities",
  who: "Authorities and obliged entities only",
  reads: "Officers",
  last_checked: "2026-10-21",
  next_change: null,
};
const GHANA: CountryRow = {
  ...CYPRUS,
  code: "GH",
  name: "Ghana",
  slug: "ghana",
  recorded: false,
  group: "not_recorded",
  who: "Not recorded yet",
  last_checked: null,
};
const PAGE: CountryPage = {
  ...CYPRUS,
  name_in_text: "Cyprus",
  summary: "Cyprus has a register. OpenCheck reads officers there, not beneficial owners.",
  bo_register: { title: "Cyprus Register of Beneficial Owners", url: "https://ubo.meci.gov.cy/" },
  legitimate_interest: "No open route is recorded",
  amld6: "No",
  trust_register: null,
  fields: [
    { field: "officers", label: "Officers and directors", sources: ["Cyprus DRCOR"] },
    { field: "beneficial_owners", label: "Beneficial owners", sources: [] },
  ],
  also_names: [],
  reading: "It does not mean the company has none.",
  next_assessment: null,
  sources: [],
};

function show(path: string, body: unknown, status = 200) {
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify(body), { status })));
  window.history.replaceState(null, "", path);
  const onNavigate = vi.fn();
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <KnowabilityPage path={path} onNavigate={onNavigate} />
    </QueryClientProvider>,
  );
  return onNavigate;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("KnowabilityPage", () => {
  it("lists recorded countries, and finds one that is not recorded by search", async () => {
    vi.spyOn(window, "scrollTo").mockImplementation(() => {});
    const onNavigate = show("/knowability", { jurisdictions: [CYPRUS, GHANA], generated_at: null });
    const link = await screen.findByRole("link", { name: "Cyprus" });
    expect(link.getAttribute("href")).toBe("/knowability/cyprus");
    expect(screen.queryByRole("link", { name: "Ghana" })).toBeNull();
    expect(screen.getAllByRole("heading", { level: 1 })).toHaveLength(1);
    fireEvent.click(link);
    expect(onNavigate).toHaveBeenCalledWith("knowability", "/knowability/cyprus");
    fireEvent.change(screen.getByLabelText("Find a country"), { target: { value: "gha" } });
    expect(screen.getByRole("link", { name: "Ghana" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Cyprus" })).toBeNull();
    expect(screen.getByText("1 country")).toBeTruthy();
  });

  it("shows one country, dated, and gives it its own address and title", async () => {
    show("/knowability/cy", PAGE);
    expect(await screen.findByRole("heading", { level: 1, name: "Cyprus" })).toBeTruthy();
    expect(screen.getByText("Last checked 21 Oct 2026.")).toBeTruthy();
    expect(screen.getByRole("row", { name: "Beneficial owners Not available" })).toBeTruthy();
    const form = screen.getByRole("link", { name: /^Know more\? Submit details to help us keep OpenCheck up to date/ });
    expect(form.getAttribute("href")).toContain("country=Cyprus");
    expect(document.title).toBe("What can be known: Cyprus — OpenCheck");
    expect(window.location.pathname).toBe("/knowability/cyprus");
  });

  it("marks a row nobody has checked as a draft", async () => {
    show("/knowability/cyprus", { ...PAGE, last_checked: null });
    expect(await screen.findByText("Draft")).toBeTruthy();
  });

  it("says only that an unrecorded country is not recorded", async () => {
    show("/knowability/ghana", { ...PAGE, ...GHANA, bo_register: null, legitimate_interest: null });
    await screen.findByRole("heading", { level: 1, name: "Ghana" });
    expect(screen.queryByRole("heading", { name: "The register" })).toBeNull();
    expect(screen.queryByText("Draft")).toBeNull();
  });

  it("says so when an address names no country", async () => {
    show("/knowability/atlantis", { detail: "x" }, 404);
    await waitFor(() => expect(screen.getByRole("heading", { level: 1, name: "No such country" })).toBeTruthy());
  });
});
