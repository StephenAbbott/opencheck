/**
 * The reviewer's name on the AI summary's sign-off (ACRA responsible-AI ticket).
 *
 * Pinned here: the box is labelled and says, beside it, that the name leaves
 * the page and is not verified; a name alone writes no sheet; once there is a
 * decision the name travels with it, tidied, on the whole-sheet PUT; and the
 * name is remembered in this browser for the next summary.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { NarrativePanel } from "./NarrativePanel";
import type { NarrativeResponse } from "../../lib/api";

const LEI = "254900RT9QQBQZVH8O89";
const RUN_ID = "0123456789abcdef";

const NARRATIVE = {
  lei: LEI,
  summary: "B is registered.",
  claims: [{ id: "c1", text: "B is registered.", fact_ids: [], confidence: "high" }],
  limitations: [],
  overall_confidence: "high",
  model: "m",
  prompt_version: "p",
  run_id: RUN_ID,
  generated_at: "2026-12-16T10:00:00Z",
  packet: { lei: LEI, subject_name: "B", facts: [], risks: [], gaps: [] },
  validation_ok: true,
  dropped_claims: [],
  validation_issues: [],
  uncited_gaps: [],
} as unknown as NarrativeResponse;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

type Put = { reviewer: string | null; reviewed: boolean };

function mockServer() {
  const puts: Put[] = [];
  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.includes("/narrative/dispositions") && init?.method === "PUT") {
      const body = JSON.parse(String(init.body));
      puts.push({ reviewer: body.reviewer, reviewed: body.reviewed });
      return json({ ...body, dispositions: body.dispositions ?? [] });
    }
    if (url.includes("/narrative/dispositions")) return json({ detail: "none" }, 404);
    if (url.includes("/narrative")) return json(NARRATIVE);
    return json({}, 404);
  });
  vi.stubGlobal("fetch", fetchMock);
  return puts;
}

beforeEach(() => window.localStorage.clear());
afterEach(() => vi.unstubAllGlobals());

async function generated() {
  const user = userEvent.setup();
  render(<NarrativePanel lei={LEI} />);
  await user.click(screen.getByRole("button", { name: "Generate summary" }));
  await screen.findByText("B is registered.", { selector: "p" });
  return user;
}

describe("NarrativePanel reviewer name", () => {
  it("labels the box and says the name is exported and not verified", async () => {
    mockServer();
    await generated();
    const box = screen.getByRole("textbox", { name: "Reviewer" });
    expect(box).toHaveAccessibleDescription("Shown in saved reports and exports. Not verified.");
  });

  it("writes nothing for a name alone, then sends it tidied with the first decision", async () => {
    const puts = mockServer();
    const user = await generated();
    await user.type(screen.getByRole("textbox", { name: "Reviewer" }), "  Jane   Doe ");
    await new Promise((r) => setTimeout(r, 900));
    expect(puts).toHaveLength(0);

    await user.click(screen.getByRole("button", { name: "Mark as reviewed" }));
    await waitFor(() => expect(puts.length).toBeGreaterThan(0), { timeout: 2000 });
    expect(puts.at(-1)).toEqual({ reviewer: "Jane Doe", reviewed: true });
    expect(window.localStorage.getItem("oc:reviewer-name")).toBe("Jane   Doe");
  });

  it("fills the box from this browser's remembered name", async () => {
    window.localStorage.setItem("oc:reviewer-name", "Sam Lee");
    mockServer();
    await generated();
    expect(screen.getByRole("textbox", { name: "Reviewer" })).toHaveValue("Sam Lee");
  });
});
