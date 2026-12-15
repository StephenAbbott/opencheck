/**
 * Option C: one summary chip that opens to the sentences behind it.
 */
import { describe, expect, it } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";

import { GleifDataQualityChecks } from "./GleifDataQualityChecks";
import type { SubjectProfile } from "../../lib/api";

const PROFILE = {
  lei_registration: {
    status: "ISSUED",
    data_quality: {
      conformity_flag: "CONFORMING",
      corroboration_level: "FULLY_CORROBORATED",
      registration_status: "ISSUED",
      source_id: "gleif",
      tone: "ok",
      chip: "Meets GLEIF policy · fully corroborated",
      sentences: [
        "GLEIF's conformity flag reads conforming.",
        "These checks describe the LEI record, not the company.",
      ],
    },
  },
} as unknown as SubjectProfile;

describe("GleifDataQualityChecks", () => {
  it("is one closed chip that opens on press", () => {
    render(<GleifDataQualityChecks profile={PROFILE} />);
    expect(screen.getByRole("heading", { name: "GLEIF data quality checks" })).toBeTruthy();
    const chip = screen.getByRole("button", { name: /Meets GLEIF policy/ });
    expect(chip.getAttribute("aria-expanded")).toBe("false");
    expect(screen.queryByText("These checks describe the LEI record, not the company.")).toBeNull();
    fireEvent.click(chip);
    expect(chip.getAttribute("aria-expanded")).toBe("true");
    expect(screen.getByText("These checks describe the LEI record, not the company.")).toBeTruthy();
  });

  it("wears the ok tone, never the risk tone", () => {
    render(<GleifDataQualityChecks profile={PROFILE} />);
    const chip = screen.getByRole("button", { name: /Meets GLEIF policy/ });
    expect(chip.className).toContain("bg-oo-ok-bg");
    expect(chip.className).not.toContain("oo-risk");
  });

  it("renders nothing for a run recorded before the checks", () => {
    const { container } = render(
      <GleifDataQualityChecks profile={{ lei_registration: { status: "ISSUED" } } as unknown as SubjectProfile} />,
    );
    expect(container.innerHTML).toBe("");
  });
});
