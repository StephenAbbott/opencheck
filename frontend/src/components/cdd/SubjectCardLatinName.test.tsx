/** A legal name in another script keeps its place, with its Latin form under it. */
import { expect, it } from "vitest";
import { render, screen } from "@testing-library/react";

import type { LatinName } from "../../lib/latinNames";
import { SubjectCard } from "./SubjectCard";

const FILED = "K WAY 資訊股份有限公司";

function card(latin: LatinName | null) {
  return render(
    <SubjectCard
      lei="984500654668B495BD74"
      legalName={FILED}
      legalNameLatin={latin}
      jurisdiction="TW"
      onPdf={() => {}}
      onMarkdown={() => {}}
    />,
  );
}

it("shows the filed name as the heading and the Latin name under it", () => {
  card({ name: "K WAY INFORMATION CORPORATION", basis: "gleif_name", filed: FILED });
  expect(screen.getByRole("heading", { level: 2 }).textContent).toBe(FILED);
  expect(screen.getByTestId("legal-name-latin").textContent).toBe("K WAY INFORMATION CORPORATION");
});

it("says when the Latin form is a transliteration", () => {
  card({ name: "K WAY zixun", basis: "transliteration", filed: FILED });
  expect(screen.getByTestId("legal-name-latin").textContent).toContain("transliteration");
});

it("adds no line for a name with no Latin form to show", () => {
  card(null);
  expect(screen.queryByTestId("legal-name-latin")).toBeNull();
});
