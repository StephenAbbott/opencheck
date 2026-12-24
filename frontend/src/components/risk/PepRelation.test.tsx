import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { RiskSignal } from "../../lib/api";
import { associateLabel } from "../../lib/pepRelation";
import { RiskChip } from "./RiskChip";

const signal = (evidence: Record<string, unknown>, code = "RELATED_PEP"): RiskSignal => ({
  code,
  confidence: "high",
  summary: "Related party 'CHARLES FERGUSSON ROXBURGH' matches a record on OpenSanctions.",
  source_id: "opensanctions",
  hit_id: "Q56279561",
  evidence,
  kind: "risk",
});
const associate = signal({ pep_relation: "associate" });
const pep = signal({});

describe("a PEP's relative or close associate", () => {
  it("is not labelled a PEP", () => {
    render(<RiskChip signal={associate} />);
    expect(screen.getByText("Relative or associate of a PEP")).toBeTruthy();
    expect(screen.queryByText("Related PEP")).toBeNull();
  });

  it("keeps the usual label when the chip also stands for a PEP", () => {
    render(<RiskChip signal={associate} group={[associate, pep]} />);
    expect(screen.getByText("Related PEP")).toBeTruthy();
  });

  it("leaves every other code alone", () => {
    expect(associateLabel([])).toBeNull();
    expect(associateLabel([signal({ pep_relation: "associate" }, "SANCTIONED")])).toBeNull();
  });
});
