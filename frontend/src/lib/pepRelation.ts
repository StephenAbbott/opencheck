/**
 * A signal about a PEP's relative or close associate, not about a PEP.
 *
 * OpenSanctions tags the two apart. AMLA and FATF treat them alongside each
 * other, so they raise the same signal code; the backend marks the relative
 * with `evidence.pep_relation` (`opencheck/pep_wording.py`) and the label
 * changes. `test_frontend_parity.py` pins these labels to the backend's.
 */
import type { RiskSignal } from "./api";

const ASSOCIATE_LABELS: Record<string, string> = {
  PEP: "Relative or associate of a PEP",
  RELATED_PEP: "Relative or associate of a PEP",
  RELATED_PEP_NOT_CURRENT: "Relative or associate of a PEP, not a current officer",
};

export function aboutAssociate(signal: RiskSignal): boolean {
  return signal.evidence?.pep_relation === "associate";
}

/** The label when every signal a chip stands for is about a relative or
 *  associate; `null` leaves the code's usual label. */
export function associateLabel(signals: RiskSignal[]): string | null {
  if (signals.length === 0 || !signals.every(aboutAssociate)) return null;
  return ASSOCIATE_LABELS[signals[0].code] ?? null;
}
