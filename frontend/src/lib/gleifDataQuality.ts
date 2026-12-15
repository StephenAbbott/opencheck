/**
 * GLEIF data quality checks on the GLEIF source card (Dec 2026).
 *
 * The values layer for `GleifDataQualityChecks`: what the summary chip says
 * and in which tone, and the sentences it opens to. Every word comes from the
 * server (`opencheck/gleif_data_quality.py`), frozen with the run, so a saved
 * report reads what GLEIF recorded on the day. This file only decides whether
 * there is anything to show and keeps the tone inside the three Stephen chose:
 * green met, amber not met, grey neutral. Never the risk tone.
 */
import type { GleifDataQuality, SubjectProfile } from "./api";

/** The heading on the card (Stephen, 10 Dec 2026). Pinned to the backend's
 *  `HEADING` by `tests/test_gleif_data_quality.py`. */
export const GLEIF_DQ_HEADING = "GLEIF data quality checks";

/** Always the last sentence. Pinned to the backend's `NOT_ENTITY`. */
export const GLEIF_DQ_NOT_ENTITY = "These checks describe the LEI record, not the company.";

export type GleifDqTone = "ok" | "warn" | "neutral";

export interface GleifDqView {
  tone: GleifDqTone;
  chip: string;
  sentences: string[];
}

const TONES: ReadonlySet<string> = new Set(["ok", "warn", "neutral"]);

/** The chip and its sentences, or null when the run carries nothing to show. */
export function gleifDataQualityView(
  dq: GleifDataQuality | null | undefined,
): GleifDqView | null {
  if (!dq || !dq.chip) return null;
  const tone = (TONES.has(dq.tone) ? dq.tone : "neutral") as GleifDqTone;
  const sentences = (dq.sentences ?? []).filter((s) => typeof s === "string" && s.trim());
  if (!sentences.includes(GLEIF_DQ_NOT_ENTITY)) sentences.push(GLEIF_DQ_NOT_ENTITY);
  return { tone, chip: dq.chip, sentences };
}

/** The view from a run's frozen subject profile. */
export function gleifDataQualityFromProfile(
  profile: SubjectProfile | null | undefined,
): GleifDqView | null {
  return gleifDataQualityView(profile?.lei_registration?.data_quality);
}
