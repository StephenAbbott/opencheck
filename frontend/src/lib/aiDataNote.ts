/**
 * What leaves OpenCheck when an AI summary is generated (the ACRA
 * responsible-AI ticket, 17 Dec 2026).
 *
 * ACRA's Audit Practice Guidance No. 1 of 2026 asks users of an AI tool to
 * know how it processes, retains and shares what they put in. Generating a
 * summary sends the check's evidence packet, which can name officers and
 * owners, to Anthropic's API. The sentences are said before the button is
 * pressed, not after, because that is when the data leaves.
 *
 * Sourced on 17 Dec 2026, and to be re-checked when Anthropic's terms change:
 * - retention: "For Anthropic API users, we automatically delete inputs and
 *   outputs on our backend within 30 days of receipt or generation", up to
 *   2 years for content flagged under the Usage Policy (privacy centre,
 *   updated 1 July 2026; ANTHROPIC_RETENTION_URL);
 * - training: "Anthropic may not train models on Customer Content from
 *   Services" (Commercial Terms of Service, effective 17 June 2025;
 *   ANTHROPIC_TERMS_URL).
 */

export const ANTHROPIC_RETENTION_URL =
  "https://privacy.claude.com/en/articles/7996866-how-long-do-you-store-my-organization-s-data";
export const ANTHROPIC_TERMS_URL = "https://www.anthropic.com/legal/commercial-terms";

/** Beside "Generate summary", in view: the one line a reader needs before the
 *  button is pressed. The full sentence is in the note next to it. */
export const AI_DATA_NOTE_SHORT =
  "Sends this check’s evidence, names included, to Anthropic’s API.";

/** In the note beside "Generate summary": what is sent, to whom, before it is sent. */
export const AI_DATA_NOTE_BEFORE =
  "Generating a summary sends this check’s evidence, including the names of any officers and owners, to Anthropic’s API.";

/** The retention and training sentence, shared by both places the note appears. */
export const AI_DATA_NOTE_TERMS =
  "Anthropic deletes it within 30 days, unless it is flagged under Anthropic’s usage policy, and its commercial terms bar training models on it.";

/** Under a generated summary: the same facts, in the past tense. */
export const AI_DATA_NOTE_AFTER =
  "This summary was written by sending the check’s evidence, including the names of any officers and owners, to Anthropic’s API.";
