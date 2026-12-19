/**
 * What the register says each of a person's companies is now — counted per
 * company, in the register's own words (the AMLA risk factor guidelines
 * ticket "state register patterns across a person's companies", 18 Dec 2026).
 *
 * AMLA's draft Guidelines on risk factors (Part IV, F.4.1) mention repeated
 * involvement in companies that became insolvent. A register's status does
 * not say that: Companies House's "dissolved" covers a voluntary strike-off,
 * and "liquidation" a members' voluntary (solvent) one, so a long-serving
 * group director routinely sits on both. The line therefore counts the
 * register's words and maps none of them to "insolvent" — a fact about the
 * companies, in a neutral tone, never a pattern or an indicator.
 */
import type { AppointmentItem } from "./api";

/** The register's status code as words: "insolvency-proceedings" →
 *  "insolvency proceedings". Nothing is translated or grouped. */
export function statusWords(code: string): string {
  return code.trim().toLowerCase().replace(/[-_]+/g, " ");
}

/** "Status of these 15 companies on the register now: 9 active, 5
 *  dissolved, 1 liquidation." One count per company (a person
 *  with two roles at one company counts it once), most common first, then
 *  alphabetically. A company with no status is counted as "status not
 *  given", so the counts always add up to the companies listed. */
export function companyStatusCounts(appointments: AppointmentItem[]): string | null {
  const byCompany = new Map<string, string>();
  appointments.forEach((a, i) => {
    const key = a.company_number || `${a.company_name}#${i}`;
    if (!byCompany.has(key)) {
      byCompany.set(key, a.company_status ? statusWords(a.company_status) : "status not given");
    }
  });
  if (byCompany.size === 0) return null;
  const counts = new Map<string, number>();
  for (const status of byCompany.values()) counts.set(status, (counts.get(status) ?? 0) + 1);
  const parts = [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([status, n]) => `${n} ${status}`);
  const companies = byCompany.size === 1 ? "this company" : `these ${byCompany.size} companies`;
  return `Status of ${companies} on the register now: ${parts.join(", ")}.`;
}
