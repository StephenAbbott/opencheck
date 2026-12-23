/** "One check did not run", "One check answered only in part", or both. */
export function gapCopy(notRun: number, capped: number): string {
  const checks = (n: number) => (n === 1 ? "one check" : `${n} checks`);
  const parts: string[] = [];
  if (notRun > 0) parts.push(`${checks(notRun)} did not run`);
  if (capped > 0) parts.push(`${checks(capped)} answered only in part`);
  const text = parts.join(" and ");
  return text ? text[0].toUpperCase() + text.slice(1) : text;
}
