/**
 * GLEIF Registration Authority codes for the 32 countries that have
 * OpenCheck adapters. Used to scope the national-ID reverse lookup to
 * a single registry and avoid false matches from coincidental ID
 * collisions across registries.
 *
 * filter[entity.registeredAt]=<raCode> is the GLEIF API parameter.
 * Reference: https://www.gleif.org/en/about-lei/code-lists/gleif-registration-authorities-list
 *
 * Every code re-verified 2026-08-28 against live GLEIF records — reading
 * registeredAt.id off real entities, not off the RA catalogue, because the
 * catalogue only says which authorities exist, not which one GLEIF actually
 * files a country's companies under. Eleven of the twenty were wrong, and
 * each pointed at a real but different authority, so the country picker
 * scoped the reverse lookup to a registry the company was not registered at
 * and returned no match. Norway pointed at India's MCA (RA000394) and Sweden
 * at Singapore's ACRA (RA000523); both had already been corrected in the
 * backend and in CLAUDE.md without this file being updated.
 *
 * Keep in step with _RA_BY_COUNTRY in backend/opencheck/routers/lookup.py —
 * backend/tests/test_ra_codes.py parses THIS FILE and fails if they diverge.
 */

export interface RaEntry {
  raCode: string;
  countryName: string;
  /** Short label for the input field, e.g. "Companies House number" */
  idLabel: string;
  /** Placeholder value shown in the text input */
  placeholder: string;
  /** One-line format hint shown below the input */
  formatHint: string;
  /**
   * Optional regex used for client-side format validation.
   * Applied to the trimmed input value. Absence means "no strict check"
   * (used for countries with variable-length or complex ID formats).
   * Validation is advisory — a mismatch shows a warning but never blocks
   * submission, since GLEIF may store the ID in a normalised form.
   */
  formatPattern?: RegExp;
  /**
   * Countries whose companies are filed under more than one GLEIF authority,
   * where the registration number's prefix says which. Rules are tried in
   * order; a number matching none of them keeps `raCode`.
   *
   * Companies House is the only one OpenCheck covers. This matters more than
   * it looks: the GB format hint below explicitly invites an `SC` or `NI`
   * number, and until Phase 141 every one of them was scoped to the England &
   * Wales authority, which is the one registry those companies are guaranteed
   * *not* to be in. The query returned nothing, and nothing is what an absent
   * company also returns.
   *
   * Mirrors SUB_REGISTRIES in backend/opencheck/ra_codes.py —
   * backend/tests/test_ra_codes.py parses this file and fails if they diverge.
   */
  subRegistries?: { prefixes: string[]; raCode: string; label: string }[];
  /**
   * Other GLEIF authorities that file the **same** number as `raCode`, for a
   * country whose companies are split across authorities with nothing in the
   * number to say which (unlike `subRegistries`). A reverse lookup scoped to
   * any of them is searched under all of them.
   *
   * France only: Infogreffe (RA000192) files the SIREN beside Sirene, and so
   * will the RNE (RA001129, GLEIF RA list v1.9). Until Phase 265 this file
   * scoped a French search to RA000189 alone, so TotalEnergies SE — filed
   * under RA000192 — could not be found by its SIREN from the picker although
   * the backend's resolver had found it since Phase 205.
   *
   * Mirrors INPI_RA_CODES in backend/opencheck/sources/inpi.py —
   * backend/tests/test_ra_codes.py parses this file and fails if they diverge.
   */
  sameNumberAuthorities?: string[];
  /**
   * Every spelling GLEIF may store the number in. GLEIF's `registeredAs`
   * filter is an exact string match, and French LEI issuers write the SIREN
   * both plain and grouped in threes. Absent: the number as typed.
   */
  spellings?: (value: string) => string[];
  /**
   * The register's fixed length, for a number of digits only. Spreadsheets
   * drop leading zeros and GLEIF matches the stored string, so "102498" found
   * nothing while "00102498" is BP. For GB the width includes the prefix.
   *
   * Mirrors each register's own normaliser in the backend —
   * backend/tests/test_national_numbers.py parses this file and fails if they
   * diverge.
   */
  padTo?: number;
}

/** The digits of a number written with separators; "" if it holds letters. */
function digitsOf(value: string): string {
  const digits = value.replace(/[\s.\-/]+/g, "");
  return /^[0-9]+$/.test(digits) ? digits : "";
}

/** A typed number as its register writes it, or as typed. Mirrors
 * `canonical_number` in national_numbers.py. */
function canonicalNumber(entry: RaEntry, value: string): string {
  const typed = value.trim();
  if (!entry.padTo) return typed;
  const digits = digitsOf(typed);
  if (digits) return digits.padStart(entry.padTo, "0");
  if (!entry.subRegistries) return typed;
  const m = /^([A-Z]{1,2})([0-9]+)$/.exec(typed.toUpperCase().replace(/\s+/g, ""));
  if (!m || m[1].length + m[2].length > entry.padTo) return typed;
  return m[1] + m[2].padStart(entry.padTo - m[1].length, "0");
}

// The spellings below mirror `_NUMBER_SPELLINGS`, `enterprise_number_spellings`
// and `he_number_spellings` in the backend. Both sides are tested on
// nationalNumberCases.json.

function norwaySpellings(value: string): string[] {
  const d = digitsOf(value);
  return d.length === 9 ? [`${d.slice(0, 3)} ${d.slice(3, 6)} ${d.slice(6)}`, d] : [value.trim()];
}

function swedenSpellings(value: string): string[] {
  const d = digitsOf(value);
  return d.length === 10 ? [`${d.slice(0, 6)}-${d.slice(6)}`, d] : [value.trim()];
}

function brazilSpellings(value: string): string[] {
  const d = digitsOf(value);
  if (d.length !== 14) return [value.trim()];
  return [`${d.slice(0, 2)}.${d.slice(2, 5)}.${d.slice(5, 8)}/${d.slice(8, 12)}-${d.slice(12)}`, d];
}

function belgiumSpellings(value: string): string[] {
  const d = digitsOf(value);
  return d.length === 10 ? [`${d.slice(0, 4)}.${d.slice(4, 7)}.${d.slice(7)}`, d] : [value.trim()];
}

function canadaSpellings(value: string): string[] {
  const d = digitsOf(value).replace(/^0+/, "");
  if (d.length < 2 || d.length > 9) return [value.trim()];
  const [body, check] = [d.slice(0, -1), d.slice(-1)];
  return [...new Set([`${body.padStart(6, "0")}-${check}`, `${body}-${check}`, d])];
}

function irelandSpellings(value: string): string[] {
  const d = digitsOf(value).replace(/^0+/, "");
  return d ? [...new Set([d.padStart(6, "0"), d])] : [value.trim()];
}

function maltaSpellings(value: string): string[] {
  const m = /^([A-Z]{1,3})\s*([0-9]+)$/.exec(value.trim().toUpperCase());
  return m ? [`${m[1]} ${m[2]}`, `${m[1]}${m[2]}`] : [value.trim()];
}

function austriaSpellings(value: string): string[] {
  const m = /^(?:FN\s*)?([0-9]+)\s*([A-Z])$/.exec(value.trim().toUpperCase());
  return m ? [`${m[1]}${m[2].toLowerCase()}`] : [value.trim()];
}

/** GLEIF files the Cypriot prefix in Greek letters; a caller types Latin. */
function cyprusSpellings(value: string): string[] {
  const m = /^(?:HE|ΗΕ)?\s*([0-9]+)$/i.exec(value.trim());
  if (!m) return [value.trim()];
  const d = m[1].replace(/^0+/, "") || m[1];
  return [`ΗΕ ${d}`, `ΗΕ${d}`, `HE ${d}`, `HE${d}`, d];
}

/** Both ways GLEIF writes a SIREN — mirrors `siren_spellings` in inpi.py. */
function sirenSpellings(value: string): string[] {
  const plain = value.replace(/\s+/g, "");
  if (!/^\d{1,9}$/.test(plain)) return [value.trim()];
  const siren = plain.padStart(9, "0");
  return [siren, `${siren.slice(0, 3)} ${siren.slice(3, 6)} ${siren.slice(6)}`];
}

/** Both ways GLEIF writes a CUIT — mirrors `cuit_spellings` in
 * registro_sociedades_argentina.py. */
function cuitSpellings(value: string): string[] {
  const plain = value.replace(/[\s.\-]+/g, "");
  if (!/^\d{11}$/.test(plain)) return [value.trim()];
  return [plain, `${plain.slice(0, 2)}-${plain.slice(2, 10)}-${plain.slice(10)}`];
}

/** Every way GLEIF writes a Japanese corporate number — mirrors
 * `corporate_number_spellings` in nta_japan.py: the 13 digits (RA001075),
 * the hyphenated and the bare 12-digit 会社法人等番号 (RA000412). The check
 * digit is 9 − (Σ dₙ × (1 if n odd else 2) mod 9), n from the right. */
function corporateNumberSpellings(value: string): string[] {
  const plain = value
    .normalize("NFKC")
    .replace(/[\s\-‐−–—]+/g, "");
  if (!/^\d{12,13}$/.test(plain)) return [value.trim()];
  const check = (body: string): number => {
    let total = 0;
    [...body].reverse().forEach((d, i) => {
      total += Number(d) * (i % 2 === 0 ? 1 : 2);
    });
    return 9 - (total % 9);
  };
  let body = plain;
  if (plain.length === 13) {
    body = plain.slice(1);
    if (Number(plain[0]) !== check(body)) return [value.trim()];
  }
  return [
    `${check(body)}${body}`,
    `${body.slice(0, 4)}-${body.slice(4, 6)}-${body.slice(6)}`,
    body,
  ];
}

export const RA_CODES: Record<string, RaEntry> = {
  GB: {
    raCode: "RA000585",
    padTo: 8,
    countryName: "United Kingdom",
    idLabel: "Companies House number",
    placeholder: "02000048",
    formatHint: "8 characters — digits or two-letter prefix (OC, SC, NI…) + 6 digits",
    // 8 pure digits OR two uppercase letters + 6 digits (total 8 chars).
    formatPattern: /^(?:\d{8}|[A-Z]{2}\d{6})$/i,
    subRegistries: [
      // Scottish limited companies are SC; Scottish limited partnerships and
      // qualifying partnerships are SO and SF.
      { prefixes: ["SC", "SO", "SF"], raCode: "RA000587", label: "Companies House — Scotland" },
      // Northern Irish companies are NI; NC and R0 are older registrations
      // carried over from the pre-2009 Belfast registry.
      { prefixes: ["NI", "NC", "R0"], raCode: "RA000586", label: "Companies House — Northern Ireland" },
    ],
  },
  NL: {
    raCode: "RA000463",
    padTo: 8,
    countryName: "Netherlands",
    idLabel: "KvK number",
    placeholder: "34362985",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  NO: {
    raCode: "RA000472",
    spellings: norwaySpellings,
    countryName: "Norway",
    idLabel: "Organisation number (orgnr)",
    placeholder: "923609016",
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  NZ: {
    raCode: "RA000466",
    countryName: "New Zealand",
    idLabel: "Company number",
    placeholder: "1166320",
    formatHint: "Companies Register number (digits)",
    formatPattern: /^\d{1,9}$/,
  },
  DK: {
    raCode: "RA000170",
    padTo: 8,
    countryName: "Denmark",
    idLabel: "CVR number",
    placeholder: "36213728",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  SE: {
    raCode: "RA000544",
    spellings: swedenSpellings,
    countryName: "Sweden",
    idLabel: "Organisation number",
    placeholder: "5560985801",
    formatHint: "10 digits, optionally written as NNNNNN-NNNN",
    // 10 pure digits OR NNNNNN-NNNN (with dash).
    formatPattern: /^\d{10}$|^\d{6}-\d{4}$/,
  },
  FR: {
    raCode: "RA000189",
    sameNumberAuthorities: ["RA000192", "RA001129"],
    spellings: sirenSpellings,
    countryName: "France",
    idLabel: "SIREN number",
    placeholder: "542107651",
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  BE: {
    raCode: "RA000025",
    spellings: belgiumSpellings,
    padTo: 10,
    countryName: "Belgium",
    idLabel: "CBE / KBO number",
    placeholder: "0403.838.524",
    formatHint: "10 digits, with or without the dots (0403.838.524)",
    // GLEIF files the number dotted; the resolver searches both spellings.
    formatPattern: /^\d{4}\.?\d{3}\.?\d{3}$/,
  },
  BR: {
    raCode: "RA000681",
    spellings: brazilSpellings,
    padTo: 14,
    countryName: "Brazil",
    idLabel: "CNPJ",
    placeholder: "33.000.167/0001-01",
    formatHint: "14 digits (CNPJ), with or without punctuation",
    // 14 plain digits OR the punctuated XX.XXX.XXX/XXXX-XX form.
    formatPattern: /^\d{14}$|^\d{2}\.\d{3}\.\d{3}\/\d{4}-\d{2}$/,
  },
  IE: {
    raCode: "RA000402",
    spellings: irelandSpellings,
    countryName: "Ireland",
    idLabel: "CRO number",
    placeholder: "012345",
    formatHint: "Up to 6 digits",
    formatPattern: /^\d{1,6}$/,
  },
  PL: {
    raCode: "RA000484",
    padTo: 10,
    countryName: "Poland",
    idLabel: "KRS number",
    placeholder: "0000037171",
    formatHint: "10 digits",
    formatPattern: /^\d{10}$/,
  },
  AT: {
    raCode: "RA000017",
    spellings: austriaSpellings,
    countryName: "Austria",
    idLabel: "Firmenbuchnummer",
    placeholder: "FN123456a",
    formatHint: "FN + digits + letter suffix (e.g. FN 237338 p or FN123456a)",
    // Optional "FN" prefix + optional space + digits + optional space + single letter suffix.
    formatPattern: /^(?:FN\s*)?\d+\s*[a-z]?$/i,
  },
  EE: {
    raCode: "RA000181",
    padTo: 8,
    countryName: "Estonia",
    idLabel: "Registration code",
    placeholder: "10138896",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  LV: {
    raCode: "RA000423",
    padTo: 11,
    countryName: "Latvia",
    idLabel: "Registration number",
    placeholder: "40003571815",
    formatHint: "11 digits",
    formatPattern: /^\d{11}$/,
  },
  LT: {
    raCode: "RA000430",
    padTo: 9,
    countryName: "Lithuania",
    idLabel: "JAR code",
    placeholder: "302511363",
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  CY: {
    raCode: "RA000161",
    spellings: cyprusSpellings,
    countryName: "Cyprus",
    idLabel: "Registration number (HE number)",
    placeholder: "HE 449149",
    formatHint: "HE followed by up to 6 digits",
    formatPattern: /^(HE|ΗΕ)?\s?\d{1,6}$/i,
  },
  IL: {
    raCode: "RA000406",
    countryName: "Israel",
    idLabel: "Company or partnership number (מספר תאגיד)",
    placeholder: "516478872",
    // 1,378 ISSUED records under RA000406 (Israel Corporations Authority),
    // every one a bare 9-digit corporate number, 2026-11-10.
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  SI: {
    raCode: "RA000529",
    countryName: "Slovenia",
    idLabel: "Registration number (matična številka)",
    placeholder: "5043611000",
    // 3,077 ISSUED records under RA000529 (AJPES Slovenian Business
    // Register), every one a bare ten-digit number, 2026-11-12. The register
    // itself also issues 93 numbers with a letter in the eighth place.
    formatHint: "10 characters",
    formatPattern: /^\d{7}[0-9A-Z]\d{2}$/,
  },
  MT: {
    raCode: "RA000443",
    spellings: maltaSpellings,
    countryName: "Malta",
    idLabel: "Registration number (C-number)",
    placeholder: "C 113927",
    formatHint: "Letter prefix + number, e.g. C 12345",
    // Short letter prefix (commonly C) + digits, with or without a space.
    formatPattern: /^[A-Z]{1,3}\s*\d+$/i,
  },
  CZ: {
    raCode: "RA000163",
    padTo: 8,
    // 30,167 records under RA000163, 400 of 400 sampled a bare 8-digit IČO,
    // 2026-12-23.
    countryName: "Czechia",
    idLabel: "IČO number",
    placeholder: "45274649",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  SK: {
    raCode: "RA000526",
    padTo: 8,
    countryName: "Slovakia",
    idLabel: "IČO number",
    placeholder: "31320155",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  HR: {
    raCode: "RA000156",
    padTo: 9,
    countryName: "Croatia",
    // GLEIF files the court register's MBS (400 of 400 sampled, 23 Dec 2026),
    // never the 11-digit OIB this entry used to ask for.
    idLabel: "MBS (court register number)",
    placeholder: "080000604",
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  SG: {
    raCode: "RA000523",
    countryName: "Singapore",
    idLabel: "UEN",
    placeholder: "196700240H",
    formatHint: "9–10 alphanumeric characters",
    // Local companies: 9 digits + check letter. Foreign/other: various.
    // Accept 9-10 alphanumeric chars as the common denominator.
    formatPattern: /^[A-Z0-9]{9,10}$/i,
  },
  CA: {
    raCode: "RA000072",
    spellings: canadaSpellings,
    countryName: "Canada",
    idLabel: "Corporation number",
    placeholder: "1234567",
    formatHint: "7–9 digits (federal corporations)",
    formatPattern: /^\d{7,9}$/,
  },
  GR: {
    raCode: "RA000685",
    countryName: "Greece",
    idLabel: "Αριθμός ΓΕΜΗ (GEMI number)",
    placeholder: "160228803000",
    // ΓΕΜΗ numbers are 9-12 digits. GLEIF stores some zero-padded to 12 and
    // some not, and the ΓΕΜΗ API accepts either, so do not normalise here.
    formatHint: "9–12 digits",
    formatPattern: /^\d{9,12}$/,
  },
  RS: {
    raCode: "RA000517",
    countryName: "Serbia",
    idLabel: "Matični broj (APR registration number)",
    placeholder: "17162543",
    // 295 of the 304 Serbian GLEIF records sit under RA000517 (APR), every one
    // an 8-digit matični broj, 2026-09-17.
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  TW: {
    raCode: "RA000551",
    countryName: "Taiwan",
    idLabel: "Unified Business Number (統一編號)",
    placeholder: "22099131",
    // 504 ISSUED records under RA000551 (Ministry of Economic Affairs), every
    // one a bare 8-digit UBN, 2026-10-29. RA001009 (FSC) files funds.
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
  AR: {
    raCode: "RA000009",
    sameNumberAuthorities: ["RA000010", "RA000800"],
    // ARCA, the Registro Nacional de Sociedades and the CNV all file the CUIT,
    // bare or hyphenated — read off the GLEIF AR records on 2026-11-11.
    spellings: cuitSpellings,
    countryName: "Argentina",
    idLabel: "CUIT",
    placeholder: "30-50000173-5",
    formatHint: "11 digits, e.g. 30-50000173-5",
    formatPattern: /^\d{2}-?\d{8}-?\d$/,
  },
  JP: {
    raCode: "RA000412",
    sameNumberAuthorities: ["RA001075"],
    // The Legal Affairs Bureau files the 12-digit company registration
    // number (2,564 ISSUED, mostly hyphenated); the NTA's corporate-number
    // site the 13-digit corporate number (198 ISSUED) — 2026-11-16.
    // RA000413 (the FSA's fund register) files fund codes and is left out.
    spellings: corporateNumberSpellings,
    countryName: "Japan",
    idLabel: "Corporate number (法人番号)",
    placeholder: "2021001021865",
    formatHint: "13 digits, or the 12-digit company registration number",
    formatPattern: /^(\d{13}|\d{4}-?\d{2}-?\d{6})$/,
  },
  PE: {
    raCode: "RA000689",
    sameNumberAuthorities: ["RA000482", "RA000979", "RA000980"],
    // SUNAT, SUNARP, the SMV and the SBS all file the RUC, always bare —
    // read off the 654 GLEIF PE records on 2026-11-12.
    countryName: "Peru",
    idLabel: "RUC",
    placeholder: "20100047218",
    formatHint: "11 digits",
    formatPattern: /^\d{11}$/,
  },
  BG: {
    raCode: "RA000065",
    sameNumberAuthorities: ["RA000730", "RA000731"],
    // BULSTAT and the public-benefit non-profit register file the same ЕИК.
    // RA000066 (the Financial Supervision Commission) files funds' codes and
    // is left out.
    countryName: "Bulgaria",
    idLabel: "ЕИК (UIC)",
    placeholder: "831642181",
    formatHint: "9 digits",
    formatPattern: /^\d{9}$/,
  },
  UA: {
    raCode: "RA000567",
    sameNumberAuthorities: ["RA001026", "RA001027"],
    padTo: 8,
    // The National Securities and Stock Market Commission and the National
    // Bank file the same EDRPOU for the companies they register — 15 % of
    // Ukrainian LEIs, read off all 303 UA records on 2026-09-14.
    countryName: "Ukraine",
    idLabel: "EDRPOU code",
    placeholder: "35265987",
    formatHint: "8 digits",
    formatPattern: /^\d{8}$/,
  },
};

/**
 * Alphabetical by country name. UK is the default selected value (set in
 * App.tsx state) but sits in its natural A–Z position in the list.
 *
 * Derived from RA_CODES rather than hand-listed: the hand-listed version had
 * silently omitted New Zealand, so a country with a correct RA code, a format
 * hint and a working backend mapping could not be picked at all. Greece was
 * missing from the file entirely, having been added to the backend map when
 * the ΓΕΜΗ adapter shipped. Neither produced an error — an option that does
 * not exist simply is not there to notice.
 */
export const COUNTRY_OPTIONS: { code: string; entry: RaEntry }[] = Object.entries(RA_CODES)
  .map(([code, entry]) => ({ code, entry }))
  .sort((a, b) => a.entry.countryName.localeCompare(b.entry.countryName, "en"));

/**
 * Returns true if `value` is empty, the country has no pattern defined,
 * or `value` matches the country's formatPattern.
 *
 * Validation is advisory — callers should warn but not block submission.
 */
export function validateNationalId(countryCode: string, value: string): boolean {
  const trimmed = value.trim();
  if (!trimmed) return true;
  const entry = RA_CODES[countryCode];
  const pattern = entry?.formatPattern;
  if (!pattern) return true;
  // A number missing only its leading zeros is searched with them, so it is
  // not an unexpected format.
  return pattern.test(trimmed) || pattern.test(canonicalNumber(entry, trimmed));
}

/**
 * The RA code a reverse lookup should be scoped to — the country's authority,
 * refined by the registration number where the country has sub-registries.
 *
 * Callers should always pass the number they have. `RA_CODES[c].raCode` alone
 * answers "which registry is this country's", which is not the same question
 * as "which registry is this company in", and for GB the two differ for every
 * Scottish and Northern Irish company.
 *
 * Returns "" for an unknown country, which leaves the GLEIF query unscoped —
 * a wider search rather than a wrong one.
 */
export function raCodeFor(countryCode: string, value = ""): string {
  const entry = RA_CODES[countryCode];
  if (!entry) return "";
  const trimmed = value.trim().toUpperCase();
  if (trimmed) {
    for (const rule of entry.subRegistries ?? []) {
      if (rule.prefixes.some((p) => trimmed.startsWith(p))) return rule.raCode;
    }
  }
  return entry.raCode;
}

/**
 * What a reverse lookup actually sends to GLEIF: every spelling of the number
 * and every authority that files it. GLEIF reads a comma in a filter value as
 * OR, so this stays one request per field.
 *
 * `raCode` is the one `raCodeFor()` chose. Where it belongs to an entry with
 * `sameNumberAuthorities`, the scope widens to all of them (sorted, so the
 * request is stable).
 */
export function nationalIdQuery(
  raCode: string,
  value: string,
): { values: string[]; raCodes: string[] } {
  const entry = Object.values(RA_CODES).find(
    (e) =>
      e.raCode === raCode ||
      (e.sameNumberAuthorities ?? []).includes(raCode) ||
      (e.subRegistries ?? []).some((r) => r.raCode === raCode),
  );
  if (!entry) return { values: [value.trim()], raCodes: raCode ? [raCode] : [] };
  const number = canonicalNumber(entry, value);
  return {
    values: entry.spellings ? entry.spellings(number) : [number],
    raCodes: entry.sameNumberAuthorities
      ? [entry.raCode, ...entry.sameNumberAuthorities].sort()
      : [raCode],
  };
}
