#!/usr/bin/env python3
"""Build OpenCheck's extract of NRGI's National Oil Company Database.

    python3 scripts/build_nrgi_noc.py --download --edition "December 2026"
    python3 scripts/build_nrgi_noc.py --csv NRGI-NOCdatabase-FullDataset.csv \\
        --edition "December 2026"

What it reads
-------------
The Natural Resource Governance Institute's National Oil Company Database
(https://www.nationaloilcompanydata.org/) publishes one keyless CSV of the
whole database at ``/api/export`` (~35 MB, served as
``NRGI-NOCdatabase-FullDataset.csv``, no ``Last-Modified``). Licence: CC BY-SA
4.0; NRGI says the data is not intended for use in investment decisions.

The file, measured on 1 Jan 2027 (edition "December 2026")
----------------------------------------------------------
* 149,285 rows, one per company × indicator × unit × year × data source;
  60,698 carry a value. 71 national oil companies in 61 countries, years
  2011–2025.
* **One figure can be stated twice.** For ENH, GNPC, NNPC, Petroci and SNH,
  NRGI holds a row from the company's own reports and another from the
  country's EITI report (or Ghana's PIAC), and 176 of those pairs disagree.
  The order of the two rows changes between editions, so it decides nothing:
  see "When two sources disagree".
* Money comes twice: ``LCU million`` (the company's reporting currency) and
  ``USD million``. Most USD rows say in ``notes`` that NRGI converted them
  with World Bank exchange rates. Only the USD rows are kept, with that note
  carried as ``converted``.
* Percentages are written ``59%``; numbers carry float noise; reporting
  questions answer ``YES`` / ``NO``. Two indicator names end in a space
  (``Reserves ``, ``NOC operator of fields abroad? ``).
* There is **no ownership, no state share and no identifier** in the file:
  companies are keyed by a short name (``Equinor``, ``Qatar Energy``).

What the extract keeps
----------------------
Only the indicators the Climate & ESG card shows (``FIGURES`` and
``ANSWERS``), per company and year, plus each year's data source (company
reporting, EITI or Ghana's PIAC) and the source documents NRGI cites. All 71
companies are kept so a crosswalk change needs no rebuild. The LEI join is
the reviewed crosswalk committed at
``opencheck/data/nrgi_noc_lei_crosswalk.csv``; nothing here matches names.

When two sources disagree
-------------------------
* The company's own reports come first, then EITI, then PIAC
  (``SOURCE_ORDER``). A figure only a later source states is kept.
* Transfers to government (the total, its breakdown and its share of
  revenue) are taken from **one** source per year, the first that states a
  total, so a breakdown is never set under another source's total.
* A figure whose source is not the year's ``data_source`` is named in
  ``figure_sources``; the card labels it.
* Whether a report was audited, under IFRS or qualified is a fact about the
  report the row came from. EITI and PIAC rows answer it for the EITI or PIAC
  report (NNPC's always say NO beside the company's YES), so those answers
  are never read as the company's.

The builder refuses a changed header, fewer than ``MIN_ROWS`` rows or
``MIN_COMPANIES`` companies, or more than ``MAX_MALFORMED`` unreadable values,
and writes nothing when it refuses. Standard library only.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import re
import sys
import urllib.request
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

EXPORT_URL = "https://www.nationaloilcompanydata.org/api/export"
SCHEMA_VERSION = "1"
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "opencheck" / "data" / "nrgi_noc.json.gz"

HEADER = [
    "company", "country", "countryISO", "dataSource", "region", "productionLevel",
    "productionGroup", "audited", "indicatorGroup", "indicatorName", "units", "year",
    "observation", "notes", "source",
]
MIN_ROWS = 100_000
MIN_COMPANIES = 60
MAX_MALFORMED = 50

#: key → (indicatorName as filed, stripped; units as filed).
FIGURES: dict[str, tuple[str, str]] = {
    "total_revenue": ("Total revenue", "USD million"),
    "net_income": ("Net income after taxes", "USD million"),
    "transfers_total": ("Total transfers to government", "USD million"),
    "royalties": ("Royalties", "USD million"),
    "income_tax": ("Income tax", "USD million"),
    "dividends": ("Dividends", "USD million"),
    "bonus_payments": ("Bonus payments", "USD million"),
    "profit_petroleum": ("Proceeds of state profit/equity petroleum", "USD million"),
    "other_transfers": ("Other transfers to government", "USD million"),
    "transfers_share_of_revenue": ("NOC transfers to government / total NOC revenues", "%"),
    "total_assets": ("Total assets", "USD million"),
    "total_liabilities": ("Total liabilities", "USD million"),
    "production_boe_d": ("Oil & gas production", "barrels of oil equiv./day"),
    "reserves_boe": ("Reserves", "barrels of oil equivalent"),
    "employees": ("Employees", "number of employees"),
}
#: key → reporting question as filed (stripped).
ANSWERS: dict[str, str] = {
    "audited": "Report audited by independent external auditor?",
    "ifrs": "Report presented according to International Financial Reporting Standards (IFRS)?",
    "qualified_opinion": "Auditor opinion issued with qualification?",
    "shares_traded": "Any shares publicly traded?",
}
_FIGURE_KEYS = {v: k for k, v in FIGURES.items()}
_ANSWER_KEYS = {v: k for k, v in ANSWERS.items()}
#: Data sources NRGI names, in its words; "None" means none is named.
DATA_SOURCES = {"Company Reporting", "EITI", "PIAC"}
#: Which source wins when two state the same figure for a year.
SOURCE_ORDER = ("Company Reporting", "EITI", "PIAC")
#: Taken from one source per year, never mixed.
TRANSFER_KEYS = frozenset({
    "transfers_total", "royalties", "income_tax", "dividends", "bonus_payments",
    "profit_petroleum", "other_transfers", "transfers_share_of_revenue",
})
#: Answers about the report itself, so only the company's own report counts.
REPORT_ANSWERS = frozenset({"audited", "ifrs", "qualified_opinion"})
THIRD_PARTY_SOURCES = frozenset({"EITI", "PIAC"})
MAX_DOCUMENTS = 4
_CONVERTED = re.compile(r"transformed from local currency", re.I)


class RefusedError(RuntimeError):
    """The file is not the one this builder was written for."""


def _number(text: str) -> float | None:
    raw = text.strip().rstrip("%").replace(",", "")
    if not raw:
        return None
    return round(float(raw), 2)


def _rank(source: str) -> int:
    return SOURCE_ORDER.index(source) if source in SOURCE_ORDER else len(SOURCE_ORDER)


def _company_year(year: str, by_source: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """One company-year from what each source states for it, by the rules in
    the module docstring. ``None`` when nothing the card shows is stated."""
    ranked = sorted(by_source, key=lambda s: (_rank(s), s))
    with_transfers = [s for s in ranked if TRANSFER_KEYS & by_source[s]["figures"].keys()]
    transfers_from = next(
        (s for s in with_transfers if "transfers_total" in by_source[s]["figures"]),
        with_transfers[0] if with_transfers else None,
    )
    figures: dict[str, float] = {}
    answers: dict[str, bool] = {}
    chosen: dict[str, str] = {}
    used: list[str] = []
    for source in ranked:
        kept = False
        for key, value in by_source[source]["figures"].items():
            if key in figures or (key in TRANSFER_KEYS and source != transfers_from):
                continue
            figures[key], chosen[key], kept = value, source, True
        for key, answer in by_source[source]["answers"].items():
            if key in answers or (key in REPORT_ANSWERS and source in THIRD_PARTY_SOURCES):
                continue
            answers[key], kept = answer, True
        if kept:
            used.append(source)
    if not figures and not answers:
        return None
    counts = Counter(chosen.values())
    main = max(used, key=lambda s: (counts[s], -_rank(s)))
    documents: list[str] = []
    for source in sorted(used, key=lambda s: s != main):
        documents += [d for d in by_source[source]["documents"] if d not in documents]
    entry: dict[str, Any] = {
        "year": year,
        "figures": figures,
        "answers": answers,
        "data_source": main if main in DATA_SOURCES else None,
        "converted": any(chosen[k] == s for s in used for k in by_source[s]["converted"] if k in chosen),
        "documents": documents[:MAX_DOCUMENTS],
    }
    others = {k: s for k, s in chosen.items() if s != main and s in DATA_SOURCES}
    if others:
        entry["figure_sources"] = others
    return entry


def build(
    rows: list[dict[str, str]],
    *,
    edition: str | None,
    built_at: str,
    min_companies: int = MIN_COMPANIES,
) -> dict[str, Any]:
    companies: dict[str, dict[str, Any]] = {}
    #: company → year → data source → what that source states
    stated: dict[str, dict[str, dict[str, dict[str, Any]]]] = defaultdict(lambda: defaultdict(dict))
    malformed = 0
    for row in rows:
        name = (row.get("company") or "").strip()
        if not name:
            malformed += 1
            continue
        companies.setdefault(
            name,
            {
                "name": name,
                "country": (row.get("country") or "").strip(),
                "country_iso3": (row.get("countryISO") or "").strip(),
                "region": (row.get("region") or "").strip(),
                "production_level": (row.get("productionLevel") or "").strip(),
                "production_group": (row.get("productionGroup") or "").strip(),
            },
        )
        obs = (row.get("observation") or "").strip()
        if not obs:
            continue
        year = (row.get("year") or "").strip()
        if not re.fullmatch(r"\d{4}", year):
            malformed += 1
            continue
        ind = (row.get("indicatorName") or "").strip()
        units = (row.get("units") or "").strip()
        ds = (row.get("dataSource") or "").strip()
        fkey = _FIGURE_KEYS.get((ind, units))
        akey = _ANSWER_KEYS.get(ind) if units == "question" else None
        if fkey is None and akey is None:
            continue
        entry = stated[name][year].setdefault(
            ds, {"figures": {}, "answers": {}, "converted": set(), "documents": []}
        )
        if akey is not None:
            if obs not in ("YES", "NO"):
                malformed += 1
                continue
            entry["answers"][akey] = obs == "YES"
        else:
            try:
                value = _number(obs)
            except ValueError:
                malformed += 1
                continue
            if value is None:
                continue
            assert fkey is not None
            entry["figures"][fkey] = value
            if units == "USD million" and _CONVERTED.search(row.get("notes") or ""):
                entry["converted"].add(fkey)
        doc = (row.get("source") or "").strip()
        if doc and doc not in entry["documents"]:
            entry["documents"].append(doc)
    if malformed > MAX_MALFORMED:
        raise RefusedError(f"{malformed} unreadable rows (more than {MAX_MALFORMED})")
    if len(companies) < min_companies:
        raise RefusedError(f"only {len(companies)} companies (expected at least {min_companies})")
    out: dict[str, Any] = {}
    for name in sorted(companies):
        company = dict(companies[name])
        by_year = stated[name] if name in stated else {}
        company_years = [
            entry
            for year in sorted(by_year, reverse=True)
            if (entry := _company_year(year, by_year[year])) is not None
        ]
        company["years"] = company_years
        out[name] = company
    return {
        "meta": {
            "schema_version": SCHEMA_VERSION,
            "built_at": built_at,
            "edition": edition,
            "source_url": EXPORT_URL,
            "rows": len(rows),
            "companies": len(companies),
            "malformed": malformed,
        },
        "companies": out,
    }


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != HEADER:
            raise RefusedError(f"unexpected header: {reader.fieldnames}")
        rows = list(reader)
    if len(rows) < MIN_ROWS:
        raise RefusedError(f"only {len(rows)} rows (expected at least {MIN_ROWS})")
    return rows


def download(dest: Path) -> None:
    req = urllib.request.Request(EXPORT_URL, headers={"User-Agent": "OpenCheck (opencheck.world)"})
    with urllib.request.urlopen(req, timeout=300) as resp, dest.open("wb") as f:  # noqa: S310
        while chunk := resp.read(1 << 20):
            f.write(chunk)


def write(data: dict[str, Any], out: Path) -> None:
    """One company per line, so a rebuild's diff reads company by company.
    The gzip header carries no time, so an unchanged extract is unchanged."""
    lines = ['{"meta": ' + json.dumps(data["meta"], sort_keys=True, ensure_ascii=False) + ',',
             ' "companies": {']
    items = list(data["companies"].items())
    for i, (name, company) in enumerate(items):
        sep = "," if i < len(items) - 1 else ""
        lines.append(f"  {json.dumps(name, ensure_ascii=False)}: "
                     f"{json.dumps(company, sort_keys=True, ensure_ascii=False)}{sep}")
    lines.append(" }}")
    text = "\n".join(lines) + "\n"
    json.loads(text)  # the file must read back
    tmp = out.with_suffix(out.suffix + ".tmp")
    with tmp.open("wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, filename="") as gz:
        gz.write(text.encode("utf-8"))
    tmp.replace(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--csv", type=Path, help="a downloaded export")
    src.add_argument("--download", action="store_true", help=f"download {EXPORT_URL}")
    ap.add_argument("--edition", help='NRGI\'s edition label, as on its homepage ("December 2025")')
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--work", type=Path, default=Path("/tmp/nrgi_noc"))
    args = ap.parse_args(argv)
    path = args.csv
    if args.download:
        args.work.mkdir(parents=True, exist_ok=True)
        path = args.work / "NRGI-NOCdatabase-FullDataset.csv"
        download(path)
    try:
        rows = read_csv(path)
        built_at = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
        data = build(rows, edition=args.edition, built_at=built_at)
    except RefusedError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    write(data, args.out)
    filled = sum(len(c["years"]) for c in data["companies"].values())
    print(f"wrote {args.out}: {data['meta']['companies']} companies, {filled} company-years")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
