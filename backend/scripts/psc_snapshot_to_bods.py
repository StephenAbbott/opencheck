"""Companies House's PSC snapshot as a BODS v0.4 series, for a set of companies.

The daily snapshot (``persons-with-significant-control-snapshot-YYYY-MM-DD.zip``)
holds every person with significant control the register has recorded since
April 2016, current and ended, with the day each was notified and the day each
ceased. This script reads it once, keeps the companies named in ``--companies``
and writes what the register says about them as BODS statements that follow the
standard's information-update rules:

* a PSC still on the register is one relationship statement, ``recordStatus:
  new``, dated the day it was notified;
* a PSC that has ceased is **two** statements with one ``recordId``: the ``new``
  one dated the day it was notified, and a ``closed`` one dated the day it
  ceased, carrying the interests' ``endDate``. Read in ``statementDate`` order
  they are the history of the relationship; a viewer that steps through
  statement dates (Open Ownership's timeslider) shows the owner arrive and
  leave.

Every statement is built by ``map_companies_house`` — the mapper a lookup uses
— so a company here reads as it does on opencheck.world. A UK company named as
a PSC shares its ``recordId`` with the same company when it is in the set
itself, so chains join up; where both exist the statement with the company's
own particulars is the one kept.

``--basic-data`` is Companies House's free "Basic company data" file
(``BasicCompanyDataAsOneFile-YYYY-MM-DD.zip``). With it each company carries
its name, incorporation date, status and registered office; without it a
company is "Company <number>". The snapshot holds no company names of its own.

Dates here are the register's valid time: when control began and ended, as
filed. The snapshot does not say when each notification reached the register.

Usage (from backend/)::

    uv run python scripts/psc_snapshot_to_bods.py \\
        --companies numbers.txt --out story.jsonl.gz \\
        --snapshot-file psc-snapshot.zip --basic-data BasicCompanyData.zip

Without ``--snapshot-file`` the newest snapshot is streamed from Companies
House (about 2.2 GB; nothing is written to disk).
"""

from __future__ import annotations

import argparse
import copy
import csv
import gzip
import io
import json
import logging
import sys
import zipfile
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import IO, Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from opencheck import psc_graph  # noqa: E402
from opencheck.identifiers import normalise_ch_company_number  # noqa: E402

log = logging.getLogger("psc_snapshot_to_bods")

_STATEMENT_KIND = "persons-with-significant-control-statement"
_SKIPPED_KINDS = ("totals#", "exemptions")


def read_company_numbers(path: Path) -> set[str]:
    """The company numbers in *path*: one per line, ``#`` comments allowed,
    each brought to the register's eight-character form."""
    wanted: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.split("#", 1)[0].strip()
        if not text:
            continue
        wanted.add(normalise_ch_company_number(text) or text.upper())
    return wanted


def collect_items(
    records: Iterable[dict[str, Any]], wanted: set[str]
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    """The snapshot's PSC items and PSC statements for the *wanted* companies,
    each keyed by company number, in the snapshot's order."""
    pscs: dict[str, list[dict[str, Any]]] = defaultdict(list)
    statements: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        number = str(record.get("company_number") or "")
        if number not in wanted:
            continue
        data = record.get("data")
        if not isinstance(data, dict):
            continue
        kind = str(data.get("kind") or "")
        if kind.startswith(_SKIPPED_KINDS):
            continue
        (statements if kind == _STATEMENT_KIND else pscs)[number].append(data)
    return dict(pscs), dict(statements)


def _iso_date(value: str) -> str | None:
    """``DD/MM/YYYY`` (the basic data file) as ``YYYY-MM-DD``."""
    parts = value.strip().split("/")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        return None
    day, month, year = parts
    return f"{year}-{month.zfill(2)}-{day.zfill(2)}"


def profile_from_basic_row(row: dict[str, str]) -> dict[str, Any]:
    """One row of the basic company data file, in the shape of the register's
    company profile — the fields the mapper reads, and no others."""
    get = lambda key: (row.get(key) or "").strip()  # noqa: E731
    profile: dict[str, Any] = {
        "company_name": get("CompanyName"),
        "company_number": get("CompanyNumber"),
    }
    status = get("CompanyStatus")
    if status:
        profile["company_status"] = status.lower().replace(" ", "-")
    created = _iso_date(get("IncorporationDate"))
    if created:
        profile["date_of_creation"] = created
    address = {
        "care_of": get("RegAddress.CareOf"),
        "po_box": get("RegAddress.POBox"),
        "address_line_1": get("RegAddress.AddressLine1"),
        "address_line_2": get("RegAddress.AddressLine2"),
        "locality": get("RegAddress.PostTown"),
        "region": get("RegAddress.County"),
        "country": get("RegAddress.Country"),
        "postal_code": get("RegAddress.PostCode"),
    }
    address = {k: v for k, v in address.items() if v}
    if address:
        profile["registered_office_address"] = address
    return profile


def _open_basic_data(path: Path) -> Iterator[dict[str, str]]:
    """Rows of the basic company data file, from its zip or a bare CSV. The
    file's header pads some column names with a leading space."""

    def rows(handle: IO[str]) -> Iterator[dict[str, str]]:
        reader = csv.reader(handle)
        header = [name.strip() for name in next(reader, [])]
        for values in reader:
            yield dict(zip(header, values, strict=False))

    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as archive:
            member = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
            with archive.open(member) as raw:
                yield from rows(io.TextIOWrapper(raw, encoding="utf-8", errors="replace"))
    else:
        with path.open(encoding="utf-8", errors="replace", newline="") as handle:
            yield from rows(handle)


def load_profiles(path: Path, wanted: set[str]) -> dict[str, dict[str, Any]]:
    """A profile for each *wanted* company the basic data file lists. A company
    no longer on the register is not in the file and gets none."""
    profiles: dict[str, dict[str, Any]] = {}
    for row in _open_basic_data(path):
        number = (row.get("CompanyNumber") or "").strip()
        if number in wanted:
            profiles[number] = profile_from_basic_row(row)
    return profiles


def _bundle(
    number: str,
    profile: dict[str, Any],
    pscs: list[dict[str, Any]],
    statements: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "source_id": "companies_house",
        "company_number": number,
        "profile": profile,
        "officers": {},
        "pscs": {"items": pscs},
        "psc_statements": {"items": statements},
        "related_companies": {},
    }


def _opened(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The items as the register held them before any ceased: no ``ceased_on``."""
    out = []
    for item in items:
        if item.get("ceased_on"):
            item = {k: v for k, v in item.items() if k != "ceased_on"}
        out.append(item)
    return out


def company_series(
    number: str,
    profile: dict[str, Any],
    pscs: list[dict[str, Any]],
    statements: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """One company's statements: every party once, and each relationship as
    its ``new`` statement plus, where it has ended, its ``closed`` one."""
    from opencheck.bods.declaration import stamp_bundle
    from opencheck.bods.mapper import map_companies_house

    def mapped(
        psc_items: list[dict[str, Any]], stmt_items: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        bundle = map_companies_house(_bundle(number, profile, psc_items, stmt_items))
        return stamp_bundle(
            list(bundle.statements), source_id="companies_house", hit_id=number, record=False
        )

    as_filed = mapped(copy.deepcopy(pscs), copy.deepcopy(statements))
    ended = any(i.get("ceased_on") for i in pscs) or any(i.get("ceased_on") for i in statements)
    if not ended:
        return as_filed

    closed_ids = {
        s["recordId"]
        for s in as_filed
        if s.get("recordType") == "relationship" and s.get("recordStatus") == "closed"
    }
    openings = [
        s
        for s in mapped(_opened(pscs), _opened(statements))
        if s.get("recordType") == "relationship" and s["recordId"] in closed_ids
    ]
    return openings + as_filed


def _richness(statement: dict[str, Any]) -> int:
    return len(json.dumps(statement.get("recordDetails") or {}))


def merge_series(per_company: Iterable[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Every company's statements as one file: a party named by several
    companies is published once (the fullest statement wins, so a company's
    own record beats its mention as someone's PSC), parties come before the
    relationships that name them, and relationships run in date order."""
    parties: dict[str, dict[str, Any]] = {}
    relationships: dict[str, dict[str, Any]] = {}
    for statements in per_company:
        for statement in statements:
            if statement.get("recordType") == "relationship":
                relationships.setdefault(statement["statementId"], statement)
                continue
            held = parties.get(statement["recordId"])
            if held is None or _richness(statement) > _richness(held):
                parties[statement["recordId"]] = statement
    ordered = sorted(
        relationships.values(),
        key=lambda s: (
            s.get("statementDate") or "",
            s.get("recordStatus") == "closed",
            s["recordId"],
        ),
    )
    return list(parties.values()) + ordered


def convert(
    records: Iterable[dict[str, Any]],
    wanted: set[str],
    profiles: dict[str, dict[str, Any]],
    *,
    snapshot_date: str | None = None,
) -> tuple[list[dict[str, Any]], Counter[str]]:
    """The series for the *wanted* companies, and what was counted on the way.

    With *snapshot_date* every party statement is dated that day — the day the
    register held the particulars published — and not the day the script ran.
    A relationship keeps the register's notified and ceased days."""
    pscs, psc_statements = collect_items(records, wanted)
    counts: Counter[str] = Counter()
    per_company: list[list[dict[str, Any]]] = []
    for number in sorted(wanted):
        items = pscs.get(number, [])
        stmt_items = psc_statements.get(number, [])
        if not items and not stmt_items:
            counts["companies_not_in_snapshot"] += 1
            continue
        counts["companies"] += 1
        counts["psc_items"] += len(items)
        counts["psc_items_ceased"] += sum(1 for i in items if i.get("ceased_on"))
        counts["psc_statements"] += len(stmt_items)
        if number not in profiles:
            counts["companies_without_profile"] += 1
        per_company.append(
            company_series(number, profiles.get(number, {}), items, stmt_items)
        )
    merged = merge_series(per_company)
    for statement in merged:
        if snapshot_date and statement.get("recordType") != "relationship":
            statement["statementDate"] = snapshot_date
        counts[f"{statement.get('recordType')}:{statement.get('recordStatus')}"] += 1
    counts["statements"] = len(merged)
    return merged, counts


def write_jsonl(statements: Iterable[dict[str, Any]], out: Path) -> None:
    opener = gzip.open if out.suffix == ".gz" else open
    with opener(out, "wt", encoding="utf-8") as handle:  # type: ignore[operator]
        for statement in statements:
            handle.write(json.dumps(statement, ensure_ascii=False, separators=(",", ":")))
            handle.write("\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--companies", required=True, type=Path, help="company numbers, one per line"
    )
    parser.add_argument(
        "--out", required=True, type=Path, help="BODS statements, .jsonl or .jsonl.gz"
    )
    parser.add_argument("--snapshot-file", type=Path, help="a snapshot zip already on disk")
    parser.add_argument("--date", help="snapshot date YYYY-MM-DD (default: the newest published)")
    parser.add_argument(
        "--basic-data", type=Path, help="the basic company data zip or CSV, for names"
    )
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    wanted = read_company_numbers(args.companies)
    if not wanted:
        parser.error(f"{args.companies} names no company")
    if args.snapshot_file:
        url = f"file://{args.snapshot_file.resolve()}"
    elif args.date:
        url = psc_graph.snapshot_url(args.date)
    else:
        url = psc_graph.latest_snapshot_url()
    profiles = load_profiles(args.basic_data, wanted) if args.basic_data else {}
    log.info("reading %s for %d companies (%d with a profile)", url, len(wanted), len(profiles))
    with psc_graph._open_snapshot(url) as stream:
        statements, counts = convert(
            psc_graph.iter_snapshot_records(stream),
            wanted,
            profiles,
            snapshot_date=args.date or psc_graph.snapshot_date_from_url(url),
        )
    write_jsonl(statements, args.out)
    print(json.dumps({"out": str(args.out), "snapshot": url, **dict(sorted(counts.items()))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
