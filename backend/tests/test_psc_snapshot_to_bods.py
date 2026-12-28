"""The PSC snapshot as a BODS series (``scripts/psc_snapshot_to_bods.py``).

The snapshot gives each person with significant control a notified day and,
once ended, a ceased day. The script publishes that as the standard's
information updates ask: one ``recordId`` per relationship, a ``new`` statement
when it began and a ``closed`` one when it ended. These tests pin that shape on
a small group whose owner changes hands, in the register's own record layout.
"""

from __future__ import annotations

import csv
import gzip
import importlib.util
import json
import zipfile
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "psc_snapshot_to_bods.py"
_spec = importlib.util.spec_from_file_location("psc_snapshot_to_bods", _SCRIPT)
assert _spec and _spec.loader
series = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(series)

CORP = "corporate-entity-person-with-significant-control"
INDIV = "individual-person-with-significant-control"
STATEMENT = "persons-with-significant-control-statement"
MAJ = ["ownership-of-shares-75-to-100-percent"]

OPCO = "05783450"
OLD_PARENT = "09274988"
NEW_PARENT = "14500001"


def _uk(number: str) -> dict:
    return {
        "country_registered": "England",
        "place_registered": "Companies House",
        "registration_number": number,
    }


def _rec(company: str, kind: str, item_id: str, **data) -> dict:
    item = {
        "kind": kind,
        "etag": f"etag-{item_id}",
        "links": {"self": f"/company/{company}/persons-with-significant-control/x/{item_id}"},
        "notified_on": "2016-04-06",
        **data,
    }
    return {"company_number": company, "data": item}


RECORDS = [
    # The operating company: its first parent ceased the day the second arrived.
    _rec(
        OPCO, CORP, "old", name="Hospital Topco Limited", identification=_uk("9274988"),
        natures_of_control=MAJ, ceased_on="2020-01-08",
    ),
    _rec(
        OPCO, CORP, "new", name="New Parent Limited", identification=_uk(NEW_PARENT),
        natures_of_control=MAJ, notified_on="2020-01-08",
    ),
    # The new parent, itself in the set, held by a person.
    _rec(
        NEW_PARENT, INDIV, "person", name="Ms Ada Example",
        name_elements={"forename": "Ada", "surname": "Example"},
        natures_of_control=MAJ, notified_on="2019-11-01",
    ),
    # A company outside the set, and the snapshot's closing totals line.
    _rec("99999999", INDIV, "other", name="Mr Not Wanted", natures_of_control=MAJ),
    {"company_number": None, "data": {"kind": "totals#persons-of-significant-control-snapshot"}},
]

PROFILES = {
    OPCO: {"company_name": "MPT EXAMPLE LIMITED", "company_number": OPCO},
    NEW_PARENT: {"company_name": "NEW PARENT LIMITED", "company_number": NEW_PARENT},
}


@pytest.fixture
def converted() -> tuple[list[dict], dict]:
    statements, counts = series.convert(RECORDS, {OPCO, NEW_PARENT}, PROFILES)
    return statements, dict(counts)


def _relationships(statements: list[dict]) -> list[dict]:
    return [s for s in statements if s["recordType"] == "relationship"]


def _party_name(statements: list[dict], record_id: str) -> str:
    party = next(s for s in statements if s["recordId"] == record_id)
    details = party["recordDetails"]
    return details.get("name") or details["names"][0]["fullName"]


def test_an_ended_psc_is_a_new_statement_then_a_closed_one(converted) -> None:
    statements, _ = converted
    by_record: dict[str, list[dict]] = {}
    for rel in _relationships(statements):
        by_record.setdefault(rel["recordId"], []).append(rel)

    ended = [group for group in by_record.values() if len(group) == 2]
    assert len(ended) == 1, "one relationship ended, so one record has two statements"
    opening, closing = ended[0]
    assert (opening["recordStatus"], opening["statementDate"]) == ("new", "2016-04-06")
    assert (closing["recordStatus"], closing["statementDate"]) == ("closed", "2020-01-08")
    assert opening["statementId"] != closing["statementId"]
    assert all("endDate" not in i for i in opening["recordDetails"]["interests"])
    assert {i["endDate"] for i in closing["recordDetails"]["interests"]} == {"2020-01-08"}
    assert _party_name(statements, opening["recordDetails"]["interestedParty"]) == (
        "Hospital Topco Limited"
    )


def test_current_pscs_are_one_new_statement_each(converted) -> None:
    statements, _ = converted
    current = [
        r
        for r in _relationships(statements)
        if _party_name(statements, r["recordDetails"]["interestedParty"])
        in {"NEW PARENT LIMITED", "Ms Ada Example"}
    ]
    assert sorted((r["recordStatus"], r["statementDate"]) for r in current) == [
        ("new", "2019-11-01"),
        ("new", "2020-01-08"),
    ]


def test_a_company_named_as_a_psc_is_published_once_with_its_own_record(converted) -> None:
    statements, _ = converted
    record_ids = [s["recordId"] for s in statements if s["recordType"] != "relationship"]
    assert len(record_ids) == len(set(record_ids)), "a party is published once"

    numbered = [
        s
        for s in statements
        if s["recordType"] == "entity"
        and any(i.get("id") == NEW_PARENT for i in s["recordDetails"].get("identifiers", []))
    ]
    assert [s["recordDetails"]["name"] for s in numbered] == ["NEW PARENT LIMITED"]

    # ... and the chain joins: the operating company's new parent is the very
    # record the person controls.
    subject_of_person = next(
        r["recordDetails"]["subject"]
        for r in _relationships(statements)
        if _party_name(statements, r["recordDetails"]["interestedParty"]) == "Ms Ada Example"
    )
    assert subject_of_person == numbered[0]["recordId"]


def test_parties_come_first_and_relationships_run_in_date_order(converted) -> None:
    statements, _ = converted
    kinds = [s["recordType"] == "relationship" for s in statements]
    assert kinds == sorted(kinds), "every party precedes the first relationship"
    dates = [r["statementDate"] for r in _relationships(statements)]
    assert dates == sorted(dates)


def test_parties_are_dated_by_the_snapshot_when_its_date_is_known() -> None:
    statements, _ = series.convert(
        RECORDS, {OPCO, NEW_PARENT}, PROFILES, snapshot_date="2026-12-28"
    )
    parties = [s for s in statements if s["recordType"] != "relationship"]
    assert {s["statementDate"] for s in parties} == {"2026-12-28"}
    # A relationship keeps the register's own dates.
    assert "2026-12-28" not in {r["statementDate"] for r in _relationships(statements)}


def test_only_wanted_companies_are_read_and_counted(converted) -> None:
    statements, counts = converted
    assert "Not Wanted" not in json.dumps(statements)
    assert counts["companies"] == 2
    assert counts["psc_items"] == 3
    assert counts["psc_items_ceased"] == 1
    assert counts["relationship:closed"] == 1
    assert counts["relationship:new"] == 3


def test_a_withdrawn_psc_statement_opens_and_closes() -> None:
    records = [
        _rec(
            OPCO, STATEMENT, "s1", statement="no-individual-or-entity-with-signficant-control",
            ceased_on="2018-03-01",
        ),
    ]
    statements, counts = series.convert(records, {OPCO}, PROFILES)
    rels = _relationships(statements)
    assert [(r["recordStatus"], r["statementDate"]) for r in rels] == [
        ("new", "2016-04-06"),
        ("closed", "2018-03-01"),
    ]
    assert len({r["recordId"] for r in rels}) == 1
    assert counts["psc_statements"] == 1


def test_a_company_absent_from_the_snapshot_is_counted_not_invented() -> None:
    statements, counts = series.convert(RECORDS, {"00000001"}, {})
    assert statements == []
    assert counts["companies_not_in_snapshot"] == 1


def test_the_basic_data_file_gives_the_profile(tmp_path: Path) -> None:
    header = [
        "CompanyName", " CompanyNumber", "RegAddress.CareOf", "RegAddress.POBox",
        "RegAddress.AddressLine1", " RegAddress.AddressLine2", "RegAddress.PostTown",
        "RegAddress.County", "RegAddress.Country", "RegAddress.PostCode",
        "CompanyCategory", "CompanyStatus", "CountryOfOrigin", "DissolutionDate",
        "IncorporationDate",
    ]
    row = [
        "MPT EXAMPLE LIMITED", OPCO, "", "", "1 High Street", "", "LEEDS", "", "ENGLAND",
        "LS1 1AA", "Private Limited Company", "Active", "United Kingdom", "", "18/04/2006",
    ]
    csv_path = tmp_path / "BasicCompanyDataAsOneFile-2026-12-28.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerow(row)
        writer.writerow(["OTHER LIMITED", "99999999"] + [""] * 13)
    zip_path = tmp_path / "basic.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.write(csv_path, csv_path.name)

    for path in (csv_path, zip_path):
        profiles = series.load_profiles(path, {OPCO})
        assert profiles == {
            OPCO: {
                "company_name": "MPT EXAMPLE LIMITED",
                "company_number": OPCO,
                "company_status": "active",
                "date_of_creation": "2006-04-18",
                "registered_office_address": {
                    "address_line_1": "1 High Street",
                    "locality": "LEEDS",
                    "country": "ENGLAND",
                    "postal_code": "LS1 1AA",
                },
            }
        }


def test_the_script_reads_a_snapshot_zip_and_writes_gzipped_jsonl(tmp_path: Path, capsys) -> None:
    snapshot = tmp_path / "snapshot.zip"
    with zipfile.ZipFile(snapshot, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("snapshot.txt", "\n".join(json.dumps(r) for r in RECORDS) + "\n")
    numbers = tmp_path / "numbers.txt"
    numbers.write_text(f"# the group\n5783450\n{NEW_PARENT}  # its new parent\n", encoding="utf-8")
    out = tmp_path / "story.jsonl.gz"

    argv = ["--companies", str(numbers), "--out", str(out), "--snapshot-file", str(snapshot)]
    assert series.main([*argv, "--quiet"]) == 0

    with gzip.open(out, "rt", encoding="utf-8") as handle:
        written = [json.loads(line) for line in handle]
    assert len(_relationships(written)) == 4
    summary = json.loads(capsys.readouterr().out)
    assert summary["companies"] == 2 and summary["statements"] == len(written)
