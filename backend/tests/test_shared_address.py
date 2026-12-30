"""Live companies at one registered address: the keys, the counts, the card and
the context signal (the shared-address ticket, 30 Dec 2026).

Decisions pinned here: the card says the count from 10 companies, the signal
fires from 100, it is context and never a finding, a count is always "at
least", and no count is never said as "not shared". The companies are invented.
"""

from __future__ import annotations

import csv
import io
import sqlite3
import sys
import zipfile
from pathlib import Path

import pytest

from opencheck import risk
from opencheck import shared_address as sa
from opencheck.config import get_settings
from opencheck.routers import lookup
from opencheck.signal_tally import tally
from opencheck.sources import REGISTRY
from opencheck.watchlist import SIGNAL_RULES_CHANGED

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import build_address_counts as builder  # noqa: E402


def _ie(*lines: str, eircode: str | None = None, status: str = "Normal ") -> dict:
    return {
        "company_status": status,
        "eircode": eircode,
        **{f"company_address_{n}": line for n, line in enumerate(lines, 1)},
    }


def _uk(line1: str, postcode: str = "EC1V 2NX", line2: str | None = None, **extra) -> dict:
    return {"address_line_1": line1, "address_line_2": line2, "postal_code": postcode, **extra}


# ---------------------------------------------------------------------------
# Keys: one building under two spellings, and two buildings kept apart
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_id", "one", "other"),
    [
        ("companies_house", _uk("Suite 5, 160 City Road"), _uk("Kemp House", line2="160 City Road")),
        ("companies_house", _uk("3rd Floor, 86-90 Paul Street", "EC2A4NE"), _uk("86-90 PAUL STREET", "ec2a 4ne")),
        ("cro", _ie("The Black Church", "St. Mary's Place", "Dublin 7"), _ie("THE BLACK CHURCH,", "DUBLIN 7", "St Mary's Place", "Co. Dublin, Ireland")),
        ("bce_belgium", {"zipcode": "1050", "street": "Avenue Louise", "house": "231"}, {"zipcode": "1050", "street": "avenue  Louise", "house": "231", "box": "4"}),
        ("bolagsverket", {"postcode": "402 41", "street": "BOX 12086"}, {"postcode": "40241", "street": "Box12086"}),
        ("corporations_canada", {"postal_code": "V6C 2X8", "street": "500-666 Burrard Street"}, {"postal_code": "V6C2X8", "street": "666 Burrard Street, Suite 2700"}),
        ("cyprus_drcor", {"street": "Στροβόλου, 77", "territory": "Στρόβολος, 2018, Λευκωσία"}, {"street": "Στροβολου 77", "territory": "Στροβολος, 2018, Λευκωσια"}),
        ("ica_israel", {"city": "רמת גן", "street": "ז'בוטינסקי", "house": "7"}, {"city": "רמת גן", "street": "זבוטינסקי", "house": ".7"}),
        ("jar_lithuania", {"address": "Vilnius, V. Nagevičiaus g. 3-32, LT-08237"}, {"address": "Vilnius, V. Nagevičiaus g. 3, LT-08237"}),
        ("si_prs", {"settlement": "Ljubljana", "street": "Štihova ulica", "house": "013"}, {"settlement": "LJUBLJANA", "street": "Stihova ulica", "house": "13"}),
    ],
)
def test_two_spellings_of_one_building_are_one_key(source_id: str, one: dict, other: dict) -> None:
    # A key that is the same on both sides, for every register that may differ
    # only in spelling. The apostrophe splits a word in Hebrew as in English.
    if source_id == "ica_israel":
        other = {**other, "street": "ז בוטינסקי"}
    assert sa.address_keys(source_id, one)
    assert sa.address_keys(source_id, one) == sa.address_keys(source_id, other)


@pytest.mark.parametrize(
    ("source_id", "one", "other"),
    [
        ("companies_house", _uk("128 City Road"), _uk("160 City Road")),
        ("companies_house", _uk("128 City Road"), _uk("128 City Road", "EC1V 9XX")),
        ("cro", _ie("32 Molesworth Street", "Dublin 2"), _ie("30 Molesworth Street", "Dublin 2")),
        ("corporations_canada", {"postal_code": "V6C 2X8", "street": "500-666 Burrard St"}, {"postal_code": "V6C 2X8", "street": "500-650 Burrard St"}),
        ("jar_lithuania", {"address": "Vilnius, Girulių g. 10, LT-1"}, {"address": "Vilnius, Girulių g. 12, LT-1"}),
        ("si_prs", {"settlement": "Maribor", "street": "Ulica borcev", "house": "001"}, {"settlement": "Maribor", "street": "Ulica borcev", "house": "001", "house_suffix": "B"}),
    ],
)
def test_two_buildings_are_two_keys(source_id: str, one: dict, other: dict) -> None:
    assert sa.address_keys(source_id, one) != sa.address_keys(source_id, other)


@pytest.mark.parametrize(
    ("source_id", "fields"),
    [
        ("companies_house", _uk("128 City Road", postcode="")),
        # the registrar's own default address is a signal of its own
        ("companies_house", _uk("04366849 - COMPANIES HOUSE DEFAULT ADDRESS", "CF14 8LH", po_box="4385")),
        ("cro", _ie()),
        # a municipality with no street would count as one address
        ("bce_belgium", {"zipcode": "1000", "street": None, "house": None, "municipality": "Brussel"}),
        ("bolagsverket", {"postcode": "11122", "street": "Storgatan"}),
        ("corporations_canada", {"postal_code": "V6C 2X8", "street": "Burrard Street"}),
        ("cyprus_drcor", {"street": "Στασίνου", "territory": "1060, Λευκωσία"}),
        ("ica_israel", {"city": "ירושלים", "street": "בן יהודה", "house": None}),
        ("jar_lithuania", {"address": "Klaipėdos m. sav."}),
        ("si_prs", {"settlement": "Ljubljana", "street": "Štihova ulica", "house": None}),
    ],
)
def test_an_address_that_names_no_building_has_no_key(source_id: str, fields: dict) -> None:
    assert sa.address_keys(source_id, fields) == []


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


def _counted(source_id: str, rows: list[dict], fields: dict) -> int:
    _, counts = builder.count(source_id, iter(rows))
    return next((counts[h] for k in sa.address_keys(source_id, fields) if (h := sa.key_hash(source_id, k)) in counts), 0)


def test_only_an_address_with_ten_companies_is_kept() -> None:
    rows = [_uk("128 City Road")] * 9 + [_uk("160 City Road")] * 10
    live, counts = builder.count("companies_house", iter(rows))
    assert live == 19
    assert list(counts.values()) == [10]
    assert _counted("companies_house", rows, _uk("128 City Road")) == 0


def test_irish_spellings_are_counted_at_the_eircode_their_twins_carry() -> None:
    church = ("The Black Church", "St Mary's Place", "Dublin 7")
    variant = ("Black Church", "Saint Marys Place", "Dublin 7")
    rows = (
        [_ie(*church, eircode="D07 P4AX")] * 8
        + [_ie(*variant, eircode="D07P4AX")] * 2
        + [_ie(*church)] * 3  # no Eircode, and no building number either
        + [_ie(*variant, eircode="not a code")]
    )
    assert _counted("cro", rows, _ie(*church, eircode="D07P4AX")) == 14
    assert _counted("cro", rows, _ie(*church)) == 14


def test_an_irish_street_with_no_number_is_not_an_address() -> None:
    street = _ie("Molesworth Street", "Dublin 2")
    assert _counted("cro", [street] * 50, street) == 0
    numbered = _ie("32 Molesworth Street", "Dublin 2")
    assert _counted("cro", [numbered] * 50, numbered) == 50


def test_a_spelling_filed_under_several_eircodes_joins_none() -> None:
    words = ("Main Street", "Naas")
    rows = [_ie(*words, eircode=f"W91 X{n:03d}") for n in range(20)] + [_ie(*words)] * 20
    assert _counted("cro", rows, _ie(*words)) == 0


def _zip(path: Path, rows: list[dict]) -> Path:
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(zipfile.ZipInfo("companies.csv", (2026, 12, 26, 4, 5, 0)), text.getvalue())
    return path


def test_the_bulk_files_give_live_companies_only(tmp_path: Path) -> None:
    irish = _zip(tmp_path / "companies.csv.zip", [_ie("1 A St"), _ie("1 A St", status="Dissolved")])
    assert len(list(builder.ireland(irish))) == 1
    uk = {" CompanyNumber": "1", "CompanyStatus": "Active - Proposal to Strike off", "RegAddress.CareOf": "", "RegAddress.POBox": "", "RegAddress.AddressLine1": "128 City Road", " RegAddress.AddressLine2": "", "RegAddress.PostCode": "EC1V 2NX"}
    rows = list(builder.united_kingdom(_zip(tmp_path / "uk.zip", [uk, {**uk, "CompanyStatus": "Liquidation"}])))
    assert [sa.address_keys("companies_house", r) for r in rows] == [["EC1V2NX|128"]]
    assert builder.fetch("cro", tmp_path) == (irish, "2026-12-26", False)


@pytest.fixture
def two_registers(monkeypatch, tmp_path):
    """A build over two registers, whose rows a test can change."""
    rows = {"cro": [_ie("32 Molesworth Street", "Dublin 2")] * 120, "companies_house": [_uk("128 City Road")] * 20}
    monkeypatch.setattr(sa, "REGISTERS", {k: sa.REGISTERS[k] for k in rows})
    monkeypatch.setattr(builder, "MIN_LIVE", 1)

    def fetch(source_id: str, work: Path):
        if rows[source_id] is None:
            raise OSError("HTTP 503")
        return tmp_path / source_id, "2026-12-26", False

    monkeypatch.setattr(builder, "fetch", fetch)
    monkeypatch.setattr(builder, "ireland", lambda path: iter(rows["cro"]))
    monkeypatch.setattr(builder, "united_kingdom", lambda path: iter(rows["companies_house"]))
    return rows


def _use(monkeypatch, path: Path) -> None:
    monkeypatch.setenv("ADDRESS_COUNTS_DB_FILE", str(path))
    get_settings.cache_clear()
    sa.reset_connection()


@pytest.fixture
def counts(monkeypatch, tmp_path, two_registers):
    path = tmp_path / "address_counts.sqlite"
    builder.build(path, tmp_path)
    _use(monkeypatch, path)
    yield path
    sa.reset_connection()
    get_settings.cache_clear()


def test_the_file_holds_no_address_name_or_number(counts: Path) -> None:
    conn = sqlite3.connect(counts)
    columns = {t: [c[1] for c in conn.execute(f"PRAGMA table_info({t})")] for t in ("address", "register")}
    assert columns == {"address": ["hash", "source_id", "companies"], "register": ["source_id", "cut", "live", "addresses"]}
    assert b"MOLESWORTH" not in counts.read_bytes().upper()


def test_a_register_that_cannot_be_read_keeps_its_earlier_counts(counts: Path, tmp_path, two_registers) -> None:
    two_registers["cro"] = None
    out = tmp_path / "next.sqlite"
    builder.build(out, tmp_path, previous=counts)
    old, new = (sqlite3.connect(p).execute("SELECT * FROM address ORDER BY hash").fetchall() for p in (counts, out))
    assert old == new
    with pytest.raises(builder.BuildError, match="no earlier counts"):
        builder.build(out, tmp_path)


def test_a_register_that_fell_sharply_stops_the_build(counts: Path, tmp_path, two_registers) -> None:
    two_registers["cro"] = two_registers["cro"][:90]
    with pytest.raises(builder.BuildError, match="fell from 120 to 90"):
        builder.build(tmp_path / "next.sqlite", tmp_path, previous=counts)
    assert not (tmp_path / "next.sqlite").exists()


# ---------------------------------------------------------------------------
# The card and the signal
# ---------------------------------------------------------------------------


def _irish_bundle(**kw) -> dict:
    return {"company": _ie("32 MOLESWORTH STREET", "DUBLIN 2", **kw), "is_stub": False}


def _uk_bundle(status: str = "active", line: str = "128 City Road") -> dict:
    return {"profile": {"company_status": status, "registered_office_address": _uk(line)}, "is_stub": False}


def _signals(source_id: str, raw: dict) -> list[risk.RiskSignal]:
    return [s for s in risk.assess_bundle(source_id, raw, []) if s.code == risk.SHARED_ADDRESS]


def test_the_signal_is_context_from_a_hundred(counts: Path) -> None:
    (signal,) = _signals("cro", _irish_bundle())
    assert (signal.kind, signal.source_id) == ("context", "cro")
    assert signal.summary == (
        "At least 120 live companies on the Irish register have the same registered address as this "
        "company (register file of 26 Dec 2026). Formation agents, fund administrators, serviced "
        "offices and group head offices often cause this."
    )
    assert signal.evidence["companies"] == 120
    assert signal.evidence["register_file_date"] == "2026-12-26"
    counted = tally([signal.to_dict()])
    assert (counted.risk_codes, counted.context_codes) == ([], [risk.SHARED_ADDRESS])


def test_below_a_hundred_the_card_says_it_and_no_signal_fires(counts: Path) -> None:
    assert _signals("companies_house", _uk_bundle()) == []
    assert sa.card_sentence("companies_house", _uk_bundle()) == "At least 20 live companies have this registered address."


@pytest.mark.parametrize(
    ("source_id", "raw"),
    [
        ("companies_house", _uk_bundle(line="1 High Street")),  # fewer than ten
        ("companies_house", _uk_bundle(status="dissolved")),
        ("cro", _irish_bundle(status="Dissolved")),
        ("cro", {"company": None, "is_stub": True}),
        ("bce_belgium", {"status": "AC"}),  # no counts for the register, no address
        ("zefix", {"company": {}}),
    ],
)
def test_nothing_is_said_in_any_other_case(counts: Path, source_id: str, raw: dict) -> None:
    assert sa.for_bundle(source_id, raw) is None


def test_without_the_file_or_with_another_schema_nothing_is_said(monkeypatch, tmp_path, counts: Path) -> None:
    conn = sqlite3.connect(counts)
    conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
    conn.commit()
    conn.close()
    sa.reset_connection()
    assert sa.for_bundle("cro", _irish_bundle()) is None
    _use(monkeypatch, tmp_path / "absent.sqlite")
    assert sa.for_bundle("cro", _irish_bundle()) is None


def test_the_card_carries_the_count_after_its_own_sentence(counts: Path) -> None:
    ctx = lookup._LookupCtx.__new__(lookup._LookupCtx)
    ctx.derived = {"gb_coh": "04366849", "ie_crn": "527629"}
    ctx.legal_name = "EXAMPLE LTD"
    irish = lookup._build_result_hit("cro", _irish_bundle(), ctx)
    assert irish is not None and irish.finding == "At least 120 live companies have this registered address."
    uk = lookup._build_result_hit("companies_house", _uk_bundle(), ctx)
    assert uk is not None and uk.finding == (
        "No person with significant control named. At least 20 live companies have this registered address."
    )


def test_every_register_is_a_source_and_the_codes_are_the_subjects_own() -> None:
    assert set(sa.REGISTERS) <= set(REGISTRY) | {"bce_belgium", "ica_israel", "si_prs", "cyprus_drcor", "jar_lithuania", "bolagsverket"}
    assert set(sa.REGISTERS) - {"cro", "companies_house"} == set(builder.INDEX_ROWS)
    assert risk.SUBJECT_ONLY_CODES == {risk.SHARED_ADDRESS, risk.REGISTERED_OFFICE_DEFAULT_ADDRESS}
    assert SIGNAL_RULES_CHANGED[17] == {risk.SHARED_ADDRESS}


def test_the_swedish_address_is_called_a_postal_address() -> None:
    """Bolagsverket publishes a postal address, not a registered office."""
    assert sa.REGISTERS["bolagsverket"].address_words == "postal address"
