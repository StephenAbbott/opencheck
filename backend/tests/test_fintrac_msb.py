"""Tests for FINTRAC's Money Services Business registry: the cell parsers,
the index builder, the adapter and its dispatch keys, the mapper, the hit
builder, the finding and the revocation signal.

The XLSX fixture is written with the header FINTRAC publishes (its
"Jurisdication" spelling and stray line breaks included) and the traps the
real file has: names in one "Legal Name: …, Operating Name: …" cell with
Excel's ``_x000D_`` escapes, federal numbers with a hyphenated check digit,
British Columbia's ``BC`` prefix, integer and text numbers, a text date that
is no calendar day, two registrations under one number, a foreign MSB, a
sole proprietorship with no jurisdiction, and a row naming two provinces.
"""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

import openpyxl
import pytest

from opencheck import degradation
from opencheck.bods import map_fintrac_msb, validate_shape
from opencheck.bods.mappers.canada import _fm_registration_sentence
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_fintrac_msb
from opencheck.risk import REGULATORY_ACTION, assess_bundle
from opencheck.routers.hit_builders import _bh_fintrac_msb
from opencheck.routers.lookup import _build_derived, _LookupCtx
from opencheck.sources import REGISTRY
from opencheck.sources import fintrac_msb as fm

CUT = "2026-12-18"

HEADER = (
    "Organization Names (Legal and Operating)", "Business Address", "Website\n",
    "Services Offered", "MSB Registration Status", "MSB Registration Number",
    "Date Initial MSB Registration Approval", "MSB Registration Expiry Date",
    "MSB Registration Cessation Date", "MSB Registration Revocation Date",
    "Jurisdication of Incorporation \n", "Incorporation Number", "Incorporation Date\n",
    "Foreign MSB Indicator", None,
)

FED = "Federal (Canada)"
ON = "Provincial or territorial (Canada): Ontario"
BC = "Provincial or Territorial (Canada): British Columbia "
QC = "Provincial or territorial (Canada): Quebec"


def _d(text: str | None) -> datetime | str | None:
    """A date cell; text that is no calendar day stays text, as FINTRAC
    writes it."""
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return text


def _row(names: str, status: str, reg: str, jur: str | None, number: Any, *,
         services: str = "Money Transferring", initial: str = "2018-03-01",
         expiry: str = "2027-03-01", ceased: str | None = None, revoked: str | None = None,
         incorporated: str | None = "2015-01-01", foreign: str = "No",
         website: str = "www.example.ca") -> tuple[Any, ...]:
    return (
        names, "1 MAIN ST,TORONTO,ONTARIO,CANADA,M1M1M1", website, services, status, reg,
        _d(initial), _d(expiry),
        _d(ceased), _d(revoked), jur, number, _d(incorporated), foreign, None,
    )


ROWS = [
    # A federal corporation, registered.
    _row("Legal Name: UNITRANSFER CANADA INC., \nOperating Name: UNITRANSFER", "Registered",
         "M08988401", FED, "370501-3", services="Foreign Exchange, Money Transferring"),
    # An Ontario corporation, revoked, its number an integer cell.
    _row("Legal Name: SALAMA EXPRESS INC., \nOperating Name: OLYMPIC INTERNATIONAL", "Revoked",
         "M08969791", ON, 2164732, revoked="2026-03-06", expiry="2029-04-31"),
    # A BC company revoked once and registered again under the same number,
    # renamed since (a numbered company).
    _row("Legal Name: 1528685 B.C. LTD._x000D_\n, \nOperating Name: DEFEXA", "Revoked",
         "M21123034", BC, "BC0811357", revoked="2026-03-06", services="PSP"),
    _row("Legal Name: FPS GLOBAL LTD., \nOperating Name: FPS GLOBAL LTD", "Registered",
         "N300001586 ", BC, "BC0811357", initial="2026-08-24"),
    # A Québec company, ceased.
    _row("Legal Name: 9304-8585 QUÉBEC INC., \nOperating Name: TRANSFER FAST", "Ceased",
         "M10000001", QC, 1161760005, ceased="2020-02-29"),
    # A foreign MSB: not reachable by number.
    _row("Legal Name: WISE PAYMENTS LIMITED, \nOperating Name: WISE", "Registered",
         "M15000001", "UNITED KINGDOM", 7209813, foreign="Yes"),
    # A sole proprietorship: no jurisdiction, no number — never indexed.
    _row("Legal Name: JOHN SMITH, \nOperating Name: JOHN'S CHEQUES", "Expired",
         "M09000001", None, None, incorporated=None),
    # Two provinces in one cell: not reachable.
    _row("Legal Name: TWO PLACES LTD., \nOperating Name: TWO PLACES", "Registered",
         "M09000002", "Provincial or territorial (Canada): British Columbia and Alberta", 1234),
]


def _xlsx(tmp_path: Path, rows: list[tuple[Any, ...]] = ROWS, header: tuple[Any, ...] = HEADER) -> Path:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "reg-eng"
    ws.append(list(header))
    for r in rows:
        ws.append(list(r))
    path = tmp_path / "reg-eng.xlsx"
    wb.save(path)
    return path


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("FINTRAC_MSB_DB_FILE", None)
    else:
        os.environ["FINTRAC_MSB_DB_FILE"] = str(path)
    get_settings.cache_clear()
    fm.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out = tmp_path / "data" / "fintrac_msb.sqlite"
    meta = fm.build_index(fm.iter_rows(_xlsx(tmp_path)), out, source_meta={"cut": CUT},
                          minimums=False)
    _point_at(out)
    yield out, meta
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    _point_at(tmp_path / "absent.sqlite")
    yield
    _point_at(None)


async def _fetch(key: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["fintrac_msb"].fetch(key, legal_name=legal_name)


def _ctx(legal_name: str) -> _LookupCtx:
    return _LookupCtx(lei="5493006DK8U1EWMPOA81", legal_name=legal_name)


# -- parsing -----------------------------------------------------------------


def test_split_names():
    assert fm.split_names("Legal Name: FINAX SERVICES INC., \nOperating Name: FINAX") == (
        "FINAX SERVICES INC.", "FINAX",
    )
    assert fm.split_names("Legal Name: 599417 B. C. LIMITED_x000D_\n, \nOperating Name: SURREY CASH MART") == (
        "599417 B. C. LIMITED", "SURREY CASH MART",
    )
    assert fm.split_names("PLAIN NAME LTD") == ("PLAIN NAME LTD", "")


@pytest.mark.parametrize(
    ("cell", "ra"),
    [
        ("Federal (Canada)", "RA000072"),
        ("FEDERAL (CANADA)", "RA000072"),
        ("Provincial or territorial (Canada): Ontario", "RA000079"),
        ("Provincial or Territorial (Canada): British Columbia ", "RA000074"),
        ("Provincial or territorial (Canada): ALBERTA", "RA000073"),
        ("Provincial or territorial (Canada): Newfoundland", "RA000077"),
        ("Provincial or territorial (Canada): Quebec", "RA000081"),
        ("Provincial or territorial (Canada): British Columbia & Manitoba", None),
        ("Outside of Canada", None),
        ("UNITED KINGDOM", None),
        (None, None),
    ],
)
def test_jurisdiction_ra(cell, ra):
    assert fm.jurisdiction_ra(cell) == ra


@pytest.mark.parametrize(
    ("ra", "value", "key"),
    [
        ("RA000072", "370501-3", "3705013"),
        ("RA000072", "035818-5", "358185"),
        ("RA000074", "BC0811357", "811357"),
        ("RA000074", "0811357", "811357"),
        ("RA000079", 2164732, "2164732"),
        ("RA000079", 2164732.0, "2164732"),
        ("RA000073", "2019965132", "2019965132"),
        ("RA000079", "", None),
        ("RA000079", None, None),
    ],
)
def test_number_key(ra, value, key):
    assert fm.number_key(ra, value) == key


def test_the_federal_key_is_corporations_canadas_spelling():
    from opencheck.sources.corporations_canada import normalise_corp_id

    assert fm.number_key("RA000072", "728613-9") == normalise_corp_id("728613-9")


def test_provincial_deriver_and_its_own_output():
    assert fm.normalise_prov_reg("CA-BC", "BC0577889") == "CA-BC:577889"
    assert fm.normalise_prov_reg("CA-ON", "2164732") == "CA-ON:2164732"
    # A /deepen re-fetch passes the key back.
    assert fm.normalise_prov_reg("CA-ON", "CA-ON:2164732") == "CA-ON:2164732"
    with pytest.raises(ValueError):
        fm.normalise_prov_reg("CA-ON", "  ")


@pytest.mark.parametrize(
    ("key", "parsed"),
    [
        ("CA-BC:811357", ("RA000074", "811357")),
        ("3705013", ("RA000072", "3705013")),
        ("CA-CORP:3705013", ("RA000072", "3705013")),
        ("1161760005", ("RA000081", "1161760005")),
        ("BN123456789", None),
        ("CA-XX:1", None),
        ("", None),
    ],
)
def test_parse_key(key, parsed):
    assert fm.parse_key(key) == parsed


def test_day_drops_what_is_no_calendar_day():
    assert fm.day(datetime(2026, 3, 6)) == "2026-03-06"
    assert fm.day("2029-04-31") is None
    assert fm.day(None) is None


# -- builder -----------------------------------------------------------------


def test_builder_keeps_registrations_reachable_by_number(index):
    path, meta = index
    assert meta["rows"] == "8"
    assert meta["rows_kept"] == "5"
    # The foreign MSB, the sole proprietorship and the two-province row.
    assert meta["rows_not_canadian"] == "3"
    assert meta["status_revoked"] == "2"
    conn = sqlite3.connect(path)
    regs = {r[0] for r in conn.execute("SELECT registration FROM registration")}
    assert regs == {"M08988401", "M08969791", "M21123034", "N300001586", "M10000001"}
    names = {r[0] for r in conn.execute("SELECT legal_name FROM registration")}
    assert "JOHN SMITH" not in names and "WISE PAYMENTS LIMITED" not in names


def test_builder_refuses_a_file_without_the_columns(tmp_path):
    bad = tuple(h for h in HEADER if h != "Incorporation Number")
    with pytest.raises(fm.IndexBuildError, match="incorporation number"):
        list(fm.iter_rows(_xlsx(tmp_path, header=bad)))


def test_builder_refuses_too_little(tmp_path):
    with pytest.raises(fm.IndexBuildError, match="not the file"):
        fm.build_index(fm.iter_rows(_xlsx(tmp_path)), tmp_path / "x.sqlite")


# -- adapter -----------------------------------------------------------------


async def test_fetch_a_federal_corporation(index):
    bundle = await _fetch("3705013", "UNITRANSFER CANADA INC.")
    assert not bundle["is_stub"]
    assert bundle["ra"] == "RA000072" and bundle["jurisdiction"] == "Canada (federal)"
    assert bundle["status"] == "Registered" and bundle["revoked_count"] == 0
    reg = bundle["registrations"][0]
    assert reg["services"] == ["Foreign Exchange", "Money Transferring"]
    assert reg["operating_name"] == "UNITRANSFER"
    assert bundle["names_agree"] is True and bundle["cut"] == CUT


async def test_fetch_a_province_through_its_own_key(index):
    bundle = await _fetch("CA-ON:2164732", "SALAMA EXPRESS INC.")
    assert bundle["status"] == "Revoked" and bundle["revoked_count"] == 1
    # FINTRAC's "2029-04-31" expiry is no day: dropped, not guessed.
    assert bundle["registrations"][0]["expiry"] is None


async def test_a_number_is_read_under_its_own_province_only(index):
    # Ontario's 2164732 is not British Columbia's.
    assert (await _fetch("CA-BC:2164732"))["is_stub"]


async def test_two_registrations_current_first_and_names_compared(index):
    bundle = await _fetch("CA-BC:811357", "FPS GLOBAL LTD.")
    assert [r["registration"] for r in bundle["registrations"]] == ["N300001586", "M21123034"]
    assert bundle["status"] == "Registered" and bundle["revoked_count"] == 1
    assert bundle["names"] == ["FPS GLOBAL LTD.", "1528685 B.C. LTD."]
    assert bundle["names_agree"] is True


async def test_names_that_disagree_are_said(index):
    bundle = await _fetch("CA-ON:2164732", "Olympic Holdings Corporation")
    assert bundle["names_agree"] is False


async def test_fetch_quebec_by_neq(index):
    bundle = await _fetch("1161760005", "9304-8585 QUÉBEC INC.")
    assert bundle["ra"] == "RA000081" and bundle["status"] == "Ceased"


async def test_unknown_keys_are_stubs(index):
    for key in ("BN123456789", "9999999", "CA-ON:1", ""):
        assert (await _fetch(key))["is_stub"]


async def test_no_index_is_a_stub_and_not_announced(no_index):
    adapter = REGISTRY["fintrac_msb"]
    assert not adapter.covers_lei("5493006DK8U1EWMPOA81")
    assert (await _fetch("3705013"))["is_stub"]


async def test_an_unreadable_index_is_degraded(index, monkeypatch):
    def broken(_ra: str, _key: str):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(fm, "registrations_for", broken)
    with degradation.recording() as recorded:
        bundle = await _fetch("3705013")
    assert bundle["is_stub"]
    assert [d.source_id for d in recorded] == ["fintrac_msb"]
    assert "not a confirmation" in recorded[0].detail


def test_registered_as_context_reached_by_number():
    adapter = REGISTRY["fintrac_msb"]
    assert adapter.lookup_keys() == ("ca_corp_id", "ca_qc_neq", "ca_prov_reg")
    assert adapter.lookup_pass_legal_name
    # No deriver: a deriver would make the provinces register-hop schemes.
    assert adapter.lookup_derivers == ()
    # Every province and territory but Québec, which the REQ's deriver owns.
    assert set(fm.PROVINCIAL_RAS.values()) == {f"RA0000{n}" for n in range(73, 86)} - {"RA000081"}
    assert fm.provincial_key("RA000079", "2164732") == "CA-ON:2164732"
    assert fm.provincial_key("RA000081", "1161760005") is None
    assert fm.provincial_key("RA000074", "") is None
    info = adapter.info
    assert info.country is None and not info.is_national_register
    assert info.license == "OGL-Canada-2.0"


def test_a_provincial_filing_derives_the_key():
    ctx = _ctx("FPS GLOBAL LTD.")
    ctx.jurisdiction = "CA-BC"
    ctx.registered_as = "BC0811357"
    _build_derived(ctx, "RA000074")
    assert ctx.derived["ca_prov_reg"] == "CA-BC:811357"


def test_federal_and_quebec_filings_keep_their_own_keys():
    ctx = _ctx("UNITRANSFER CANADA INC.")
    ctx.jurisdiction = "CA"
    ctx.registered_as = "370501-3"
    _build_derived(ctx, "RA000072")
    assert ctx.derived["ca_corp_id"] == "3705013" and "ca_prov_reg" not in ctx.derived
    ctx = _ctx("9304-8585 QUÉBEC INC.")
    ctx.jurisdiction = "CA-QC"
    ctx.registered_as = "1161760005"
    _build_derived(ctx, "RA000081")
    assert ctx.derived["ca_qc_neq"] == "1161760005" and "ca_prov_reg" not in ctx.derived


# -- mapper, hit, finding, signal ---------------------------------------------


async def test_mapper_draws_one_entity_with_the_numbers(index):
    stmts = list(map_fintrac_msb(await _fetch("CA-BC:811357", "FPS GLOBAL LTD.")))
    validate_shape(stmts)
    assert len(stmts) == 1
    details = stmts[0]["recordDetails"]
    assert details["jurisdiction"] == {"name": "British Columbia, Canada", "code": "CA-BC"}
    schemes = [(i["scheme"], i["id"]) for i in details["identifiers"]]
    assert schemes == [
        ("RA000074", "BC0811357"),
        ("CA-FINTRAC-MSB", "N300001586"),
        ("CA-FINTRAC-MSB", "M21123034"),
    ]
    notes = " ".join(a["description"] for a in stmts[0]["annotations"])
    assert "revoked by FINTRAC 6 Mar 2026" in notes
    assert "not who owns or controls it" in notes


async def test_mapper_writes_federal_numbers_as_corporations_canada_does(index):
    stmts = list(map_fintrac_msb(await _fetch("3705013", "UNITRANSFER CANADA INC.")))
    details = stmts[0]["recordDetails"]
    assert details["identifiers"][0] == {
        "id": "3705013", "scheme": "CA-CC",
        "schemeName": "Canada Corporation Number (Corporations Canada)",
    }
    assert details["jurisdiction"] == {"name": "Canada", "code": "CA"}


async def test_mapper_says_when_the_names_differ(index):
    stmts = list(map_fintrac_msb(await _fetch("CA-ON:2164732", "Olympic Holdings Corporation")))
    notes = " ".join(a["description"] for a in stmts[0]["annotations"])
    assert "names that differ" in notes
    assert "company's: SALAMA EXPRESS INC. It may be a former name" in notes
    assert ".." not in notes


@pytest.mark.parametrize(("status", "ended", "words"), [
    ("Registered", {}, "expiring 28 Nov 2027"),
    ("Expired", {}, "expired 28 Nov 2027"),
    # XTM Inc.: the date it was given is later than the day it ended.
    ("Ceased", {"ceased": "2026-11-17"}, "due to expire 28 Nov 2027, ceased 17 Nov 2026"),
    ("Revoked", {"revoked": "2026-11-17"},
     "due to expire 28 Nov 2027, revoked by FINTRAC 17 Nov 2026"),
])
def test_only_an_expired_registration_says_it_expired(status, ended, words):
    text = _fm_registration_sentence({
        "registration": "C10001480", "status": status, "initial": "2025-11-27",
        "expiry": "2027-11-28", "services": ["Money Transferring"], **ended,
    })
    assert text == (
        f"Registration C10001480: {status.lower()}, first approved 27 Nov 2025, "
        f"{words}. Services: Money Transferring."
    )


def test_a_name_ending_in_a_full_stop_gets_no_second_one():
    text = _fm_registration_sentence({
        "registration": "M1", "status": "Registered", "legal_name": "A LTD.",
        "operating_name": "B INC.", "foreign_msb": True,
    })
    assert text.endswith("Operating as B INC. Registered as a foreign money services business.")


def test_mapper_ignores_stubs():
    assert list(map_fintrac_msb({"is_stub": True})) == []
    assert list(map_fintrac_msb({})) == []


async def test_hit_asserts_the_number_it_was_reached_by(index):
    bundle = await _fetch("CA-BC:811357", "FPS GLOBAL LTD.")
    hit = _bh_fintrac_msb(bundle, "CA-BC:811357", _ctx("FPS GLOBAL LTD."))
    assert hit.identifiers == {"ca_prov_reg": "CA-BC:811357", "ca_msb_reg": "N300001586"}
    assert hit.summary == "MSB N300001586 · Registered · 2 registrations"
    assert hit.finding and len(hit.finding) <= MAX_FINDING_CHARS
    fed = _bh_fintrac_msb(await _fetch("3705013"), "3705013", _ctx("UNITRANSFER CANADA INC."))
    assert fed.identifiers["ca_corp_id"] == "3705013"
    qc = _bh_fintrac_msb(await _fetch("1161760005"), "1161760005", _ctx("9304-8585 QUÉBEC INC."))
    assert qc.identifiers["ca_qc_neq"] == "1161760005"


async def test_hit_never_asserts_the_bridge_key(index):
    bundle = await _fetch("CA-CORP:3705013")
    hit = _bh_fintrac_msb(bundle, "CA-CORP:3705013", _ctx("UNITRANSFER CANADA INC."))
    assert "ca_corp_id" not in hit.identifiers and "ca_qc_neq" not in hit.identifiers


async def test_findings(index):
    revoked = finding_fintrac_msb(await _fetch("CA-ON:2164732", "SALAMA EXPRESS INC."))
    assert revoked == "FINTRAC revoked its money services business registration on 6 Mar 2026."
    again = finding_fintrac_msb(await _fetch("CA-BC:811357", "FPS GLOBAL LTD."))
    assert again == (
        "FINTRAC revoked its money services business registration on 6 Mar 2026. "
        "It holds another registration that is current (2 in all)."
    )
    registered = finding_fintrac_msb(await _fetch("3705013", "UNITRANSFER CANADA INC."))
    assert registered == "Registered with FINTRAC as a money services business."
    ceased = finding_fintrac_msb(await _fetch("1161760005"))
    assert ceased == "Money services business registration ceased with FINTRAC."
    other = finding_fintrac_msb(await _fetch("CA-ON:2164732", "Olympic Holdings Corporation"))
    assert other and "entered under another name" in other


def test_finding_degrades():
    assert finding_fintrac_msb({}) is None
    assert finding_fintrac_msb({"is_stub": True}) is None
    assert finding_fintrac_msb({"registrations": []}) is None


async def test_a_revocation_is_regulatory_action_context(index):
    bundle = await _fetch("CA-BC:811357", "FPS GLOBAL LTD.")
    stmts = list(map_fintrac_msb(bundle))
    signals = assess_bundle("fintrac_msb", bundle, stmts, hit_id="CA-BC:811357")
    assert [(s.code, s.kind) for s in signals] == [(REGULATORY_ACTION, "context")]
    sig = signals[0]
    assert "M21123034, revoked 6 Mar 2026" in sig.summary
    assert "does not say why" in sig.summary and "another registration" in sig.summary
    assert sig.evidence["statement_id"] == stmts[0]["statementId"]
    assert sig.evidence["matched_on"] == "incorporation number"


async def test_registered_ceased_and_stubs_raise_nothing(index):
    for key in ("3705013", "1161760005"):
        bundle = await _fetch(key)
        assert assess_bundle("fintrac_msb", bundle, list(map_fintrac_msb(bundle))) == []
    assert assess_bundle("fintrac_msb", {"is_stub": True}, []) == []


def test_the_mapper_writes_the_gleif_mappers_schemes():
    from opencheck.bods.mapper import _FM_SCHEMES, gleif_registration_scheme

    for ra, scheme in _FM_SCHEMES.items():
        assert gleif_registration_scheme(ra, "CA")[0] == scheme[0]
    assert set(_FM_SCHEMES) == {f"RA0000{n}" for n in range(72, 86)}
