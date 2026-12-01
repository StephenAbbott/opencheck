"""The ASIC companies wiring (1 Dec 2026) — ASIC's company register, read
from an index of the weekly open extract on data.gov.au.

Every index here is built by the **real builder**
(``scripts/build_asic_companies_index.py``) from tab-separated files in the
extract's exact shape (BOM, CRLF, ``DD/MM/YYYY`` dates, a current row and
former-name rows per company, ABN ``0`` for none) and read back through the
**real adapter**. Stephen's decisions 1–5 are pinned by name.
"""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods.mapper import map_asic_companies
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_asic_companies
from opencheck.routers.lookup import _build_derived, _dispatch, _LookupCtx
from opencheck.sources import REGISTRY, asic_companies
from opencheck.sources.asic_companies import (
    ASIC_RA_CODE,
    acn_check_digit_ok,
    display_acn,
    name_check,
    normalise_acn,
)

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_asic_companies_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_asic_companies_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

CUT = "2026-11-25"
BHP = "004028077"       # a listed public company with three former names
TRUSTEE = "620721726"   # a trustee company whose number GLEIF files for a trust
BANNED = "630664318"    # a company on the banned-organisations register
FOREIGN = "123456780"   # a foreign company's ARBN
GONE = "111111114"      # deregistered
ABSENT = "095393007"    # valid, not in the extract
LEI = "WZE1WSENV6JSZFK0JC28"

COMPANY_HEADER = builder.COMPANY_COLUMNS
BANNED_HEADER = builder.BANNED_COLUMNS


def _row(name, acn, ctype, klass, sub, status, reg, dereg="", prev="", stnum="",
         current="Y", abn="0", current_name="", since="") -> list[str]:
    return [name, acn, ctype, klass, sub, status, reg, dereg, prev, stnum, "",
            current, abn, current_name, since]


def _company_rows() -> list[list[str]]:
    return [
        _row("BHP GROUP LIMITED", BHP, "APUB", "LMSH", "LIST", "REGD", "13/08/1885",
             prev="VIC", stnum="C0000123", abn="49004028077"),
        _row("BHP BILLITON LIMITED", BHP, "APUB", "LMSH", "LIST", "REGD", "13/08/1885",
             current="N", current_name="BHP GROUP LIMITED", since="19/11/2018"),
        _row("THE BROKEN HILL PROPRIETARY COMPANY LIMITED", BHP, "APUB", "LMSH", "LIST",
             "REGD", "13/08/1885", current="N", current_name="BHP GROUP LIMITED"),
        _row("ARCSIDE PTY LTD", TRUSTEE, "APTY", "LMSH", "PROP", "REGD", "20/07/2017"),
        _row("TRADING LIFE SERVICES PTY LTD", BANNED, "APTY", "LMSH", "PROP", "REGD",
             "10/12/2018"),
        _row("BNP PARIBAS", FOREIGN, "FNOS", "LMSH", "", "REGD", "05/03/1987"),
        _row("OLD MINING PTY LTD", GONE, "APTY", "LMSH", "PROP", "DRGD", "01/02/1999",
             dereg="14/06/2026", abn="12111111114"),
    ]


def _write(src: Path, header, rows) -> Path:
    src.parent.mkdir(parents=True, exist_ok=True)
    lines = ["\t".join(header)] + ["\t".join(r) for r in rows]
    src.write_bytes(("﻿" + "\r\n".join(lines) + "\r\n").encode("utf-8"))
    return src


def _build(tmp_path: Path, company_rows=None, banned_rows=None) -> tuple[Path, dict]:
    company = _write(tmp_path / "src" / "company.tsv", COMPANY_HEADER,
                     _company_rows() if company_rows is None else company_rows)
    banned = _write(tmp_path / "src" / "bd_org.tsv", BANNED_HEADER, banned_rows if banned_rows is not None else [
        [BANNED, "TRADING LIFE SERVICES PTY LTD", "Australian Financial Services banning",
         "https://asic.gov.au/online-services/search-asic-s-registers/banned-and-disqualified/",
         "07/03/2022", "07/03/2027", "No comment made"],
    ])
    out = tmp_path / "data" / "asic_companies.sqlite"
    out.parent.mkdir(exist_ok=True)
    return out, builder.build(company, banned, out, cut=CUT, banned_cut="2026-11-20",
                              min_companies=1, min_banned=1)


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("ASIC_COMPANIES_DB_FILE", None)
    else:
        os.environ["ASIC_COMPANIES_DB_FILE"] = str(path)
    get_settings.cache_clear()
    asic_companies.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out, stats = _build(tmp_path)
    _point_at(out)
    yield out, stats
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    previous_root = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty-data-root")
    _point_at(None)
    yield
    if previous_root is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous_root
    _point_at(None)


async def _fetch(acn: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["asic_companies"].fetch(acn, legal_name=legal_name)


def _entity(bundle) -> dict:
    with provenance.recording():
        statements = list(map_asic_companies(bundle))
    assert len(statements) == 1 and statements[0]["recordType"] == "entity"
    return statements[0]


def _notes(stmt) -> list[str]:
    return [a.get("description", "") for a in stmt.get("annotations") or []]


# ---------------------------------------------------------------------------
# The number and the name gate
# ---------------------------------------------------------------------------


def test_the_acn_check_digit():
    assert acn_check_digit_ok(BHP)
    assert not acn_check_digit_ok("004028078")
    assert normalise_acn("004 028 077") == BHP
    assert display_acn(BHP) == "004 028 077"
    for bad in ("004028078", "49004028077", "12345", ""):
        with pytest.raises(ValueError):
            normalise_acn(bad)


@pytest.mark.parametrize(
    ("gleif", "held", "former", "want"),
    [
        ("BHP GROUP LIMITED", "BHP GROUP LIMITED", [], "agrees"),
        ("Acme Proprietary Limited", "ACME PTY LTD", [], "agrees"),
        ("BHP BILLITON LIMITED", "BHP GROUP LIMITED", ["BHP BILLITON LIMITED"], "agrees"),
        ("東京海上", "TOKIO MARINE PTY LTD", [], "agrees"),
        ("", "ANYTHING PTY LTD", [], "agrees"),
        ("The Smith Family Trust", "ARCSIDE PTY LTD", [], "trustee"),
        ("Smith Superannuation Fund", "ARCSIDE PTY LTD", [], "trustee"),
        ("Completely Different Ltd", "MONAKA PTY LTD", [], "differs"),
    ],
)
def test_the_name_gate(gleif, held, former, want):
    assert name_check(gleif, {"name": held, "former_names": former}) == want


# ---------------------------------------------------------------------------
# The builder (decision 1: the whole register)
# ---------------------------------------------------------------------------


def test_the_builder_reads_the_extract_shape(index):
    _out, stats = index
    assert stats["companies"] == 5 and stats["former_names"] == 2
    assert stats["banned"] == 1 and stats["malformed"] == 0
    meta = asic_companies.read_meta()
    assert meta["cut"] == CUT and meta["banned_cut"] == "2026-11-20"
    record = asic_companies.company_record(BHP)
    assert record["registered_on"] == "1885-08-13"
    assert record["abn"] == "49004028077"
    assert record["name_since"] == "2018-11-19"
    assert set(record["former_names"]) == {
        "BHP BILLITON LIMITED", "THE BROKEN HILL PROPRIETARY COMPANY LIMITED",
    }
    # ABN 0 is "none", never a number.
    assert asic_companies.company_record(TRUSTEE)["abn"] is None


def test_the_builder_refuses_a_changed_format(tmp_path):
    with pytest.raises(builder.RefusedInput):
        _write(tmp_path / "c.tsv", ["Name", "ACN"], [["X", BHP]])
        _write(tmp_path / "b.tsv", BANNED_HEADER, [])
        builder.build(tmp_path / "c.tsv", tmp_path / "b.tsv", tmp_path / "o.sqlite",
                      cut=CUT, min_companies=1, min_banned=0)
    assert not (tmp_path / "o.sqlite").exists()


def test_the_builder_refuses_a_short_file(tmp_path):
    company = _write(tmp_path / "c.tsv", COMPANY_HEADER, _company_rows())
    banned = _write(tmp_path / "b.tsv", BANNED_HEADER, [])
    with pytest.raises(builder.RefusedInput):
        builder.build(company, banned, tmp_path / "o.sqlite", cut=CUT, min_banned=0)
    assert not (tmp_path / "o.sqlite").exists()
    assert not (tmp_path / "o.sqlite.building").exists()


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


def test_the_adapter_declares_its_lookup_wiring():
    adapter = REGISTRY["asic_companies"]
    assert adapter.lookup_dispatch_keys == ("au_acn",)
    assert adapter.lookup_pass_legal_name is True
    assert adapter.info.license == "CC-BY-3.0-AU"
    assert ASIC_RA_CODE == "RA000014"


async def test_a_registered_company_is_a_dated_snapshot(index):
    with provenance.recording() as rec:
        bundle = await _fetch(BHP, "BHP Group Limited")
    assert bundle["is_stub"] is False and bundle["status_class"] == "live"
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot"
    assert str(resolved.source_as_of)[:10] == CUT


async def test_a_number_outside_the_index_is_a_note_card(index):
    bundle = await _fetch(ABSENT, "SOMEONE PTY LTD")
    assert bundle["not_found"] is True and bundle["is_stub"] is False
    assert list(map_asic_companies(bundle)) == []


async def test_a_trust_under_its_trustees_number_is_a_note_card(index):
    bundle = await _fetch(TRUSTEE, "The Arcside Family Trust")
    assert bundle["trustee_mismatch"] is True
    assert bundle["registered_name"] == "ARCSIDE PTY LTD"
    assert list(map_asic_companies(bundle)) == []


async def test_another_companys_number_is_a_note_card(index):
    bundle = await _fetch(BHP, "Completely Different Pty Ltd")
    assert bundle["name_mismatch"] is True
    assert list(map_asic_companies(bundle)) == []


async def test_without_an_index_nothing_is_announced(no_index):
    assert REGISTRY["asic_companies"].covers_lei(LEI) is False
    bundle = await _fetch(BHP, "BHP Group Limited")
    assert bundle["is_stub"] is True
    assert list(map_asic_companies(bundle)) == []


async def test_an_abn_is_not_sent_as_an_acn(index):
    bundle = await _fetch("49004028077", "BHP Group Limited")
    assert bundle["is_stub"] is True


# ---------------------------------------------------------------------------
# The mapper
# ---------------------------------------------------------------------------


async def test_a_company_carries_its_acn_abn_founding_and_former_names(index):
    stmt = _entity(await _fetch(BHP, "BHP Group Limited"))
    rd = stmt["recordDetails"]
    assert {(i["scheme"], i["id"]) for i in rd["identifiers"]} == {
        ("AU-ACN", BHP), ("AU-ABN", "49004028077"),
    }
    assert rd["jurisdiction"]["code"] == "AU"
    assert rd["foundingDate"] == "1885-08-13"
    assert set(rd["alternateNames"]) == {
        "BHP BILLITON LIMITED", "THE BROKEN HILL PROPRIETARY COMPANY LIMITED",
    }
    assert "listed" in rd["entityType"]["details"].lower()
    assert rd.get("entityType", {}).get("subtype") is None
    assert any("First registered in VIC" in n for n in _notes(stmt))


async def test_a_deregistered_company_is_dissolved_on_its_day(index):
    stmt = _entity(await _fetch(GONE, "Old Mining Pty Ltd"))
    assert stmt["recordDetails"]["dissolutionDate"] == "2026-06-14"


async def test_a_foreign_company_carries_an_arbn_note_and_no_jurisdiction(index):
    stmt = _entity(await _fetch(FOREIGN, "BNP Paribas"))
    rd = stmt["recordDetails"]
    assert "jurisdiction" not in rd
    assert "foundingDate" not in rd
    notes = _notes(stmt)
    assert any("ARBN" in n for n in notes)
    assert any("does not say when the body was formed or where" in n for n in notes)


async def test_a_ban_is_a_note_never_a_signal(index):
    """Decision 4: a fact on the record, never a risk signal."""
    stmt = _entity(await _fetch(BANNED, "Trading Life Services Pty Ltd"))
    ban = [a for a in stmt.get("annotations") or [] if "banned" in a.get("description", "")]
    assert len(ban) == 1
    assert "Australian Financial Services banning, 7 March 2022 to 7 March 2027" in ban[0]["description"]
    assert ban[0]["url"].startswith("https://asic.gov.au/")
    from opencheck import risk

    assert "asic" not in Path(risk.__file__).read_text(encoding="utf-8").lower()


# ---------------------------------------------------------------------------
# The finding and the hit
# ---------------------------------------------------------------------------


async def test_the_finding(index):
    s = finding_asic_companies(await _fetch(BHP, "BHP Group Limited"))
    assert s.startswith("Registered since 13 August 1885")
    assert "listed public company" in s and "2 former names" in s
    s = finding_asic_companies(await _fetch(GONE, "Old Mining Pty Ltd"))
    assert s.startswith("Deregistered on 14 June 2026")
    assert finding_asic_companies(await _fetch(BANNED, "Trading Life Services Pty Ltd")) == (
        "Registered since 10 December 2018, on ASIC's banned organisations register "
        "until 7 March 2027, Australian proprietary company."
    )
    assert finding_asic_companies(await _fetch(ABSENT, "X")).startswith("Not in ASIC's open company extract")
    assert "trustee company" in finding_asic_companies(await _fetch(TRUSTEE, "Arcside Family Trust"))
    for acn, name in ((BHP, "BHP Group Limited"), (GONE, "Old Mining Pty Ltd"),
                      (BANNED, "Trading Life Services Pty Ltd"), (FOREIGN, "BNP Paribas")):
        text = finding_asic_companies(await _fetch(acn, name))
        assert len(text) <= MAX_FINDING_CHARS
        assert "owner" not in text.lower()


async def test_the_hit_builder(index):
    from opencheck.routers.hit_builders import _bh_asic_companies

    ctx = _LookupCtx(lei=LEI, legal_name="BHP Group Limited")
    hit = _bh_asic_companies(await _fetch(BHP, "BHP Group Limited"), BHP, ctx)
    assert hit.identifiers == {"au_acn": BHP, "au_abn": "49004028077"}
    assert hit.summary == "AU-ACN 004 028 077"
    gone = _bh_asic_companies(await _fetch(GONE, "Old Mining Pty Ltd"), GONE, ctx)
    assert gone.summary.startswith("AU-ACN 111 111 114 · ")
    foreign = _bh_asic_companies(await _fetch(FOREIGN, "BNP Paribas"), FOREIGN, ctx)
    assert foreign.summary == "AU-ARBN 123 456 780"
    trust = _bh_asic_companies(await _fetch(TRUSTEE, "Arcside Family Trust"), TRUSTEE, ctx)
    assert trust.identifiers == {} and trust.raw["trustee_mismatch"] is True
    assert trust.summary.endswith("a trustee company's number")


# ---------------------------------------------------------------------------
# The lookup and the register hop (decision 3)
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx, only: str) -> set[str]:
    tasks = _dispatch(ctx, only=only)
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_an_acn_under_ra000014_dispatches_asic(index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="AU", registered_as=BHP, legal_name="BHP Group Limited")
    _build_derived(ctx, ASIC_RA_CODE)
    assert ctx.derived.get("au_acn") == BHP
    assert _dispatched(ctx, "asic_companies") == {"asic_companies"}


def test_not_dispatched_without_an_index(no_index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="AU", registered_as=BHP)
    _build_derived(ctx, ASIC_RA_CODE)
    assert _dispatched(ctx, "asic_companies") == set()


def test_the_au_acn_hop_reads_asic_first_and_abr_after():
    from opencheck.register_hops import hop_for

    hop = hop_for("AU-ACN")
    assert hop is not None and hop.source_id == "asic_companies"
    assert hop.normalise("004 028 077") == BHP
    assert hop.fallback is not None and hop.fallback.source_id == "abr_australia"
