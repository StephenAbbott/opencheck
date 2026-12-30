"""Bolagsverket's index: the builder, the reader and what the card says.

The rows are copied from the bulk file of 21 Dec 2026, except the person rows,
whose identity numbers and names are invented.
"""

from __future__ import annotations

import logging
import sys
import zipfile
from pathlib import Path

import pytest
import respx
from httpx import Response

from opencheck import degradation, provenance
from opencheck.bods import map_bolagsverket, validate_shape
from opencheck.bods.liveness import read_register_status
from opencheck.config import get_settings
from opencheck.findings import finding_bolagsverket
from opencheck.routers import hit_builders
from opencheck.sources import bolagsverket as bv

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import build_bolagsverket_index as builder  # noqa: E402

HEADER = ";".join(builder.HEADER)


def _row(number, name, form, *, kind="ORGNR", gone="", why="", pending="", since="", what="", address="$$$$", nth=""):
    names = f"{name}$FORETAGSNAMN-ORGNAM${since}"
    fields = [
        f"{number}${kind}-IDORG", nth, "SE-LAND", names, f"{form}-ORGFO", gone,
        why and f"{why}-AVORG", pending, since, what, address,
    ]
    return ";".join('"' + f.replace('"', '\\"') + '"' for f in fields)


ERICSSON, VOLVO, FILMNET, REVOLT = "5560160680", "5560125790", "5560080011", "5560226036"
ACQUIRER = "5560000001"
ROWS = [
    _row(ERICSSON, "Telefonaktiebolaget L M Ericsson", "AB", since="1918-08-19",
         address="$$STOCKHOLM$16483$SE-LAND"),
    _row(VOLVO, "Aktiebolaget Volvo|VOLVO$SARS_FORNAMN-ORGNAM$1990-01-01$x", "AB", since="1915-05-05",
         what='Bolaget ska "driva"; handel', address="$c/o Anna Andersson$GÖTEBORG$40508$SE-LAND"),
    _row(FILMNET, "Filmnet AB", "AB", gone="2008-06-30", why="LIAV", since="1950-01-02",
         pending="|LI-AVOMFO$2007-01-01", address="Box 45$$VETLANDA$57421$SE-LAND"),
    _row(REVOLT, "Revolt Powercharge AB", "AB", since="1960-01-01", pending="|KK-AVOMFO$2025-02-13",
         address="$$KISTA$16440$SE-LAND"),
    # The acquiring side of a merger is not winding up.
    _row(ACQUIRER, "Köparen AB", "AB", since="2001-01-01", pending="|FUOT-AVOMFO$2026-11-01"),
    # Left out: a sole trader by identity, one by form, a partnership under a personal number, an estate.
    _row("190001010000", "Exempel Person", "E", kind="PERSON"),
    _row("5560000002", "Exempel Firma", "E"),
    _row("0001010000", "Exempel Handelsbolag", "HB"),  # reads as a birth date
    _row("190001010001", "Exempel Dödsbo", "E", kind="DODSBO"),
    # One number, two protected names: the row still registered stands.
    _row("8020000001", "Gamla namnet", "S", gone="2001-01-01", why="OVERK", nth="1"),
    _row("8020000001", "Nya namnet", "S", since="1999-01-01", nth="2"),
]


def _zip(path: Path, lines: list[str]) -> Path:
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(builder.MEMBER, "\n".join([HEADER, *lines]) + "\n")
    return path


@pytest.fixture
def index(tmp_path, monkeypatch):
    out = tmp_path / "bolagsverket.sqlite"
    meta = builder.build_index(_zip(tmp_path / "f.zip", ROWS), out, cut="2026-12-21", min_rows=1)
    monkeypatch.setenv("BOLAGSVERKET_DB_FILE", str(out))
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    for key in ("BOLAGSVERKET_API_KEY", "BOLAGSVERKET_CLIENT_SECRET"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setattr(bv, "_token_cache", None)
    get_settings.cache_clear()
    bv.reset_connection()
    yield meta
    bv.reset_connection()
    get_settings.cache_clear()


async def _card(number: str):
    bundle = await bv.BolagsverketAdapter().fetch(number, legal_name="GLEIF NAME")
    ctx = hit_builders._LookupCtx(lei="x")
    ctx.legal_name = "GLEIF NAME"
    return bundle, hit_builders._bh_bolagsverket(bundle, number, ctx)


# --- the builder -----------------------------------------------------------


def test_schema_versions_agree() -> None:
    assert builder.SCHEMA_VERSION == bv.INDEX_SCHEMA_VERSION


def test_people_are_left_out_and_everything_is_counted(index) -> None:
    assert {k: index[k] for k in ("rows_read", "organisations", "people_left_out", "repeated", "malformed")} == {
        "rows_read": "11", "organisations": "6", "people_left_out": "4", "repeated": "1", "malformed": "0",
    }
    raw = bv.db_path().read_bytes()
    for private in ("Exempel", "Anna Andersson", "driva"):
        assert private.encode() not in raw


def test_a_repeated_number_keeps_the_registered_row(index) -> None:
    row = bv.index_record("8020000001")
    assert row["name"] == "Nya namnet" and row["deregistered_on"] is None


def test_a_line_break_in_a_field_is_joined_and_a_cut_row_is_counted() -> None:
    whole = _row(VOLVO, "Volvo", "AB", what="en\ntvå")
    counts = {"malformed": 0}
    lines = [HEADER, *whole.split("\n"), '"5560000003$ORGNR-IDORG";"cut', ROWS[0]]
    records = list(builder.read_records(lines, counts))
    assert [r[0][:10] for r in records] == [VOLVO, ERICSSON]
    assert records[0][9] == "en två" and counts["malformed"] == 1


@pytest.mark.parametrize("fault", ["header", "short", "malformed", "not-a-zip"])
def test_the_builder_refuses(tmp_path, fault) -> None:
    source, floor = tmp_path / "f.zip", 1
    _zip(source, ROWS)
    if fault == "header":
        with zipfile.ZipFile(source, "w") as z:
            z.writestr(builder.MEMBER, "a;b;c\n")
    elif fault == "short":
        floor = 100
    elif fault == "malformed":
        _zip(source, [*ROWS, *(['"5560000003$ORGNR-IDORG";"cut'] * (builder.MAX_MALFORMED + 1))])
    else:
        source.write_text("<html><title>Request Rejected</title></html>")
    out = tmp_path / "out.sqlite"
    with pytest.raises(builder.BuildRefused):
        builder.build_index(source, out, cut="2026-12-21", min_rows=floor)
    assert list(tmp_path.glob("out.sqlite*")) == []


def test_a_refusal_page_is_not_downloaded(tmp_path, monkeypatch) -> None:
    class Page:
        headers = {"Content-Type": "text/html; charset=utf-8"}

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(builder.urllib.request, "urlopen", lambda *a, **k: Page())
    with pytest.raises(builder.BuildRefused, match="home connection"):
        builder.download(tmp_path / "f.zip")


# --- the card --------------------------------------------------------------


async def test_the_index_answers_without_a_key_or_a_request(index) -> None:
    assert bv.BolagsverketAdapter().info.live_available
    with provenance.recording() as recorder:
        bundle, hit = await _card(ERICSSON)
    assert recorder.resolve().liveness == "snapshot"
    assert hit.name == "Telefonaktiebolaget L M Ericsson"
    assert hit.identifiers == {"se_org_number": ERICSSON}
    assert hit.finding == "Registered since 19 Aug 1918, limited company (aktiebolag)."
    [entity] = list(map_bolagsverket(bundle))
    assert not validate_shape([entity])
    assert entity["statementDate"] == "2026-12-21"
    assert entity["recordDetails"]["addresses"][0]["address"] == "16483, STOCKHOLM, Sverige"
    assert entity["recordDetails"]["addresses"][0]["country"]["code"] == "SE"
    assert read_register_status(entity)["liveness"] == "live"


@pytest.mark.parametrize(
    ("number", "liveness", "finding"),
    [
        (FILMNET, "terminal", "Deregistered on 30 June 2008, limited company (aktiebolag)."),
        (REVOLT, "pending",
         "In bankruptcy since 13 Feb 2025, registered since 1 Jan 1960, limited company (aktiebolag)."),
        (ACQUIRER, None,
         "Registered since 1 Jan 2001, with another proceeding on file, limited company (aktiebolag)."),
    ],
)
async def test_status(index, number, liveness, finding) -> None:
    bundle, hit = await _card(number)
    assert hit.finding == finding
    [entity] = list(map_bolagsverket(bundle))
    status = read_register_status(entity)
    assert (status["liveness"] if status else None) == liveness
    if number == FILMNET:
        assert entity["recordDetails"]["dissolutionDate"] == "2008-06-30"
        assert hit.summary.endswith("deregistered")
    assert "FUOT" not in str(entity) and "LIAV" not in str(entity)


async def test_a_number_the_index_lacks_is_a_note_card(index) -> None:
    bundle, hit = await _card("5560484837")
    assert hit.finding == "Not in the register's open data as indexed, which leaves out sole traders."
    assert hit.identifiers == {} and hit.name == "GLEIF NAME"
    assert list(map_bolagsverket(bundle)) == []


async def test_the_api_is_asked_for_a_number_the_index_lacks(index, monkeypatch, caplog) -> None:
    monkeypatch.setenv("BOLAGSVERKET_API_KEY", "id")
    monkeypatch.setenv("BOLAGSVERKET_CLIENT_SECRET", "secret")
    get_settings.cache_clear()
    new = {"organisationsnamn": {"organisationsnamnLista": [{"namn": "Nytt AB"}]}}
    with respx.mock, caplog.at_level(logging.ERROR):
        token = respx.post(bv._TOKEN_URL).mock(
            return_value=Response(200, text="<title>Request Rejected</title>")
        )
        with degradation.recording() as recorder, provenance.recording() as reads:
            bundle, hit = await _card("5560484837")
        [failed] = recorder
        assert bundle["not_found"] and failed.check == degradation.CHECK_SOURCE_READ
        # Elivågor AB, 29 Dec 2026: "Checked today" beside the index's sentence.
        chip = reads.resolve()
        assert chip.liveness == "snapshot"
        assert chip.source_as_of_iso() == "2026-12-21T00:00:00Z"
        assert "as indexed, which leaves out" in hit.finding

        token.mock(return_value=Response(200, json={"access_token": "t"}))
        respx.post(bv._ORGANISATIONER_URL).mock(
            return_value=Response(200, json={"organisationer": [new]})
        )
        bundle, hit = await _card("5560484837")
    assert hit.name == "Nytt AB" and bundle["tier"] == "api"


async def test_the_api_saying_no_record_is_a_live_read_and_says_so(index, monkeypatch) -> None:
    monkeypatch.setenv("BOLAGSVERKET_API_KEY", "id")
    monkeypatch.setenv("BOLAGSVERKET_CLIENT_SECRET", "secret")
    get_settings.cache_clear()
    with respx.mock, degradation.recording() as failures, provenance.recording() as reads:
        respx.post(bv._TOKEN_URL).mock(return_value=Response(200, json={"access_token": "t"}))
        respx.post(bv._ORGANISATIONER_URL).mock(
            return_value=Response(200, json={"organisationer": []})
        )
        bundle, hit = await _card("5560484837")
    assert bundle["not_found"] and failures == []
    assert reads.resolve().liveness == "live"
    assert bundle["coverage_note"] == bv.COVERAGE_API_NO_RECORD
    assert hit.finding == "No record in the register's API or in its open data as indexed."


def test_no_sentence_for_a_stub_or_an_empty_record() -> None:
    assert finding_bolagsverket({"is_stub": True}) is None
    assert finding_bolagsverket({"company": {}}) is None
