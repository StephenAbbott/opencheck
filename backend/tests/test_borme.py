"""BORME (Spain) — Section A acts of the Official Gazette of the Commercial
Register, read from an index the real builder makes (the BORME ticket,
30 Nov 2026).

The acts are synthetic but in BORME's exact published shape (the summary XML,
the province file XML, the labelled ``parrafo`` with its "Datos registrales"
tail). People's names are placeholders. Every index is built by
``scripts/build_borme_index.py`` from a fake fetch and read back through the
real adapter — the JAR / ONRC rule.
"""

from __future__ import annotations

import importlib.util
import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from opencheck.bods.mapper import map_borme
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_borme
from opencheck.routers.lookup import _build_derived, _build_result_hit, _dispatch, _LookupCtx
from opencheck.sources import REGISTRY, borme
from opencheck.sources.borme import (
    ES_RA_CODES,
    company_name,
    company_state,
    has_document_number,
    name_key,
    normalise_gleif_number,
    normalise_sheet,
    parse_act,
    parse_registry_data,
    role_of,
    scrub,
)

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_borme_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_borme_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

DAY1 = date(2020, 1, 2)
DAY2 = date(2020, 1, 3)  # no issue (404)
DAY3 = date(2020, 1, 7)

# One act per tuple: (act number, heading, body).
ACTS: dict[date, list[tuple[int, str, str]]] = {
    DAY1: [
        (
            1,
            "ALFA SOLUCIONES SL.",
            "Constitución. Comienzo de operaciones: 2.12.19. Objeto social: Consultoría. "
            "Domicilio: C/ MAYOR 1 (MADRID). Capital: 3.000,00 Euros. "
            "Declaración de unipersonalidad. Socio único: BETA HOLDING SL. "
            "Nombramientos. Adm. Unico: PEREZ GOMEZ ANA.  "
            "Datos registrales. S 8 , H M 700001, I/A 1 (20.12.19).",
        ),
        (
            2,
            "GAMMA INDUSTRIAL SA.",
            "Nombramientos. Consejero: LOPEZ RUIZ JUAN;GARCIA DIAZ LUIS. Presidente: "
            "LOPEZ RUIZ JUAN. Secretario: MARTIN SANZ EVA. Apoderado: OTERO VIDAL "
            "PABLO. Auditor: AUDITORES ASOCIADOS SL. Otros conceptos: DNI 12345678Z "
            "de un compareciente.  Datos registrales. T 100 , F 1, S 8, H M 50000, "
            "I/A 40 (19.12.19).",
        ),
        (
            3,
            "DELTA SERVICIOS SL.",
            "Ceses/Dimisiones. Adm. Unico: SANZ ORTEGA LUIS. Nombramientos. Liquidador: "
            "SANZ ORTEGA LUIS. Disolución. Voluntaria. Extinción.  Datos registrales. "
            "S 8 , H B 300001, I/A 7 (18.12.19).",
        ),
        (
            4,
            "EPSILON COMERCIAL SL.",
            "Nombramientos. Adm. Unico: RAMOS PRIETO JOSE.  Datos registrales. S 8 , "
            "H M 800001, I/A 3 (18.12.19).",
        ),
        (
            5,
            "EPSILON COMERCIAL SL.",
            "Nombramientos. Adm. Unico: VEGA PARDO MARIA.  Datos registrales. S 8 , "
            "H B 800002, I/A 2 (18.12.19).",
        ),
    ],
    DAY3: [
        (
            10,
            "ALFA SOLUCIONES SL.",
            "Cambio de identidad del socio único: OMEGA INVERSIONES SA. Ceses/Dimisiones. "
            "Adm. Unico: PEREZ GOMEZ ANA. Nombramientos. Adm. Unico: RUIZ PEÑA CARLOS. "
            "Cambio de denominación social. ALFA NUEVA SL. Cambio de domicilio social. "
            "C/ REAL 5 (MADRID).  Datos registrales. S 8 , H M 700001, I/A 2 ( 3.01.20).",
        ),
        (
            11,
            "GAMMA INDUSTRIAL SA.",
            "Reelecciones. Consejero: GARCIA DIAZ LUIS. Ceses/Dimisiones. Secretario: "
            "MARTIN SANZ EVA.  Datos registrales. T 100 , F 2, S 8, H M 50000, I/A 41 "
            "( 3.01.20).",
        ),
    ],
}

PROVINCE = {DAY1: ("28", "MADRID"), DAY3: ("28", "MADRID")}


def _doc(day: date) -> str:
    return f"BORME-A-{day.year}-{day.timetuple().tm_yday}-{PROVINCE[day][0]}"


def _summary_xml(day: date) -> bytes:
    doc = _doc(day)
    items = (
        f"<item><identificador>{doc}</identificador><titulo>{PROVINCE[day][1]}</titulo>"
        f"<url_xml>https://www.boe.es/diario_borme/xml.php?id={doc}</url_xml></item>"
        # The index file, which the builder must skip.
        f"<item><identificador>BORME-A-{day.year}-1-99</identificador>"
        "<titulo>ÍNDICE ALFABÉTICO DE SOCIEDADES</titulo>"
        f"<url_xml>https://www.boe.es/diario_borme/xml.php?id=BORME-A-{day.year}-1-99</url_xml></item>"
    )
    return (
        '<?xml version="1.0" encoding="utf-8"?><response><status><code>200</code></status>'
        "<data><sumario><diario>"
        f'<seccion codigo="A" nombre="SECCIÓN PRIMERA">{items}</seccion>'
        '<seccion codigo="B" nombre="SECCIÓN SEGUNDA"><item><identificador>BORME-B-x</identificador>'
        "</item></seccion></diario></sumario></data></response>"
    ).encode()


def _parsed(day: date, i: int) -> dict[str, Any]:
    n, head, text = ACTS[day][i]
    act = parse_act(f"{n} - {head}", text, day.year)
    assert act is not None
    return act


def _act_xml(day: date) -> bytes:
    body = "".join(
        f'<p class="articulo">{n} - {head}</p><p class="parrafo">{text}</p>'
        for n, head, text in ACTS[day]
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?><documento><metadatos>'
        f"<identificador>{_doc(day)}</identificador><titulo>{PROVINCE[day][1]}</titulo>"
        f"<fecha_publicacion>{day:%Y%m%d}</fecha_publicacion></metadatos>"
        f"<texto>{body}</texto></documento>"
    ).encode()


def fake_fetch(url: str) -> bytes | None:
    for day in ACTS:
        if url.endswith(day.strftime("%Y%m%d")):
            return _summary_xml(day)
        if url.endswith(_doc(day)):
            return _act_xml(day)
    if "/sumario/" in url:
        return None  # no issue that day
    raise AssertionError(f"unexpected request {url}")


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("BORME_DB_FILE", None)
    else:
        os.environ["BORME_DB_FILE"] = str(path)
    get_settings.cache_clear()
    borme.reset_connection()


def _build(tmp_path: Path, *, until: date = DAY3, fetch=fake_fetch) -> tuple[Path, dict]:
    db = tmp_path / "borme.sqlite"
    totals = builder.build(
        db, since=DAY1, until=until, max_days=100, workers=2, fetch=fetch, log=lambda _: None
    )
    return db, totals


@pytest.fixture()
def index(tmp_path: Path):
    db, totals = _build(tmp_path)
    _point_at(db)
    yield db, totals
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    previous = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty")
    _point_at(None)
    yield
    if previous is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous
    _point_at(None)


async def _fetch(hit_id: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["borme"].fetch(hit_id, legal_name=legal_name)


def _by_type(statements) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {"entity": [], "person": [], "relationship": []}
    for s in statements:
        out[s["recordType"]].append(s)
    return out


# ---------------------------------------------------------------------------
# The parser
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("text", "sheet", "inscription", "day"),
    [
        ("Datos registrales. S 8 , H M 694405, I/A 14 ( 5.08.26).", "M-694405", "14", "2026-08-05"),
        ("Datos registrales. T 1, F 2, S 8, H MA146279, I/A 7 (20.11.26).", "MA-146279", "7", "2026-11-20"),
        ("Datos registrales. H BI 1235,A, I/A 3 (1.02.21).", "BI-1235-A", "3", "2021-02-01"),
        ("Datos registrales. S 8 , H M 1, I/ 129 .(17.11.26).", "M-1", "129", "2026-11-17"),
        ("Datos registrales. S 8 , H M 2, I/A 4 1 ( 1.06.23).", "M-2", "4 1", "2023-06-01"),
    ],
)
def test_the_registry_data_tail_is_read_in_every_spelling(text, sheet, inscription, day):
    got = parse_registry_data(text, 2026)
    assert got == {"sheet": sheet, "inscription": inscription, "inscription_date": day}


def test_a_heading_loses_its_act_number_and_register_note():
    assert company_name("537492 - ALTER5 FINANCIAL TECHNOLOGIES SL.") == "ALTER5 FINANCIAL TECHNOLOGIES SL"
    assert company_name("12 - LUGO PIEDRA SA (R.M. A CORUÑA).") == "LUGO PIEDRA SA"


def test_names_key_on_the_words_not_the_legal_form():
    assert name_key("Banco Santander, S.A.") == name_key("BANCO SANTANDER SA")
    assert name_key("ALFA NUEVA, SOCIEDAD LIMITADA") == name_key("Alfa Nueva SL")
    assert name_key("Construcciones Pérez & Hijos SL") == name_key("CONSTRUCCIONES PEREZ Y HIJOS")


def test_attorneys_and_auditors_are_not_roles():
    assert role_of("Adm. Unico")[0] == "sole_administrator"
    assert role_of("Consejero")[0] == "board_member"
    assert role_of("Apoderado") is None
    assert role_of("Auditor") is None


def test_an_act_keeps_labelled_facts_only():
    act = _parsed(DAY1, 1)
    kinds = [e["k"] for e in act["events"]]
    assert "appointed" in kinds
    blob = json.dumps(act, ensure_ascii=False)
    assert "OTERO VIDAL" not in blob, "attorneys are never stored (decision E)"
    assert "AUDITORES ASOCIADOS" not in blob, "auditors are never stored (decision E)"
    assert "compareciente" not in blob, "Otros conceptos is dropped (decision D)"
    assert not has_document_number(blob)


def test_the_scrub_removes_dni_and_nie_shapes():
    assert not has_document_number(scrub("titular 12345678Z y X-1234567-L"))
    assert has_document_number("12345678Z")
    assert not has_document_number("H M 694405")


def test_sheets_and_gleif_numbers_normalise():
    assert normalise_sheet("H M 694405") == "M-694405"
    assert normalise_sheet("bi-1235-a") == "BI-1235-A"
    assert normalise_sheet("A39000013") is None, "a NIF is not a sheet"
    assert normalise_gleif_number(" a 39000013 ") == "A39000013"
    with pytest.raises(ValueError):
        normalise_gleif_number("  ")


def test_company_state_follows_the_acts_in_order():
    acts = [
        {"published": "2020-01-02", "act": 1, "doc": "D1", **_parsed(DAY1, 0)},
        {"published": "2020-01-07", "act": 10, "doc": "D3", **_parsed(DAY3, 0)},
    ]
    state = company_state(acts)
    assert state["name"] == "ALFA NUEVA SL"
    assert "ALFA SOLUCIONES SL" in state["former_names"]
    assert [o["name"] for o in state["officers"]] == ["RUIZ PEÑA CARLOS"]
    assert state["sole_shareholder"]["name"] == "OMEGA INVERSIONES SA"
    assert [h["name"] for h in state["former_sole_shareholders"]] == ["BETA HOLDING SL"]
    assert state["former_sole_shareholders"][0]["until"] == "2020-01-03"
    assert state["status"]["class"] == "unknown"


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------

def test_the_builder_reads_whole_days_and_skips_the_index_file(index):
    _, totals = index
    assert totals["schema_version"] == borme.INDEX_SCHEMA_VERSION
    assert totals["last_day"] == DAY3.isoformat()
    assert totals["cut"] == DAY3.isoformat()
    assert totals["acts"] == "7"
    assert totals["stopped"] == ""
    assert totals["built_at"].endswith("Z") and "T" in totals["built_at"]


def test_the_builder_is_incremental_and_stops_at_a_gap(tmp_path):
    db, totals = _build(tmp_path, until=DAY1)
    assert totals["last_day"] == DAY1.isoformat()
    calls: list[str] = []

    def failing(url: str) -> bytes | None:
        calls.append(url)
        if url.endswith(DAY3.strftime("%Y%m%d")):
            raise TimeoutError("BOE did not answer")
        return fake_fetch(url)

    totals = builder.build(
        db, since=DAY1, until=DAY3, max_days=10, workers=1, fetch=failing, log=lambda _: None
    )
    assert not any(DAY1.strftime("%Y%m%d") in c for c in calls), "already-read days are not read again"
    assert totals["last_day"] == (DAY3.replace(day=6)).isoformat()
    assert totals["stopped"].startswith(DAY3.isoformat())
    assert totals["acts"] == "5"


def test_the_builder_refuses_a_document_number_that_survives(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "has_document_number", lambda text: "PEREZ" in (text or ""))
    _, totals = _build(tmp_path)
    assert totals["stopped"].startswith(DAY1.isoformat())
    assert totals["acts"] == "0"


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------

def test_the_adapter_declares_its_lookup_wiring():
    adapter = REGISTRY["borme"]
    assert adapter.lookup_pass_legal_name is True
    (deriver,) = adapter.lookup_derivers
    assert deriver.ra_codes == ES_RA_CODES
    assert "RA000534" not in ES_RA_CODES
    info = adapter.info
    assert info.license == "BOE-Reuse-2024" and info.country == "ES"


async def test_a_company_is_found_by_gleifs_name_and_read_as_a_snapshot(index):
    bundle = await _fetch("B12345678", "Alfa Nueva, S.L.")
    assert bundle["sheet"] == "M-700001"
    assert bundle["matched_by"] == "name"
    assert bundle["founded"] == "2019-12-20"
    assert bundle["address"] == "C/ REAL 5 (MADRID)"
    assert [o["name"] for o in bundle["officers"]] == ["RUIZ PEÑA CARLOS"]
    assert bundle["sole_shareholder"]["name"] == "OMEGA INVERSIONES SA"
    assert bundle["link"].startswith("https://www.boe.es/borme/dias/2020/01/07/pdfs/")
    # A former name finds it too.
    assert (await _fetch("B12345678", "ALFA SOLUCIONES SL"))["sheet"] == "M-700001"


async def test_an_extinguished_company_is_terminal_and_keeps_no_officers(index):
    bundle = await _fetch("B30000001", "DELTA SERVICIOS SL")
    assert bundle["status_class"] == "terminal"
    assert bundle["status_date"] == "2019-12-18"
    assert bundle["officers"] == []


async def test_two_sheets_with_one_name_at_once_are_refused(index):
    bundle = await _fetch("B80000001", "EPSILON COMERCIAL SL")
    assert bundle["not_found"] and bundle["reason"] == "ambiguous"
    assert "identifiers" not in bundle or not bundle.get("sheet")


async def test_an_absent_name_is_a_note_card_not_a_degradation(index):
    from opencheck import degradation

    with degradation.recording() as degraded:
        bundle = await _fetch("B99999999", "NINGUNA EMPRESA SL")
    assert bundle["not_found"] and bundle["reason"] == "not_found"
    assert not degraded


@pytest.mark.parametrize(
    ("hit_id", "name", "reason"),
    [
        ("B99999999", "NINGUNA EMPRESA SL", "not_found"),
        ("M-1", "", "not_found"),
        ("B99999999", "", "no_name"),
        ("B80000001", "EPSILON COMERCIAL SL", "ambiguous"),
    ],
)
async def test_a_note_card_is_a_snapshot_never_a_placeholder(index, hit_id, name, reason):
    """RED ROOF EVENTS S.L. (28 Dec 2026): "No source was contacted" beside
    "No act in BORME since 2020 under this name"."""
    from opencheck import provenance
    from opencheck.sources import borme

    with provenance.recording() as rec:
        bundle = await _fetch(hit_id, name)
    assert bundle["reason"] == reason and bundle["is_stub"] is False
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot"
    assert resolved.source_as_of == provenance.parse_moment(borme.read_meta()["cut"])
    assert resolved.retrieved_at is not None


async def test_without_an_index_nothing_is_announced(no_index):
    assert REGISTRY["borme"].covers_lei("5493006QMFDDMYWIAM13") is False
    bundle = await _fetch("A39000013", "BANCO SANTANDER SA")
    assert bundle["is_stub"] is True


async def test_name_search_finds_the_current_name(index):
    from opencheck.sources.base import SearchKind

    hits = await REGISTRY["borme"].search("alfa nueva", SearchKind.ENTITY)
    assert hits and hits[0].hit_id == "M-700001"
    assert hits[0].identifiers == {"es_hoja": "M-700001"}


# ---------------------------------------------------------------------------
# The mapper and the finding
# ---------------------------------------------------------------------------

async def test_the_mapper_draws_officers_as_an_inference_and_the_sole_holder(index):
    bundle = await _fetch("A50000000", "GAMMA INDUSTRIAL SA")
    groups = _by_type(map_borme(bundle))
    company = groups["entity"][0]
    rd = company["recordDetails"]
    assert rd["jurisdiction"]["code"] == "ES"
    assert rd["identifiers"] == [
        {"id": "M-50000", "scheme": "ES-RM-HOJA", "schemeName": borme_scheme_name()}
    ]
    notes = " ".join(a["description"] for a in company.get("annotations") or [])
    assert "OpenCheck's reading of the BORME acts" in notes
    names = sorted(p["recordDetails"]["names"][0]["fullName"] for p in groups["person"])
    assert names == ["GARCIA DIAZ LUIS", "LOPEZ RUIZ JUAN"], "the secretary ceased"
    types = sorted(
        i["type"] for r in groups["relationship"] for i in r["recordDetails"]["interests"]
    )
    assert types == ["boardChair", "boardMember", "boardMember"]
    for r in groups["relationship"]:
        for i in r["recordDetails"]["interests"]:
            assert i["beneficialOwnershipOrControl"] is False
            assert "OpenCheck's reading of the acts" in i["details"]

    groups = _by_type(map_borme(await _fetch("B1", "ALFA NUEVA SL")))
    holdings = [
        r for r in groups["relationship"]
        if r["recordDetails"]["interests"][0]["type"] == "shareholding"
    ]
    assert len(holdings) == 2
    current = [r for r in holdings if r["recordStatus"] != "closed"]
    (interest,) = current[0]["recordDetails"]["interests"]
    assert interest["share"] == {"exact": 100.0}
    assert "beneficialOwnershipOrControl" not in interest
    entity_parties = [e for e in groups["entity"][1:]]
    assert all("jurisdiction" not in e["recordDetails"] for e in entity_parties)


def borme_scheme_name() -> str:
    from opencheck.bods.mappers.spain import ES_SHEET_SCHEME_NAME

    return ES_SHEET_SCHEME_NAME


def test_a_note_card_and_a_stub_map_to_nothing():
    assert list(map_borme({"not_found": True, "sheet": None})) == []
    assert list(map_borme({"is_stub": True})) == []


async def test_the_finding_sentence(index):
    alfa = finding_borme(await _fetch("B1", "ALFA NUEVA SL"))
    assert alfa.startswith("Formed 20 Dec 2019") or alfa.startswith("Formed")
    assert "1 officer appointed per BORME since 2020" in alfa
    assert "sole shareholder OMEGA INVERSIONES SA" in alfa
    delta = finding_borme(await _fetch("B1", "DELTA SERVICIOS SL"))
    assert delta.startswith("Extinguished")
    assert "officer" not in delta
    assert "More than one" in finding_borme(await _fetch("B1", "EPSILON COMERCIAL SL"))
    for name in ("ALFA NUEVA SL", "GAMMA INDUSTRIAL SA", "NOBODY SL"):
        assert len(finding_borme(await _fetch("B1", name))) <= MAX_FINDING_CHARS


# ---------------------------------------------------------------------------
# The pipeline
# ---------------------------------------------------------------------------

def _dispatched(ctx: _LookupCtx) -> set[str]:
    tasks = _dispatch(ctx, only="borme")
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_dispatched_on_the_three_registry_codes_only_with_an_index(index):
    for ra in ("RA000533", "RA000780", "RA000535"):
        ctx = _LookupCtx(lei="5493006QMFDDMYWIAM13", jurisdiction="ES", registered_as="A39000013")
        _build_derived(ctx, ra)
        assert ctx.derived.get("es_registration") == "A39000013"
        assert _dispatched(ctx) == {"borme"}
    ctx = _LookupCtx(lei="5493006QMFDDMYWIAM13", jurisdiction="ES", registered_as="A39000013")
    _build_derived(ctx, "RA000534")
    assert _dispatched(ctx) == set()


def test_not_dispatched_without_an_index(no_index):
    ctx = _LookupCtx(lei="5493006QMFDDMYWIAM13", jurisdiction="ES", registered_as="A39000013")
    _build_derived(ctx, "RA000535")
    assert _dispatched(ctx) == set()


async def test_the_hit_asserts_the_sheet_and_never_gleifs_number(index):
    ctx = _LookupCtx(lei="5493006QMFDDMYWIAM13", legal_name="ALFA NUEVA SL", jurisdiction="ES", registered_as="B12345678")
    _build_derived(ctx, "RA000535")
    hit = _build_result_hit("borme", await _fetch("B12345678", "ALFA NUEVA SL"), ctx)
    assert hit is not None
    assert hit.hit_id == "M-700001"
    assert hit.identifiers == {"es_hoja": "M-700001"}
    assert hit.summary == "ES hoja M-700001 · Madrid"

    ctx = _LookupCtx(lei="5493006QMFDDMYWIAM13", legal_name="NOBODY SL", jurisdiction="ES", registered_as="B99")
    _build_derived(ctx, "RA000535")
    hit = _build_result_hit("borme", await _fetch("B99", "NOBODY SL"), ctx)
    assert hit is not None and hit.identifiers == {}
    assert hit.finding and "No act in BORME since 2020" in hit.finding


@pytest.mark.parametrize(
    "error",
    [
        __import__("ssl").SSLError("record layer failure"),
        __import__("http.client").client.IncompleteRead(b""),
        ConnectionResetError(),
    ],
)
def test_http_get_retries_a_transport_failure_while_reading(monkeypatch, error):
    """A TLS error or a cut connection during the read is retried, not fatal
    (it stopped a 2,100-day backfill at 7 Dec 2021)."""
    calls = {"n": 0}

    class _Body:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            calls["n"] += 1
            if calls["n"] == 1:
                raise error
            return b"<ok/>"

    monkeypatch.setattr(builder.urllib.request, "urlopen", lambda *a, **k: _Body())
    monkeypatch.setattr(builder.time, "sleep", lambda s: None)
    assert builder.http_get("https://example.invalid/x") == b"<ok/>"
    assert calls["n"] == 2


def test_http_get_raises_after_the_last_try(monkeypatch):
    import ssl

    def _fail(*a, **k):
        raise ssl.SSLError("record layer failure")

    monkeypatch.setattr(builder.urllib.request, "urlopen", _fail)
    monkeypatch.setattr(builder.time, "sleep", lambda s: None)
    with pytest.raises(ssl.SSLError):
        builder.http_get("https://example.invalid/x", tries=3)


async def test_the_card_a_reader_sees_carries_the_snapshot_chip(index):
    """The pipeline's own path from the read to the hit's freshness chip."""
    from opencheck.routers import lookup

    adapter = REGISTRY["borme"]
    _, bundle, prov = await lookup._run_source(
        "borme", adapter.fetch("B99999999", legal_name="NINGUNA EMPRESA SL")
    )
    assert bundle["not_found"] is True
    chip = prov.to_dict()
    assert chip["liveness"] == "snapshot"
    assert chip["source_as_of"] and chip["retrieved_at"]
