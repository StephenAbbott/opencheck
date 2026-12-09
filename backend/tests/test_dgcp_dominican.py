"""DGCP — Dominican public contracts and supplier-register standing.

Answer shapes are cut from real DGCP API answers of 9 Dec 2026 (Compañía
Dominicana de Teléfonos, RNC 1-01-00157-7), with the contact person, phones
and e-mails left out. The inhabilitados rows quote the register's own words.
"""

from __future__ import annotations

import asyncio
import csv
import sqlite3
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
import respx

from opencheck import degradation, licensing
from opencheck.bods import map_dgcp_dominican
from opencheck.findings import finding_dgcp_dominican
from opencheck.risk import assess_bundle
from opencheck.sources import dgcp_dominican as d
from opencheck.sources.schemas import SourceSchemaError, validate_raw
from opencheck.sources.schemas.dgcp_dominican import DgcpDominicanBundle

CLARO = "101001577"
CLARO_NAME = "COMPANIA DOMINICANA DE TELEFONOS SA"


def supplier(rnc: str = CLARO, **over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "rpe": 1234,
        "razon_social": "Compañía Dominicana de Teléfonos, S. A.",
        "tipo_documento": "RNC",
        "numero_documento": rnc,
        "estado": "Activo",
        "tipo_persona": "Persona Jurídica",
        "forma_juridica": "Sociedades Comerciales",
        "fecha_creacion_empresa": "1930-01-01T04:00:00.000Z",
        "fecha_registro_rpe": "2005-11-21T17:31:00.000Z",
        "numero_registro_mercantil": "1234SD",
        "provincia": "Santo Domingo",
        "url_certificacion": "https://www.dgcp.gob.do/constancia/descargar/1",
        "contacto": "Placeholder Person",
        "telefono": "000-000-0000",
        "correo": "placeholder@example.do",
    }
    base.update(over)
    return base


def contract(code: str, **over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "codigo_contrato": code,
        "codigo_proceso": f"PROC-{code}",
        "estado_contrato": "Activo",
        "estado_adjudicacion": "Adjudicado",
        "fecha_adjudicacion": "2026-07-29T01:13:17.02Z",
        "divisa": "DOP",
        "valor_contratado": 1000.4,
        "descripcion": "Servicio de telefonía",
        "unidad_compra": "Liga Municipal Dominicana",
        "codigo_unidad_compra": "1",
        "url_contrato": f"https://comunidad.comprasdominicana.gob.do/x/{code}",
    }
    base.update(over)
    return base


def wrapped(content: Any, pages: int = 1) -> dict[str, Any]:
    return {
        "code": 200, "hasError": False, "payload": {"content": content},
        "page": 1, "limit": 1000, "totalResults": len(content or []), "pages": pages,
    }


class _MemoryCache:
    def __init__(self) -> None:
        self.store: dict[str, Any] = {}

    def get_payload(self, key: str, max_age_days: float | None = None) -> Any:
        return (self.store[key], "2026-12-09T00:00:00Z") if key in self.store else None

    def put(self, key: str, payload: Any) -> None:
        self.store[key] = payload


def _settings(**over: Any) -> MagicMock:
    values = {"allow_live": True, "dgcp_dominican_db_file": None, "dgcp_dominican_db_url": ""}
    values.update(over)
    return MagicMock(**values)


@pytest.fixture
def adapter(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> d.DgcpDominicanAdapter:
    monkeypatch.setattr(d, "get_settings", lambda: _settings(
        dgcp_dominican_db_file=str(tmp_path / "absent.sqlite")))
    monkeypatch.setattr(d, "_RATE_PER_MINUTE", 60_000.0)
    d._BUCKETS.clear()
    d.reset_connection()
    a = d.DgcpDominicanAdapter()
    a._cache = _MemoryCache()  # type: ignore[assignment]
    yield a
    d.reset_connection()


SUPPLIER_HEADER = [
    "RPE", "RAZON_SOCIAL", "NUMERO_DOCUMENTO", "TIPO_DOCUMENTO", "ESTADO_RPE",
    "TIPO_PERSONA", "NUMERO_REGISTRO_MERCANTIL", "CORREO_NOTIFICACIONES",
]
ACTION_HEADER = [
    "RPE", "MOTIVO_INHABILITACION", "FECHA", "FECHA_INHABILITACION",
    "FECHA_HABILITACION", "FECHA_FIRMA_RESOLUCION", "OFICIO_INHABILITACION",
    "URL_CERTIFICACION_RPE",
]
DEBARRED = (
    "Resolución RIC-170-2023 que inhabilita permanentemente, por presentar "
    "documentos falsos o adulterados, conforme al Núm. 7) del párr. III del art. 66"
)
SUSPENDED = (
    "Suspensión cautelar por posible vinculación societaria con proveedores "
    "investigados, Resolución DGCP44-2026-003760"
)


def _write(path: Path, header: list[str], rows: list[list[Any]]) -> Path:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    return path


def _index(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, actions: list[list[Any]]) -> Path:
    sup = _write(tmp_path / "prov.csv", SUPPLIER_HEADER, [
        [1234, "Compañía Dominicana de Teléfonos", CLARO, "RNC", "Activo",
         "Persona Jurídica", "1234SD", "x@example.do"],
        [55, "Juan Placeholder", "00100000008", "Cédula", "Activo",
         "Persona Física", "", "y@example.do"],
        [77, "Constructora Uno", "130000018", "RNC", "Inhabilitado",
         "Persona Jurídica", "17469SD", ""],
    ])
    act = _write(tmp_path / "inhab.csv", ACTION_HEADER, actions)
    out = tmp_path / "dgcp_dominican.sqlite"
    d.build_index(sup, act, out, min_suppliers=1)
    monkeypatch.setattr(d, "get_settings", lambda: _settings(dgcp_dominican_db_file=str(out)))
    d.reset_connection()
    return out


# ---------------------------------------------------------------------------
# Identifiers
# ---------------------------------------------------------------------------


def test_the_rnc_check_digit() -> None:
    assert d.rnc_valid(CLARO)
    assert not d.rnc_valid("101001578")
    assert not d.rnc_valid("111111111")
    assert d.normalise_rnc("1-01-00157-7") == CLARO
    assert d.normalise_rnc("101-00157-7") == CLARO
    assert d.normalise_rnc("17469SD") == ""
    assert d.format_rnc(CLARO) == "1-01-00157-7"


def test_routes_by_what_gleif_filed() -> None:
    assert d.candidate_route("RA000175", "1-01-00157-7") == ("rnc", CLARO)
    assert d.candidate_route("RA001058", CLARO) == ("rnc", CLARO)
    assert d.candidate_route("RA000175", "17469SD") == ("register_number", "17469SD")
    assert d.candidate_route("RA000585", CLARO) is None
    assert d.register_keys("17469 SD") == ["17469SD"]
    assert d.register_keys("17469") == ["17469", "17469SD"]


# ---------------------------------------------------------------------------
# The register's actions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("text, kind", [
    (DEBARRED, "debarment"),
    (SUSPENDED, "suspension"),
    ("Cancelación a solicitud del proveedor", "cancelled_at_request"),
    ("Suspendido bajo el régimen de inhabilidades del artículo 14", "suspension"),
    ("Régimen de prohibiciones, artículo 99", "prohibition"),
    ("Cancelación por duplicidad de registro", "duplicate"),
    ("Incumplimiento de contrato", "breach"),
    ("", "other"),
])
def test_actions_are_classified_from_the_registers_words(text: str, kind: str) -> None:
    assert d.classify_action(text) == kind


def test_a_debarment_is_current_until_reinstated() -> None:
    base = {"kind": "debarment", "resolution": "RIC-1", "until": None}
    assert d.action_current(base, "2026-12-09")
    assert d.action_current({**base, "until": "2027-01-01"}, "2026-12-09")
    assert not d.action_current({**base, "until": "2026-01-01"}, "2026-12-09")
    assert not d.action_current({**base, "resolution": None}, "2026-12-09")
    assert not d.action_current({**base, "kind": "suspension"}, "2026-12-09")


def test_the_index_keeps_legal_persons_and_no_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = _index(tmp_path, monkeypatch, [
        [77, DEBARRED, "2026-12-08 11:45:33.467", "2026-12-08 00:00:00.000", "",
         "2026-12-08", "RIC-170-2023", "https://example.do/c"],
        [55, DEBARRED, "2026-12-08", "2026-12-08", "", "", "RIC-1", ""],
    ])
    conn = sqlite3.connect(out)
    assert conn.execute("SELECT rpe, rnc, regkey FROM supplier ORDER BY rpe").fetchall() == [
        (77, "130000018", "17469SD"), (1234, CLARO, "1234SD"),
    ]
    dump = "\n".join(conn.iterdump())
    for absent in ("Placeholder", "Teléfonos", "example.do", "falsos", "00100000008"):
        assert absent not in dump
    actions = d.actions_for(77)
    assert actions == [{
        "kind": "debarment", "recorded": "2026-12-08", "start": "2026-12-08",
        "until": None, "resolution": "RIC-170-2023", "grounds": "false_documents",
        "permanent": True,
    }]
    assert d.actions_for(55) == []  # a natural person's action is not kept
    assert d.rncs_for_register_number("17469") == ["130000018"]


def test_a_changed_header_stops_the_build(tmp_path: Path) -> None:
    sup = _write(tmp_path / "p.csv", ["RPE", "NAME"], [[1, "x"]])
    act = _write(tmp_path / "a.csv", ACTION_HEADER, [])
    with pytest.raises(d.IndexBuildError):
        d.build_index(sup, act, tmp_path / "o.sqlite", min_suppliers=1)


# ---------------------------------------------------------------------------
# Live reads
# ---------------------------------------------------------------------------


@respx.mock
def test_the_rnc_route_reads_the_supplier_and_its_contracts(
    adapter: d.DgcpDominicanAdapter,
) -> None:
    respx.get(d.SUPPLIERS_URL).mock(return_value=httpx.Response(200, json=wrapped([supplier()])))
    contracts = respx.get(d.CONTRACTS_URL).mock(return_value=httpx.Response(200, json=wrapped([
        contract("C1"),
        contract("C2", valor_contratado=500, estado_contrato="Cancelado"),
        contract("C3", divisa="USD", valor_contratado=99),
    ])))
    with degradation.recording() as recorded:
        bundle = asyncio.run(adapter.fetch_by_identifiers(
            "984500C7FC95CH9C6696", "1-01-00157-7", "RA000175", legal_name=CLARO_NAME))
    assert bundle["is_stub"] is False and bundle["matched_via"] == "rnc"
    assert bundle["totals"]["contracts"] == 3
    assert bundle["totals"]["value_dop"] == 1000  # cancelled and USD left out
    assert bundle["totals"]["cancelled"] == 1 and bundle["totals"]["other_currency"] == 1
    assert bundle["contracts"][0]["awarded"] == "2026-07-28"  # the day in the DR
    assert "contacto" not in bundle["supplier"] and "telefono" not in str(bundle)
    # No index: the card says the register's actions were not read.
    assert bundle["actions_read"] is False
    assert [r.check for r in recorded] == [degradation.CHECK_SOURCE_READ]
    assert contracts.call_count == 1
    asyncio.run(adapter.fetch(CLARO))
    assert contracts.call_count == 1  # the deepen re-fetch is the cache


@respx.mock
def test_a_different_name_is_refused(adapter: d.DgcpDominicanAdapter) -> None:
    respx.get(d.SUPPLIERS_URL).mock(return_value=httpx.Response(
        200, json=wrapped([supplier(razon_social="Constructora Balarias SRL")])))
    contracts = respx.get(d.CONTRACTS_URL)
    bundle = asyncio.run(adapter.fetch_by_identifiers(
        "X", CLARO, "RA000175", legal_name=CLARO_NAME))
    assert bundle["name_mismatch"] is True and bundle["supplier"] is None
    assert contracts.call_count == 0
    assert list(map_dgcp_dominican(bundle)) == []


@respx.mock
def test_no_record_is_an_answer(adapter: d.DgcpDominicanAdapter) -> None:
    respx.get(d.SUPPLIERS_URL).mock(return_value=httpx.Response(200, json=wrapped(None)))
    with degradation.recording() as recorded:
        bundle = asyncio.run(adapter.fetch_by_identifiers(
            "X", CLARO, "RA000175", legal_name=CLARO_NAME))
    assert bundle["not_found"] is True and bundle["is_stub"] is False
    assert recorded == []


@respx.mock
def test_a_natural_person_is_never_read(adapter: d.DgcpDominicanAdapter) -> None:
    respx.get(d.SUPPLIERS_URL).mock(return_value=httpx.Response(
        200, json=wrapped([supplier(tipo_persona="Persona Física")])))
    bundle = asyncio.run(adapter.fetch_by_identifiers(
        "X", CLARO, "RA000175", legal_name=CLARO_NAME))
    assert bundle["not_found"] is True and bundle["supplier"] is None


@respx.mock
def test_an_error_answer_is_a_degradation_never_no_record(
    adapter: d.DgcpDominicanAdapter,
) -> None:
    respx.get(d.SUPPLIERS_URL).mock(return_value=httpx.Response(
        500, json={"code": 500, "hasError": True, "payload": None}))
    with degradation.recording() as recorded:
        bundle = asyncio.run(adapter.fetch_by_identifiers(
            "X", CLARO, "RA000175", legal_name=CLARO_NAME))
    assert bundle["is_stub"] is True and bundle["not_found"] is False
    assert [r.reason for r in recorded] == [degradation.REASON_UPSTREAM_ERROR]


def test_no_live_reads_is_a_stub(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(d, "get_settings", lambda: _settings(allow_live=False))
    a = d.DgcpDominicanAdapter()
    assert asyncio.run(a.fetch(CLARO))["is_stub"] is True
    assert a.info.live_available is False


@respx.mock
def test_the_register_number_route_needs_the_index_and_the_name(
    adapter: d.DgcpDominicanAdapter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    supplier_route = respx.get(d.SUPPLIERS_URL)
    bundle = asyncio.run(adapter.fetch_by_identifiers(
        "X", "17469SD", "RA000175", legal_name="Constructora Uno SRL"))
    assert bundle["is_stub"] is True and supplier_route.call_count == 0

    _index(tmp_path, monkeypatch, [])
    supplier_route.mock(return_value=httpx.Response(200, json=wrapped([supplier(
        "130000018", rpe=77, razon_social="Constructora Uno, S.R.L.")])))
    respx.get(d.CONTRACTS_URL).mock(return_value=httpx.Response(200, json=wrapped([])))
    bundle = asyncio.run(adapter.fetch_by_identifiers(
        "X", "17469SD", "RA000175", legal_name="Constructora Uno SRL"))
    assert bundle["matched_via"] == "register_number" and bundle["rnc"] == "130000018"
    assert bundle["actions_read"] is True and bundle["totals"] is None


# ---------------------------------------------------------------------------
# The debarment signal (decision C)
# ---------------------------------------------------------------------------


def _debarred_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, adapter: d.DgcpDominicanAdapter,
    *, status: str, actions: list[list[Any]],
) -> dict[str, Any]:
    _index(tmp_path, monkeypatch, actions)
    adapter._cache.put(adapter._key("130000018"), {  # type: ignore[attr-defined]
        "supplier": d.reduce_supplier(supplier("130000018", rpe=77, estado=status,
                                               razon_social="Constructora Uno")),
        "rows": [d.reduce_contract(contract("C1"))],
        "truncated": False,
    })
    return asyncio.run(adapter.fetch("130000018"))


def test_a_current_debarment_raises_debarment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, adapter: d.DgcpDominicanAdapter,
) -> None:
    bundle = _debarred_bundle(tmp_path, monkeypatch, adapter, status="Inhabilitado", actions=[
        [77, DEBARRED, "2026-12-08", "2026-12-08", "", "", "RIC-170-2023", ""],
    ])
    assert bundle["debarred_now"] is True
    bods = list(map_dgcp_dominican(bundle))
    signals = assess_bundle("dgcp_dominican", bundle, bods, hit_id="130000018")
    assert [s.code for s in signals] == ["DEBARMENT"]
    s = signals[0]
    assert s.confidence == "high"
    assert s.evidence["statement_id"] == bods[0]["statementId"]
    term = s.evidence["debarment_terms"][0]
    assert term["decision"] == "RIC-170-2023" and "end_date" not in term
    assert "RIC-170-2023" in s.summary and "false or altered documents" in s.summary


@pytest.mark.parametrize("status, actions", [
    # A suspension is the card's status, never a debarment.
    ("Suspendido", [[77, SUSPENDED, "2026-06-01", "2026-06-01", "", "", "DGCP44-2026-003760", ""]]),
    # Reinstated.
    ("Activo", [[77, DEBARRED, "2024-01-01", "2024-01-01", "2025-01-01", "", "RIC-1", ""]]),
    # The register no longer shows the supplier as debarred.
    ("Activo", [[77, DEBARRED, "2026-12-08", "2026-12-08", "", "", "RIC-170-2023", ""]]),
])
def test_anything_else_raises_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, adapter: d.DgcpDominicanAdapter,
    status: str, actions: list[list[Any]],
) -> None:
    bundle = _debarred_bundle(tmp_path, monkeypatch, adapter, status=status, actions=actions)
    assert bundle["debarred_now"] is False
    assert assess_bundle("dgcp_dominican", bundle, list(map_dgcp_dominican(bundle))) == []


# ---------------------------------------------------------------------------
# Mapper, finding, hit, schema, licence
# ---------------------------------------------------------------------------


def _bundle(**over: Any) -> dict[str, Any]:
    summary = d.summarise([d.reduce_contract(contract("C1")), d.reduce_contract(contract("C2"))])
    base = d.DgcpDominicanAdapter()._bundle(
        CLARO, CLARO_NAME, supplier=d.reduce_supplier(supplier()), is_stub=False,
        totals=summary["totals"], buyers=summary["buyers"], contracts=summary["contracts"],
        actions_read=True,
    )
    base.update(over)
    return base


def test_the_mapper_writes_one_entity_with_the_rnc() -> None:
    (stmt,) = list(map_dgcp_dominican(_bundle()))
    ids = {i["scheme"]: i["id"] for i in stmt["recordDetails"]["identifiers"]}
    assert ids == {"DO-RNC": CLARO, "DO-RPE": "1234"}
    assert "2 contracts awarded" in stmt["recordDetails"]["entityType"]["details"]
    assert stmt["statementDate"] == "2026-07-28"


def test_the_finding_is_a_sum_of_values_never_ownership() -> None:
    sentence = finding_dgcp_dominican(_bundle())
    assert sentence.startswith("Dominican public contracts 2026: 2 contracts")
    assert "DOP 2,000" in sentence
    suspended = finding_dgcp_dominican(_bundle(supplier={**d.reduce_supplier(supplier()),
                                                         "status": "Suspendido"}))
    assert "suspended (Suspendido)" in suspended
    for word in ("own", "control", "paid"):
        assert word not in sentence.lower()


def test_the_hit_asserts_no_identifier() -> None:
    from opencheck.routers.lookup import _build_result_hit

    ctx = MagicMock(lei="984500C7FC95CH9C6696", legal_name=CLARO_NAME)
    hit = _build_result_hit("dgcp_dominican", _bundle(), ctx)
    assert hit is not None and hit.identifiers == {}
    assert "RNC 1-01-00157-7" in hit.summary
    # No contracts and an active registration: an answer with no card.
    assert _build_result_hit("dgcp_dominican", _bundle(totals=None), ctx) is None
    # No contracts but suspended: the standing is the card.
    suspended = {**d.reduce_supplier(supplier()), "status": "Suspendido"}
    assert _build_result_hit("dgcp_dominican", _bundle(totals=None, supplier=suspended), ctx)


def test_the_schema_refuses_a_contact_field() -> None:
    with pytest.raises(SourceSchemaError):
        validate_raw("dgcp_dominican", DgcpDominicanBundle,
                     _bundle(supplier={**d.reduce_supplier(supplier()), "telefono": "1"}))


def test_the_licence_is_odbl_share_alike() -> None:
    terms = licensing.classify(d.LICENSE_ID)
    assert terms.share_alike is True and terms.attribution_required is True
    assert terms.commercial_use == "yes"


def test_dispatch_is_only_for_dominican_filings() -> None:
    assert d.DgcpDominicanAdapter.applies_to("RA000175", "1-01-00157-7")
    assert not d.DgcpDominicanAdapter.applies_to("RA000585", "1-01-00157-7")
    assert not d.DgcpDominicanAdapter.applies_to("RA000175", "")


def test_frontend_words_match_the_backend() -> None:
    """``frontend/src/lib/dgcp.ts`` copies ACTION_WORDS and GROUNDS_WORDS."""
    import re
    from pathlib import Path

    ts = (Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "dgcp.ts").read_text()

    def table(name: str) -> dict[str, str]:
        body = re.search(rf"export const {name}[^=]*= \{{(.*?)\n\}};", ts, re.S)
        assert body, name
        return {
            k: v.replace("\\'", "'")
            for k, v in re.findall(r'^\s*(\w+): "(.*)",$', body.group(1), re.M)
        }

    assert table("ACTION_WORDS") == d.ACTION_WORDS
    assert table("GROUNDS_WORDS") == d.GROUNDS_WORDS
