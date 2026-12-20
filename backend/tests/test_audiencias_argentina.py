"""Tests for Argentina's Registro Único de Audiencias de Gestión de Intereses:
the index builder (both systems), the adapter, the mapper, the hit builder
and the finding.

The CSV fixtures have the exact headers the ministry publishes, in
Windows-1252, with the traps the real files have: ``[NULL]`` cells, a natural
person's CUIT in the company column, a CUIT whose check digit is wrong, and
old-system meetings that were referred elsewhere or cancelled.
"""

from __future__ import annotations

import importlib.util
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import degradation
from opencheck.bods import map_audiencias_argentina, validate_shape
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_audiencias_argentina
from opencheck.routers.lookup import _LookupCtx
from opencheck.routers.hit_builders import _bh_audiencias_argentina
from opencheck.sources import REGISTRY, audiencias_argentina as aud

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_audiencias_argentina_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_audiencias_argentina_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

YPF = "30546689979"
TGS = "30657862068"
PERSON = "27127914201"  # a natural person's CUIT, entered as the company
BAD_CHECK = "30546689970"
CUT = "2025-10-20"

NEW_HEADER = (
    "id;fecha;fecha_de_publicacion;sintesis;lugar;lat;lng;motivo;interes_invocado;direccion;"
    "sujeto_obligado_id;sujeto_obligado_nombre;sujeto_obligado_tipo_id;sujeto_obligado_pais;"
    "sujeto_obligado_cargo;sujeto_obligado_dependencia;solicitante_id;solicitante_nombre;"
    "solicitante_tipo_id;solicitante_pais;solicitante_ocupacion;solicitante_presente;"
    "persona_representada_id;persona_representada_tipo_id;persona_representada_nombre;"
    "persona_representada_pais;persona_representada_ocupacion;persona_juridica_representada_nombre;"
    "persona_juridica_representada_pais;persona_juridica_representada_cuit;"
    "grupo_de_personas_representado_nombre;grupo_de_personas_representado_descripcion;"
    "grupo_de_personas_representado_pais;organismo_estatal_representado_nombre;"
    "organismo_estatal_representado_pais;participantes_json"
)
OLD_HEADER = (
    "id;id_audiencia;apellido_sujeto_obligado;nombre_sujeto_obligado;cargo_sujeto_obligado;"
    "dependencia_sujeto_obligado;super_dependencia;fecha_solicitud_audiencia;apellido_solicitante;"
    "nombre_solicitante;cargo_solicitante;tipo_documento_solicitante;numero_documento_solicitante;"
    "interes_invocado;caracter_en_que_participa;apellido_descripcion_representado;nombre_representado;"
    "cargo_representado;domicilio_representado;numero_documento_representadoo;fecha_hora_audiencia;"
    "lugar_audiencia;objeto_audiencia;participante_audiencia;estado_cancelada_audiencia;estado_audiencia;"
    "sintesis_audiencia;created_at;updated_at;es_persona_juridica;derivada_a_apellido;derivada_a_nombre;"
    "derivada_a_cargo"
)


def _new_row(mid: str, day: str, cuit: str, name: str, motivo: str = "Tasas viales.",
             body: str = "Secretaría de Industria y Comercio", post: str = "Secretario") -> str:
    cols = dict.fromkeys(NEW_HEADER.split(";"), "[NULL]")
    cols.update(
        id=mid, fecha=f"{day} 12:00", motivo=motivo, sujeto_obligado_nombre="Pérez, Juan",
        sujeto_obligado_cargo=post, sujeto_obligado_dependencia=body,
        solicitante_nombre="Gómez, Ana", persona_juridica_representada_nombre=name,
        persona_juridica_representada_cuit=cuit, participantes_json="[]",
    )
    return ";".join(cols[k] for k in NEW_HEADER.split(";"))


def _old_row(aid: str, day: str, doc: str, name: str, *, state: str = "Realizada",
             cancelled: str = "", juridica: str = "1") -> str:
    cols = dict.fromkeys(OLD_HEADER.split(";"), "")
    cols.update(
        id=aid, id_audiencia=aid, apellido_sujeto_obligado="Oliveri", nombre_sujeto_obligado="Guillermo",
        cargo_sujeto_obligado="Secretario de Energía", dependencia_sujeto_obligado="Secretaría de Energía",
        super_dependencia="Ministerio de Planificación Federal", apellido_solicitante="Calvo",
        apellido_descripcion_representado=name, numero_documento_representadoo=doc,
        fecha_hora_audiencia=f"{day} 18:00:00.000", objeto_audiencia="Precio del gas en boca de pozo",
        estado_audiencia=state, estado_cancelada_audiencia=cancelled, es_persona_juridica=juridica,
    )
    return ";".join(cols[k] for k in OLD_HEADER.split(";"))


def _files() -> list[tuple[str, bytes]]:
    new = "\r\n".join([
        NEW_HEADER,
        _new_row("54.936", "2025-04-29", "30-54668997-9", "YPF SOCIEDAD ANONIMA", motivo="Registro de Almacenadores",
                 body="Gerencia de Innovación y Normalización", post="Gerente"),
        _new_row("54.937", "2024-11-20", YPF, "YPF SA"),
        _new_row("54.938", "2024-11-21", TGS, "TRANSPORTADORA DE GAS DEL SUR S A"),
        _new_row("54.939", "2024-11-22", PERSON, "UN SEÑOR"),
        _new_row("54.940", "2024-11-23", BAD_CHECK, "YPF TYPO"),
        _new_row("54.941", "2024-11-24", "[NULL]", "[NULL]"),
        # The same meeting twice (a re-published row) counts once.
        _new_row("54.937", "2024-11-20", YPF, "YPF SA"),
    ]) + "\r\n"
    old = "\r\n".join([
        OLD_HEADER,
        _old_row("40,69", "2010-01-03", "30-54668997-9", "YPF S A"),
        _old_row("40,70", "2010-01-04", YPF, "YPF S A", state="Derivada"),
        _old_row("40,71", "2010-01-05", YPF, "YPF S A", cancelled="Cancelación"),
        _old_row("40,72", "2010-01-06", YPF, "YPF S A", juridica="0"),
    ]) + "\r\n"
    return [("2025.csv", new.encode("cp1252")), ("audiencias-2010.csv", old.encode("cp1252"))]


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("AUDIENCIAS_ARGENTINA_DB_FILE", None)
    else:
        os.environ["AUDIENCIAS_ARGENTINA_DB_FILE"] = str(path)
    get_settings.cache_clear()
    aud.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out = tmp_path / "data" / "audiencias_argentina.sqlite"
    stats = builder.build(_files(), out, CUT, minimums=False)
    _point_at(out)
    yield out, stats
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    _point_at(tmp_path / "absent.sqlite")
    yield
    _point_at(None)


async def _fetch(cuit: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["audiencias_argentina"].fetch(cuit, legal_name=legal_name)


# -- the builder -------------------------------------------------------------


def test_builder_keeps_held_meetings_of_legal_persons_only(index):
    out, stats = index
    assert stats == {"files": 2, "meetings": 4, "cuits": 2}
    conn = sqlite3.connect(out)
    cuits = {c for (c,) in conn.execute("SELECT DISTINCT cuit FROM meeting")}
    assert cuits == {YPF, TGS}
    meta = dict(conn.execute("SELECT key, value FROM meta"))
    assert meta["cut"] == CUT and meta["latest_meeting"] == "2025-04-29"
    assert meta["schema_version"] == aud.INDEX_SCHEMA_VERSION


def test_builder_stores_no_person(index):
    out, _ = index
    dump = "\n".join(sqlite3.connect(out).iterdump())
    for name in ("Pérez", "Gómez", "Oliveri", "Guillermo", "Calvo"):
        assert name not in dump


def test_builder_reads_both_systems_in_cp1252(index):
    out, _ = index
    rows = sqlite3.connect(out).execute(
        "SELECT day, body, post, subject FROM meeting WHERE cuit = ? ORDER BY day", (YPF,)
    ).fetchall()
    assert rows[0] == ("2010-01-03", "Ministerio de Planificación Federal", "Secretario de Energía",
                       "Precio del gas en boca de pozo")
    assert rows[-1][1] == "Gerencia de Innovación y Normalización"


def test_builder_refuses_an_unknown_header(tmp_path):
    with pytest.raises(builder.RefusedInput):
        builder.build([("x.csv", b"a;b\n1;2\n")], tmp_path / "x.sqlite", CUT, minimums=False)


def test_builder_refuses_too_little(tmp_path):
    with pytest.raises(builder.RefusedInput):
        builder.build(_files(), tmp_path / "x.sqlite", CUT)
    assert not (tmp_path / "x.sqlite").exists()


def test_subject_is_cut_on_a_word():
    text = aud.clean_text("palabra " * 40, aud.SUBJECT_MAX)
    assert len(text) <= aud.SUBJECT_MAX + 1 and text.endswith("…")
    assert aud.clean_text("[NULL]") == ""


def test_entity_cuit_refuses_people_and_bad_check_digits():
    assert aud.entity_cuit("30-54668997-9") == YPF
    assert aud.entity_cuit(PERSON) is None
    assert aud.entity_cuit(BAD_CHECK) is None
    assert aud.entity_cuit("IGJ:1234") is None


# -- the adapter -------------------------------------------------------------


async def test_fetch_counts_meetings_and_names_no_person(index):
    bundle = await _fetch(YPF, "YPF Sociedad Anonima")
    assert not bundle["is_stub"]
    assert bundle["meetings"] == 3
    assert (bundle["first_day"], bundle["last_day"]) == ("2010-01-03", "2025-04-29")
    assert bundle["name"] == "YPF SOCIEDAD ANONIMA"
    assert bundle["recent"][0]["subject"] == "Registro de Almacenadores"
    assert bundle["cut"] == CUT
    assert "Pérez" not in repr(bundle)


async def test_unknown_cuit_and_non_cuit_keys_are_stubs(index):
    assert (await _fetch("30500001735"))["is_stub"]
    assert (await _fetch("IGJ:1234"))["is_stub"]
    assert (await _fetch(PERSON))["is_stub"]


async def test_no_index_is_a_stub_and_not_announced(no_index):
    adapter = REGISTRY["audiencias_argentina"]
    assert not adapter.covers_lei("5493003N7447U18U5U53")
    assert (await _fetch(YPF))["is_stub"]


async def test_an_unreadable_index_is_degraded(index, monkeypatch):
    def broken(_cuit: str):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(aud, "company_record", broken)
    with degradation.recording() as recorded:
        bundle = await _fetch(YPF)
    assert bundle["is_stub"]
    assert [d.source_id for d in recorded] == ["audiencias_argentina"]
    assert "not a confirmation" in recorded[0].detail


def test_registered_as_context_reached_by_cuit():
    adapter = REGISTRY["audiencias_argentina"]
    assert adapter.lookup_dispatch_keys == ("ar_cuit",)
    info = adapter.info
    assert info.country == "AR" and not info.is_national_register
    assert info.license == "CC-BY-4.0"


# -- mapper, hit, finding ----------------------------------------------------


async def test_mapper_draws_one_entity_with_the_cuit(index):
    stmts = list(map_audiencias_argentina(await _fetch(YPF)))
    validate_shape(stmts)
    assert [s["recordType"] for s in stmts] == ["entity"]
    details = stmts[0]["recordDetails"]
    assert details["identifiers"][0]["id"] == "30-54668997-9"
    assert details["identifiers"][0]["scheme"] == "AR-CUIT"
    assert details["jurisdiction"]["code"] == "AR"
    notes = " ".join(a["description"] for a in stmts[0]["annotations"])
    assert "Represented at 3 meetings" in notes
    assert "counted, not named" in notes


def test_mapper_ignores_stubs():
    assert list(map_audiencias_argentina({"is_stub": True})) == []
    assert list(map_audiencias_argentina({})) == []


async def test_hit_asserts_the_cuit_and_carries_a_finding(index):
    bundle = await _fetch(YPF)
    hit = _bh_audiencias_argentina(bundle, YPF, _LookupCtx(lei="5493003N7447U18U5U53", legal_name="YPF"))
    assert hit.identifiers == {"ar_cuit": YPF}
    assert hit.summary == f"AR-CUIT {YPF} · 3 lobbying meetings"
    assert hit.finding and len(hit.finding) <= MAX_FINDING_CHARS
    assert "2010–2025" in hit.finding


def test_finding_degrades():
    assert finding_audiencias_argentina({}) is None
    assert finding_audiencias_argentina({"is_stub": True}) is None
    assert finding_audiencias_argentina({"meetings": 0}) is None
