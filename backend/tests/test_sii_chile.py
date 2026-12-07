"""The Chilean SII company lists + Registro de Empresas y Sociedades source
(the Chile RES ticket, 7 Dec 2026).

The index is built here by the real builder
(``scripts/build_sii_chile_index.py``) from files in the published shapes:
the SII's names zip (tab-separated, with its subtype table), the SII's
composition zip (semicolon-separated) and a RES CSV. The zip members carry a
past date, so the statements are dated by the files' cuts, never today.
"""

from __future__ import annotations

import importlib.util
import os
import zipfile
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods import map_sii_chile
from opencheck.config import get_settings
from opencheck.findings import finding_sii_chile
from opencheck.register_hops import hop_for
from opencheck.sources import REGISTRY
from opencheck.sources import sii_chile as cl
from opencheck.sources.chilecompra import rut_check_digit
from opencheck.sources.schemas.sii_chile import SiiChileBundle

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_sii_chile_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_sii_chile_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()


def _rut(body: int) -> tuple[str, str]:
    return str(body), rut_check_digit(body)


SQM = 93007000          # an open corporation the SII records as its own partner
LTDA = 76338588         # a limitada with a corporate partner and natural persons
HOLDING = 96511530      # LTDA's corporate partner, itself on the names list
SOCIEDAD = 77111222     # a commercial general partnership: partners, not shareholders
TERMINATED = 76999888   # a company with a término de giro
RES_ONLY = 77777123     # constituted in the RES, not (yet) on the names list
PERSONAL = 10123456     # a personal-data subtype, never indexed
FOREIGN = 59123456      # a foreign company's Chilean registration
ABSENT = 76000017       # on no list


def _names_zip(tmp: Path) -> Path:
    rows = [
        (SQM, "214", "SOC QUIMICA Y MINERA DE CHILE S A", "01-06-1968", ""),
        (LTDA, "211", "INVERSIONES EJEMPLO LIMITADA", "15-03-2016", ""),
        (HOLDING, "213", "HOLDING EJEMPLO S A", "02-01-1990", ""),
        (SOCIEDAD, "228", "GONZALEZ Y COMPANIA", "10-10-2010", ""),
        (TERMINATED, "211", "CERRADA LIMITADA", "01-01-2012", "31-12-2020"),
        (PERSONAL, "311", "COMUNIDAD PEREZ GOMEZ", "01-01-2001", ""),
        (FOREIGN, "411", "FOREIGN CORP AGENCIA EN CHILE", "01-01-2015", ""),
    ]
    lines = ["\t".join(builder.NAMES_HEADER)]
    for body, subtype, name, start, end in rows:
        lines.append("\t".join([*_rut(body), subtype, name, start, end]))
    lines.append("\t".join(["123", "0", "211", "BAD CHECK DIGIT", "", ""]))
    subtypes = ["\t".join(builder.SUBTYPES_HEADER)] + [
        "211\tSOCIEDADES DE RESPONSABILIDAD LIMITADA\tSOCIEDADES",
        "213\tSOCIEDADES ANONIMAS CERRADAS\tSOCIEDADES",
        "214\tSOCIEDADES ANONIMAS ABIERTAS\tSOCIEDADES",
        "228\tSOCIEDADES COLECTIVAS COMERCIALES\tSOCIEDADES",
        "311\tCOMUNIDADES\tPERSONAS SIN PERSONALIDAD JURIDICA",
        "411\tAGENCIAS DE SOCIEDADES EXTRANJERAS\tEXTRANJERAS",
    ]
    path = tmp / "PUB_NOMBRES_PJ.zip"
    with zipfile.ZipFile(path, "w") as zf:
        for member, text in ((builder.NAMES_MEMBER, lines), (builder.SUBTYPES_MEMBER, subtypes)):
            info = zipfile.ZipInfo(member, date_time=(2026, 8, 3, 0, 0, 0))
            zf.writestr(info, "\r\n".join(text) + "\r\n")
    return path


def _composition_zip(tmp: Path) -> Path:
    def row(company: int, partner: tuple[str, str] | None, natural: str, share: str) -> str:
        p_body, p_dv = partner or ("", "")
        return ";".join([*_rut(company), "SOCIEDADES", "X", p_body, p_dv, natural, share])

    lines = [
        ";".join(builder.COMPOSITION_HEADER),
        row(SQM, _rut(SQM), "", "100"),
        row(LTDA, _rut(HOLDING), "", "60"),
        row(LTDA, None, builder.NATURAL_PERSONS, "40"),
        row(SOCIEDAD, _rut(HOLDING), "", "50"),
        row(SOCIEDAD, _rut(12345678), "", "50"),  # a person's RUT: never kept
        row(PERSONAL, _rut(HOLDING), "", "100"),   # not indexed
    ]
    path = tmp / "composicion_sociedades.zip"
    with zipfile.ZipFile(path, "w") as zf:
        info = zipfile.ZipInfo(builder.COMPOSITION_MEMBER, date_time=(2025, 11, 17, 0, 0, 0))
        zf.writestr(info, "\r\n".join(lines) + "\r\n")
    return path


def _res_csv(tmp: Path) -> Path:
    def row(rid: str, body: int, name: str, form: str, capital: str) -> str:
        body_text, dv = _rut(body)
        return ";".join([
            rid, f"{body_text}-{dv}", name, "10-03-2016", "15-03-2016", "16-03-2016",
            "2016", "3", "SANTIAGO", "METROPOLITANA", form, "CONSTITUCIÓN", capital,
            "PROVIDENCIA", "METROPOLITANA",
        ])

    lines = [
        ";".join(builder.RES_HEADER),
        row("1001", LTDA, "INVERSIONES EJEMPLO LIMITADA", "SRL", "10000000"),
        row("1002", RES_ONLY, "NUEVA SPA", "SpA", "1000000"),
    ]
    path = tmp / "res.csv"
    path.write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")
    return path


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("SII_CHILE_DB_FILE", None)
    else:
        os.environ["SII_CHILE_DB_FILE"] = str(path)
    get_settings.cache_clear()
    cl.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out = tmp_path / "data" / "sii_chile.sqlite"
    out.parent.mkdir()
    stats = builder.build(
        _names_zip(tmp_path), _composition_zip(tmp_path), [_res_csv(tmp_path)], out,
        min_names=0, min_composition=0, min_res=0,
    )
    _point_at(out)
    yield out, stats
    _point_at(None)


def _id(body: int) -> str:
    return "-".join(_rut(body))


async def _fetch(body: int) -> dict[str, Any]:
    return await REGISTRY["sii_chile"].fetch(_id(body))


async def _map(body: int) -> list[dict[str, Any]]:
    with provenance.recording():
        bundle = await _fetch(body)
        return list(map_sii_chile(bundle))


def _relationships(statements: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [s for s in statements if s["recordType"] == "relationship"]


# ---------------------------------------------------------------------------
# Identifier and build
# ---------------------------------------------------------------------------


def test_the_rut_is_normalised_and_checked():
    assert cl.normalise_rut("93.007.000-9") == "93007000-9"
    assert cl.normalise_rut(" 93007000-9 ") == "93007000-9"
    assert cl.display_rut("93007000-9") == "93.007.000-9"
    for bad in ("93007000-1", "", "abc"):
        with pytest.raises(ValueError):
            cl.normalise_rut(bad)


def test_the_build_keeps_no_person(index):
    _, stats = index
    assert stats["names_personal_dropped"] == 1
    assert stats["partner_S"] == 1 and stats["partner_N"] == 1
    assert stats["partner_E"] == 2 and stats["partner_U"] == 1
    assert stats["res_only"] == 1
    assert stats["names_cut"] == "2026-08-03" and stats["composition_cut"] == "2025-11-17"


def test_the_hop_and_the_deriver():
    hop = hop_for(cl.CL_RUT_SCHEME)
    assert hop is not None and hop.source_id == "sii_chile"
    adapter = REGISTRY["sii_chile"]
    keys = {d.derived_key for d in adapter.lookup_derivers}
    assert keys == {"cl_rut"}


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------


async def test_a_listed_company_with_its_partners(index):
    bundle = await _fetch(LTDA)
    SiiChileBundle.model_validate(bundle)
    assert bundle["rut_display"] == cl.display_rut(_id(LTDA))
    assert bundle["on_names_list"] and bundle["res"]["form"] == "SRL"
    kinds = sorted(p["kind"] for p in bundle["partners"])
    assert kinds == ["E", "N"]
    corporate = next(p for p in bundle["partners"] if p["kind"] == "E")
    assert corporate["name"] == "HOLDING EJEMPLO S A" and corporate["share"] == 60


async def test_a_rut_on_no_list_is_a_note_card(index):
    bundle = await _fetch(ABSENT)
    assert bundle["not_found"] and not bundle["is_stub"]
    assert bundle["coverage_note"] == cl.COVERAGE_NOT_IN_INDEX


async def test_a_personal_subtype_is_not_indexed(index):
    bundle = await _fetch(PERSONAL)
    assert bundle.get("not_found")


async def test_no_index_is_a_stub(tmp_path):
    previous = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty")
    _point_at(None)
    try:
        bundle = await _fetch(LTDA)
        assert bundle["is_stub"]
        assert not REGISTRY["sii_chile"].covers_lei("TJ88LXZZW5PWIN93ZC81")
    finally:
        if previous is None:
            os.environ.pop("OPENCHECK_DATA_ROOT", None)
        else:
            os.environ["OPENCHECK_DATA_ROOT"] = previous
        _point_at(None)


def test_the_schema_refuses_a_persons_rut():
    with pytest.raises(Exception):
        SiiChileBundle.model_validate(
            {
                "source_id": "sii_chile", "rut": _id(LTDA), "name": "X", "is_stub": False,
                "partners": [{"seq": 1, "kind": "E", "rut": "12345678-5", "name": "A PERSON"}],
            }
        )


# ---------------------------------------------------------------------------
# Mapping
# ---------------------------------------------------------------------------


async def test_a_limitadas_members_are_shareholders(index):
    statements = await _map(LTDA)
    rels = _relationships(statements)
    corporate = [r for r in rels if "interestedParty" in r["recordDetails"]
                 and isinstance(r["recordDetails"]["interestedParty"], str)]
    assert len(corporate) == 1
    interest = corporate[0]["recordDetails"]["interests"][0]
    assert interest["type"] == "shareholding" and interest["share"] == {"exact": 60}
    assert interest["beneficialOwnershipOrControl"] is False
    unspecified = [r for r in rels if r not in corporate]
    assert len(unspecified) == 1
    assert "Natural persons" in unspecified[0]["recordDetails"]["interestedParty"]["description"]
    # every relationship carries the SII caveat
    for rel in rels:
        assert any(cl.SII_LICENCE_NOTE in a.get("description", "") for a in rel.get("annotations", []))


async def test_partners_are_never_shareholders(index):
    statements = await _map(SOCIEDAD)
    rels = _relationships(statements)
    assert rels
    for rel in rels:
        for interest in rel["recordDetails"]["interests"]:
            assert interest["type"] != "shareholding"


async def test_a_company_as_its_own_partner_is_a_note_not_a_relationship(index):
    statements = await _map(SQM)
    assert not _relationships(statements)
    company = next(s for s in statements if s["recordType"] == "entity")
    notes = " ".join(a.get("description", "") for a in company.get("annotations", []))
    assert "own partner" in notes


async def test_a_termino_de_giro_is_not_a_dissolution(index):
    statements = await _map(TERMINATED)
    company = next(s for s in statements if s["recordType"] == "entity")
    assert "dissolutionDate" not in company["recordDetails"]
    assert "giro" in company["recordDetails"]["entityType"].get("details", "").lower()


async def test_statements_are_dated_by_the_files(index):
    statements = await _map(LTDA)
    company = next(s for s in statements if s["recordType"] == "entity"
                   and s["recordDetails"]["name"] == "INVERSIONES EJEMPLO LIMITADA")
    assert company["statementDate"] == "2026-08-03"
    assert company["recordDetails"]["foundingDate"] == "2016-03-10"
    for rel in _relationships(statements):
        assert rel["statementDate"] == "2025-11-17"


async def test_a_res_only_company_is_mapped_from_the_res(index):
    bundle = await _fetch(RES_ONLY)
    assert not bundle["on_names_list"] and bundle["name"] == "NUEVA SPA"
    statements = await _map(RES_ONLY)
    company = statements[0]
    assert company["recordDetails"]["name"] == "NUEVA SPA"


async def test_a_foreign_registration_asserts_no_jurisdiction(index):
    statements = await _map(FOREIGN)
    company = statements[0]
    assert "jurisdiction" not in company["recordDetails"]


async def test_the_finding(index):
    assert finding_sii_chile(await _fetch(LTDA)) == (
        "Partners recorded by the SII: 1 corporate partner, natural persons, not named; "
        "constituted 10 March 2016 (RES)."
    )  # the legal form falls off the 140-character cap
    assert finding_sii_chile(await _fetch(SQM)).startswith(
        "Recorded by the SII as its own partner, not broken down"
    )
    assert "término de giro filed 31 December 2020" in finding_sii_chile(await _fetch(TERMINATED))
    assert "shareholder" not in (finding_sii_chile(await _fetch(SOCIEDAD)) or "")
