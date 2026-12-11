"""The Quebec REQ wiring (1 Dec 2026) — the Registre des entreprises du
Québec, read from an index of the register's open data.

Every index here is built by the **real builder**
(``scripts/build_req_quebec_index.py``) from comma-separated files in the
open data's exact shape (BOM, quoted addresses, ISO dates, columns the
builder does not read) and read back through the **real adapter**.
Stephen's decisions on the Notion ticket are pinned by name.
"""

from __future__ import annotations

import csv
import importlib.util
import io
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods.mapper import _GLEIF_RA_TO_ORG_ID, map_req_quebec
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_req_quebec
from opencheck.register_hops import _NO_COUNTRY_ALIAS
from opencheck.routers.lookup import _LookupCtx
from opencheck.sources import REGISTRY, req_quebec
from opencheck.sources.req_quebec import (
    REQ_RA_CODE,
    name_check,
    normalise_neq,
    regime_jurisdiction,
    search_text,
    status_class,
)

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_req_quebec_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_req_quebec_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

CUT = "2026-11-29"
COUCHE = "1140710543"   # a business corporation, amalgamated, Quebec Act
FEDERAL = "1142478016"  # a CBCA company registered in Quebec
STRUCK = "1140030355"   # struck off by the Registraire
SOLE = "2260000001"     # a sole proprietorship: no name may be kept
PARTNER = "1140000069"  # the result of an amalgamation
ABSENT = "1199999999"

ENTERPRISE_HEADER = (
    "NEQ,IND_FAIL,DAT_IMMAT,COD_REGIM_JURI,COD_INTVAL_EMPLO_QUE,DAT_CESS_PREVU,"
    "COD_STAT_IMMAT,COD_FORME_JURI,DAT_STAT_IMMAT,COD_REGIM_JURI_CONSTI,DAT_DEPO_DECLR,"
    "AN_DECL,AN_PROD,DAT_LIMIT_PROD,AN_PROD_PRE,DAT_LIMIT_PROD_PRE,DAT_MAJ_INDEX_NOM,"
    "COD_ACT_ECON_CAE,NO_ACT_ECON_ASSUJ,DESC_ACT_ECON_ASSUJ,COD_ACT_ECON_CAE2,"
    "NO_ACT_ECON_ASSUJ2,DESC_ACT_ECON_ASSUJ2,NOM_LOCLT_CONSTI,DAT_CONSTI,"
    "IND_CONVEN_UNMN_ACTNR,IND_RET_TOUT_POUVR,IND_LIMIT_RESP,DAT_DEB_RESP,DAT_FIN_RESP,"
    "OBJET_SOC,NO_MTR_VOLONT,ADR_DOMCL_ADR_DISP,ADR_DOMCL_LIGN1_ADR,ADR_DOMCL_LIGN2_ADR,"
    "ADR_DOMCL_LIGN3_ADR,ADR_DOMCL_LIGN4_ADR"
).split(",")


def _enterprise(neq, *, form="CIE", status="IM", status_on="1994-07-04", regime="024",
                registered="1994-07-04", constituted="1988-05-01", place="QUÉBEC",
                bankrupt="N", usa="N", withdrawn="", address=("4204 boul. Industriel",
                "Laval (Québec)", "", "H7L0E3")) -> list[str]:
    row = dict.fromkeys(ENTERPRISE_HEADER, "")
    row.update({
        "NEQ": neq, "IND_FAIL": bankrupt, "DAT_IMMAT": registered, "COD_REGIM_JURI": regime,
        "COD_INTVAL_EMPLO_QUE": "G", "COD_STAT_IMMAT": status, "COD_FORME_JURI": form,
        "DAT_STAT_IMMAT": status_on, "COD_REGIM_JURI_CONSTI": "400", "AN_DECL": "2026",
        "COD_ACT_ECON_CAE": "7215", "NOM_LOCLT_CONSTI": place, "DAT_CONSTI": constituted,
        "IND_CONVEN_UNMN_ACTNR": usa, "IND_RET_TOUT_POUVR": withdrawn,
        "OBJET_SOC": "objet social libre", "ADR_DOMCL_ADR_DISP": "N",
        "ADR_DOMCL_LIGN1_ADR": address[0], "ADR_DOMCL_LIGN2_ADR": address[1],
        "ADR_DOMCL_LIGN3_ADR": address[2], "ADR_DOMCL_LIGN4_ADR": address[3],
    })
    return [row[c] for c in ENTERPRISE_HEADER]


def _files() -> dict[str, tuple[list[str], list[list[str]]]]:
    return {
        "Entreprise.csv": (ENTERPRISE_HEADER, [
            _enterprise(COUCHE, usa="O", withdrawn="O"),
            _enterprise(FEDERAL, regime="104", registered="1995-02-10", constituted="1981-09-29",
                        place="", address=("1350 René-Lévesque Ouest", "Montréal (Québec)",
                                           "", "H3G1T4")),
            _enterprise(STRUCK, status="RO", status_on="1997-07-17", bankrupt="O",
                        registered="1994-01-18", constituted="1994-01-05"),
            _enterprise(SOLE, form="IND", registered="2015-03-02", constituted="",
                        address=("12 rue des Érables", "Gatineau (Québec)", "", "J8T1A1")),
            _enterprise(PARTNER, registered="1994-01-01", constituted="1994-01-01"),
        ]),
        "Nom.csv": (
            ["NEQ", "NOM_ASSUJ", "NOM_ASSUJ_LANG_ETRNG", "STAT_NOM", "TYP_NOM_ASSUJ",
             "DAT_INIT_NOM_ASSUJ", "DAT_FIN_NOM_ASSUJ"],
            [
                [COUCHE, "ALIMENTATION COUCHE-TARD INC.", "", "V", "N", "1995-01-27", ""],
                [COUCHE, "DÉPAN-ESCOMPTE COUCHE-TARD", "", "A", "A", "1994-11-07", "1994-12-20"],
                [COUCHE, "COUCHE-TARD", "", "V", "A", "1995-01-27", ""],
                [COUCHE, "MAC'S CONVENIENCE STORES", "", "R", "A", "2026-01-01", ""],
                [FEDERAL, "CGI INC.", "CGI INC.", "V", "N", "2019-02-01", ""],
                [FEDERAL, "GROUPE CGI INC.", "CGI GROUP INC.", "A", "N", "1995-02-10",
                 "2019-02-01"],
                [STRUCK, "9000-0019 QUÉBEC INC.", "", "V", "M", "1994-01-06", ""],
                [SOLE, "PEINTURE JEAN TREMBLAY", "", "V", "A", "2015-03-02", ""],
                [PARTNER, "SOCIÉTÉ DE CONSERVATION DU QUÉBEC", "", "V", "N", "1994-01-01", ""],
            ],
        ),
        "FusionScissions.csv": (
            ["NEQ", "NEQ_ASSUJ_REL", "DENOMN_SOC", "COD_RELA_ASSUJ", "DAT_EFCTVT", "IND_DISP",
             "LIGN1_ADR", "LIGN2_ADR", "LIGN3_ADR", "LIGN4_ADR"],
            [
                [PARTNER, "", "SOCIÉTÉ DE CONSERVATION DU NORD-OUEST", "FO", "1994-01-01", "N",
                 "", "", "", ""],
                [PARTNER, COUCHE, "ALIMENTATION COUCHE-TARD INC.", "FO", "1994-01-01", "N",
                 "1 rue X", "", "", ""],
            ],
        ),
        "ContinuationsTransformations.csv": (
            ["NEQ", "COD_TYP_CHANG", "COD_REGIM_JURI", "AUTR_REGIM_JURI", "NOM_LOCLT",
             "DAT_EFCTVT"],
            [[COUCHE, "CONTN", "024", "", "Québec", "2012-06-12"]],
        ),
        "DomaineValeur.csv": (
            ["TYP_DOM_VAL", "COD_DOM_VAL", "VAL_DOM_FRAN"],
            [
                ["REGIM_JURI", "024", "QUÉBEC : Loi sur les sociétés par actions (RLRQ, C. S-31.1)"],
                ["REGIM_JURI", "104", "CANADA: Loi canadienne sur les sociétés par actions, "
                 "L.R.C. (1985), c. C-44"],
                ["REGIM_JURI", "400", "QUÉBEC : Loi sur les compagnies partie 1A, RLRQ, C. C-38"],
                ["ACT_ECON", "7215", "Magasins d'alimentation"],
                ["INTVAL_EMPLO_QUE", "G", "De 5 000 à 9 999"],
            ],
        ),
    }


def _write(folder: Path, files=None) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for filename, (header, rows) in (files or _files()).items():
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\r\n")
        writer.writerow(header)
        writer.writerows(rows)
        (folder / filename).write_bytes(("﻿" + buf.getvalue()).encode("utf-8"))
    return folder


def _build(tmp_path: Path, files=None) -> tuple[Path, dict]:
    src = _write(tmp_path / "src", files)
    out = tmp_path / "data" / "req_quebec.sqlite"
    out.parent.mkdir(exist_ok=True)
    return out, builder.build(src, out, cut=CUT, min_companies=1, min_names=1, min_vocab=1)


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("REQ_QUEBEC_DB_FILE", None)
    else:
        os.environ["REQ_QUEBEC_DB_FILE"] = str(path)
    get_settings.cache_clear()
    req_quebec.reset_connection()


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


async def _fetch(neq: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["req_quebec"].fetch(neq, legal_name=legal_name)


def _entity(bundle) -> dict:
    with provenance.recording():
        statements = list(map_req_quebec(bundle))
    assert len(statements) == 1 and statements[0]["recordType"] == "entity"
    return statements[0]


def _notes(stmt) -> list[str]:
    return [a.get("description", "") for a in stmt.get("annotations") or []]


# ---------------------------------------------------------------------------
# The number, the regime and the name gate
# ---------------------------------------------------------------------------


def test_the_neq():
    assert normalise_neq(" 1140710543 ") == COUCHE
    assert normalise_neq("114 071 0543") == COUCHE
    for bad in ("114071054", "11407105430", "ABC", ""):
        with pytest.raises(ValueError):
            normalise_neq(bad)


@pytest.mark.parametrize(
    ("words", "want"),
    [
        ("QUÉBEC : Loi sur les sociétés par actions (RLRQ, C. S-31.1)", "CA-QC"),
        ("CANADA: Loi canadienne sur les sociétés par actions", "CA"),
        ("Autre loi canadienne", "CA"),
        ("Autre loi étrangère", None),
        ("", None),
    ],
)
def test_the_regime_names_the_jurisdiction(words, want):
    got = regime_jurisdiction(words)
    assert (got[1] if got else None) == want


@pytest.mark.parametrize(
    ("gleif", "held", "want"),
    [
        ("ALIMENTATION COUCHE-TARD INC.", ["ALIMENTATION COUCHE-TARD INC."], "agrees"),
        ("Alimentation Couche-Tard Inc", ["ALIMENTATION COUCHE-TARD INC."], "agrees"),
        ("DELIFLAIR INCORPORATED", ["DELIFLAIR INC."], "agrees"),
        # The other-language version and a former name both count.
        ("CGI GROUP INC.", ["CGI INC.", "CGI GROUP INC."], "agrees"),
        ("", ["ANYTHING INC."], "agrees"),
        ("PHARMALMA INC.", ["Gestion Pharma Collard inc."], "differs"),
    ],
)
def test_the_name_gate(gleif, held, want):
    names = [{"name": n, "status": "V" if i == 0 else "A"} for i, n in enumerate(held)]
    assert name_check(gleif, {"names": names}) == want


def test_a_strike_off_is_never_terminal():
    # A strike-off can be revoked (REQ form RE-700), and a federal company
    # struck off in Quebec only stopped being registered there.
    assert status_class({"status": "IM"}) == "live"
    for code in ("RO", "RX", "RD", "NI", "AI", ""):
        assert status_class({"status": code}) == "unknown"


def test_the_scheme_is_value_schemed_and_never_a_country_alias():
    # Decision 4: CA-QC, never CA's REG- alias, not in RA_BY_COUNTRY.
    from opencheck.ra_codes import RA_BY_COUNTRY

    assert _GLEIF_RA_TO_ORG_ID[REQ_RA_CODE][0] == "CA-QC"
    assert "CA-QC" in _NO_COUNTRY_ALIAS
    assert REQ_RA_CODE not in RA_BY_COUNTRY.values()


# ---------------------------------------------------------------------------
# The builder (decision 5: the whole register)
# ---------------------------------------------------------------------------


def test_the_builder_reads_the_open_data_shape(index):
    _out, stats = index
    assert stats["companies"] == 5 and stats["sole_proprietorships"] == 1
    assert stats["related"] == 2 and stats["changes"] == 1 and stats["malformed"] == 0
    meta = req_quebec.read_meta()
    assert meta["cut"] == CUT and meta["schema_version"] == req_quebec.INDEX_SCHEMA_VERSION
    record = req_quebec.company_record(COUCHE)
    assert record["constituted_on"] == "1988-05-01"
    assert record["shareholder_agreement"] == 1 and record["board_powers_withdrawn"] == 1
    assert record["address"] == "4204 boul. Industriel, Laval (Québec), H7L0E3"
    # A reserved name (R) is not a name the company bears.
    assert "MAC'S CONVENIENCE STORES" not in req_quebec.register_names(record)


def test_no_sole_proprietor_name_or_address_is_kept(index):
    # Decision 3: a sole proprietor's trade names carry the person's own name.
    out, stats = index
    assert stats["names_skipped_sole_proprietorship"] == 1
    record = req_quebec.company_record(SOLE)
    assert record["names"] == [] and record["address"] is None
    import sqlite3

    con = sqlite3.connect(out)
    assert not con.execute("SELECT 1 FROM name WHERE neq = ?", (SOLE,)).fetchall()
    assert not con.execute(
        "SELECT rowid FROM name_fts WHERE name_fts MATCH '\"tremblay\"'"
    ).fetchall()
    assert b"TREMBLAY" not in out.read_bytes()


def test_the_builder_refuses_a_short_or_changed_file(tmp_path):
    src = _write(tmp_path / "src")
    with pytest.raises(builder.RefusedInput):
        builder.build(src, tmp_path / "x.sqlite", cut=CUT)
    files = _files()
    header, rows = files["Nom.csv"]
    files["Nom.csv"] = (["NEQ", "NOM"], [r[:2] for r in rows])
    src = _write(tmp_path / "changed", files)
    with pytest.raises(builder.RefusedInput):
        builder.build(src, tmp_path / "y.sqlite", cut=CUT, min_companies=1, min_names=1,
                      min_vocab=1)
    assert not (tmp_path / "x.sqlite").exists() and not (tmp_path / "y.sqlite").exists()


def test_a_file_holding_two_extracts_is_read_from_the_last(tmp_path):
    """The REQ's 9 Dec 2026 zip held every CSV as an older extract and the
    current one joined end to end, each with its header. The builder reads
    the last section only: no repeated NEQ, no doubled name."""
    once, once_stats = _build(tmp_path / "once")
    files = _files()
    doubled = {}
    for filename, (header, rows) in files.items():
        stale = [list(r) for r in rows]
        if filename == "Entreprise.csv":
            stale[0][header.index("COD_STAT_IMMAT")] = "RX"  # the stale copy differs
        doubled[filename] = (header, stale + [header] + [list(r) for r in rows])
    twice, stats = _build(tmp_path / "twice", doubled)
    assert stats["duplicate"] == 0 and stats["malformed"] == 0
    assert stats["superseded_rows"] > 0
    for key in ("companies", "names", "related", "changes", "vocab"):
        assert stats[key] == once_stats[key], key
    tables = ("company", "name", "related", "change", "vocab")
    a, b = sqlite3.connect(once), sqlite3.connect(twice)
    for table in tables:
        assert sorted(map(repr, a.execute(f"SELECT * FROM {table}"))) == sorted(
            map(repr, b.execute(f"SELECT * FROM {table}"))
        ), table


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


async def test_an_enterprise_is_read_from_the_index(index):
    bundle = await _fetch(COUCHE, "ALIMENTATION COUCHE-TARD INC.")
    assert not bundle["is_stub"] and bundle["name"] == "ALIMENTATION COUCHE-TARD INC."
    assert bundle["status_class"] == "live" and bundle["cut"] == CUT
    assert bundle["regime_words"].startswith("QUÉBEC")
    assert [r["direction"] for r in bundle["related"]] == ["result"]
    assert bundle["changes"][0]["kind"] == "CONTN"


async def test_a_number_not_in_the_index_is_a_note_card(index):
    bundle = await _fetch(ABSENT, "Somebody Inc.")
    assert bundle["not_found"] and not bundle["is_stub"]
    assert bundle["coverage_note"] == req_quebec.COVERAGE_NOT_IN_INDEX


async def test_a_name_that_disagrees_is_a_note_card(index):
    bundle = await _fetch(COUCHE, "Completely Different Holdings Ltd")
    assert bundle["name_mismatch"]
    assert bundle["registered_name"] == "ALIMENTATION COUCHE-TARD INC."
    with provenance.recording():
        assert list(map_req_quebec(bundle)) == []


async def test_a_sole_proprietorship_takes_gleifs_name(index):
    bundle = await _fetch(SOLE, "Jean Tremblay")
    assert bundle["name_withheld"] and bundle["name"] == "Jean Tremblay"
    stmt = _entity(bundle)
    assert stmt["recordDetails"]["name"] == "Jean Tremblay"
    assert any(a["motivation"] == "transformation"
               and a["statementPointerTarget"] == "/recordDetails/name"
               for a in stmt["annotations"])


async def test_no_index_means_not_covered(no_index):
    assert not REGISTRY["req_quebec"].covers_lei("549300OSW32RVX8CCZ87")
    bundle = await _fetch(COUCHE, "ALIMENTATION COUCHE-TARD INC.")
    assert bundle["is_stub"]


async def test_search_finds_current_names_only(index):
    from opencheck.sources.base import SearchKind

    adapter = REGISTRY["req_quebec"]
    hits = await adapter.search("couche-tard", SearchKind.ENTITY)
    assert [h.hit_id for h in hits] == [COUCHE]
    assert hits[0].identifiers == {"ca_qc_neq": COUCHE}
    assert await adapter.search("Tremblay", SearchKind.ENTITY) == []
    # A former name is not searched; the NEQ is.
    assert await adapter.search("groupe cgi", SearchKind.ENTITY) == []
    assert [h.hit_id for h in await adapter.search(FEDERAL, SearchKind.ENTITY)] == [FEDERAL]
    assert search_text("Société Générale") == "societe generale"


# ---------------------------------------------------------------------------
# The mapper and the finding (decisions 1, 2 and 6)
# ---------------------------------------------------------------------------


async def test_the_statement(index):
    stmt = _entity(await _fetch(FEDERAL, "CGI INC."))
    rd = stmt["recordDetails"]
    assert rd["identifiers"] == [{"id": FEDERAL, "scheme": "CA-QC",
                                  "schemeName": req_quebec.REQ_SCHEME_NAME}]
    assert rd["jurisdiction"]["code"] == "CA"
    assert rd["foundingDate"] == "1981-09-29"
    assert "GROUPE CGI INC." in rd["alternateNames"] and "CGI GROUP INC." in rd["alternateNames"]
    # Decision 1: every statement says it is the open data, which may lag.
    assert any("may lag the official register" in n and "29 November 2026" in n
               for n in _notes(stmt))


async def test_a_strike_off_is_said_and_never_dissolved(index):
    stmt = _entity(await _fetch(STRUCK, "9000-0019 QUÉBEC INC."))
    assert "dissolutionDate" not in stmt["recordDetails"]
    notes = " ".join(_notes(stmt))
    assert "Struck off by the Registraire" in notes and "can be revoked" in notes
    assert "bankrupt" in notes


async def test_merger_partners_are_named_never_related(index):
    # Decision 6: the ClimateTRACE successor rule.
    with provenance.recording():
        statements = list(map_req_quebec(await _fetch(PARTNER, "")))
    assert [s["recordType"] for s in statements] == ["entity"]
    notes = " ".join(_notes(statements[0]))
    assert "SOCIÉTÉ DE CONSERVATION DU NORD-OUEST" in notes
    assert f"NEQ {COUCHE}" in notes
    couche = _entity(await _fetch(COUCHE, "ALIMENTATION COUCHE-TARD INC."))
    assert "unanimous shareholder agreement that withdraws all the board" in " ".join(
        _notes(couche)
    )
    assert "Continuation" in " ".join(_notes(couche))


@pytest.mark.parametrize("neq,name", [(COUCHE, "ALIMENTATION COUCHE-TARD INC."),
                                      (STRUCK, ""), (SOLE, "Jean Tremblay"), (ABSENT, "X")])
async def test_the_finding_never_says_no_owners(index, neq, name):
    sentence = finding_req_quebec(await _fetch(neq, name))
    assert sentence and len(sentence) <= MAX_FINDING_CHARS
    lowered = sentence.lower()
    for words in ("no owner", "no shareholder", "no director", "none on file", "dissolved",
                  "beneficial"):
        assert words not in lowered


async def test_the_hit_builder(index):
    from opencheck.routers.hit_builders import _bh_req_quebec

    ctx = _LookupCtx(lei="549300OSW32RVX8CCZ87", legal_name="ALIMENTATION COUCHE-TARD INC.")
    hit = _bh_req_quebec(await _fetch(COUCHE, ctx.legal_name), COUCHE, ctx)
    assert hit.identifiers == {"ca_qc_neq": COUCHE}
    note = _bh_req_quebec(await _fetch(ABSENT, ctx.legal_name), ABSENT, ctx)
    assert note.identifiers == {} and "not in the open data" in note.summary
