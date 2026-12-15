"""SEAO (Québec public contracts).

The fixture releases are shaped from the OCP Data Registry's compiled
releases of publication 79 (retrieved 3 Dec 2026): suppliers as parties whose
``id`` is a bid id (``FO-…``) with the NEQ under ``details.NEQ`` or
``details.neq``; the buyer as ``OP-…`` with ``details.municipal`` /
``Municipal``; the notice link in ``tender.documents[].url`` on the old
``www.seao.ca`` host or the current one; contract amendments with a date and
a reason and no amount. They are run through the real builder, so the index
the adapter reads is one ``build_index`` actually wrote.
"""

from __future__ import annotations

import gzip
import json
import os
import sqlite3
from pathlib import Path

import pytest

from opencheck.bods import map_seao_quebec
from opencheck.config import get_settings
from opencheck.findings import finding_seao_quebec
from opencheck.routers.hit_builders import _LookupCtx
from opencheck.routers.lookup import _build_derived, _build_result_hit, _dispatch
from opencheck.sources import REGISTRY, seao_quebec
from opencheck.sources.seao_quebec import (
    IndexBuildError,
    build_index,
    candidate_neq,
    iter_releases,
    method_code,
    normalise_neq,
    sole_proprietorships_from_req,
)

HQ = "8811141181"  # Hydro-Québec
CIMA = "3340563140"  # CIMA+ S.E.N.C.
OTHER = "1143917384"
SOLE = "2260012345"  # a sole proprietorship: the REQ form IND
OLD_ITEM = "0dac38f0-6417-4701-a857-ece8aa9f8e98"
NEW_ITEM = "cac417b8-9804-4826-a416-dcc90af4d25e"


# ---------------------------------------------------------------------------
# The NEQ and the method
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (HQ, HQ),
        ("11 6049 8701", "1160498701"),
        (" 1144610350", "1144610350"),
        ("0", None),
        ("0000000NA", None),
        ("0000000000", None),
        ("116661047", None),  # nine digits
        (None, None),
    ],
)
def test_normalise_neq(raw, expected) -> None:
    assert normalise_neq(raw) == expected


def test_candidate_neq_only_from_the_req() -> None:
    assert candidate_neq("RA000081", HQ) == HQ
    # A federal company's Corporations Canada number is not a NEQ.
    assert candidate_neq("RA000072", "7286139") is None
    assert candidate_neq("RA000072", HQ) is None


@pytest.mark.parametrize(
    ("details", "code"),
    [
        ("Contrat de gré à gré", "G"),
        ("Avis d’appel d’offres", "O"),
        ("Avis d'appel d'offres", "O"),
        ("Avis d’appel d’offres régionalisé", "O"),
        ("Contrat à la suite d'un appel d’offres sur invitation", "I"),
        ("Contrat suite à un achat mandaté ou à un regroupement d'organismes", "M"),
        ("Contrat relatif aux infrastructures de transport", "T"),
        ("Contrat conclu - Appel d’offres public non publié au SEAO", "N"),
        ("Avis de demande de prix auprès des entreprises qualifiées", "Q"),
        (None, ""),
    ],
)
def test_method_code(details, code) -> None:
    assert method_code(details) == code


# ---------------------------------------------------------------------------
# Index fixture
# ---------------------------------------------------------------------------


def _supplier(pid: str, name: str, neq: str | None, *, key: str = "neq", role: str = "supplier") -> dict:
    party: dict = {
        "id": pid,
        "name": name,
        "roles": [role],
        # An address the index must never keep.
        "address": {"streetAddress": "750 boul Pierre-Roux est", "locality": "Victoriaville"},
    }
    if neq is not None:
        party["details"] = {key: neq}
    return party


def _release(
    n: int,
    awards: list[dict],
    suppliers: list[dict],
    *,
    buyer: str = "Ville de Laval",
    buyer_id: str = "OP-1",
    municipal: str = "1",
    method: str = "Contrat de gré à gré",
    item: str = NEW_ITEM,
    old_host: bool = False,
    contracts: list[dict] | None = None,
) -> dict:
    url = (
        f"https://www.seao.ca/OpportunityPublication/avisconsultes.aspx?ItemId={item}"
        if old_host
        else f"https://seao.gouv.qc.ca/avis-resultat-recherche/consulter?ItemId={item}"
    )
    return {
        "id": f"ocds-ec9k95-{n}-2026",
        "ocid": f"ocds-ec9k95-{n}",
        "date": "2026-01-01T00:00:00Z",
        "buyer": {"id": buyer_id, "name": buyer},
        "parties": [
            {"id": buyer_id, "name": buyer, "roles": ["buyer"], "details": {"Municipal": municipal},
             "contactPoint": {"email": "achats@example.qc.ca"}},
            *suppliers,
        ],
        "tender": {
            "title": f"Contrat {n}",
            "procurementMethodDetails": method,
            "mainProcurementCategory": "works",
            "documents": [{"id": "1", "url": url}],
        },
        "awards": awards,
        "contracts": contracts or [],
    }


def _award(aid: str, suppliers: list[str], *, date: str, value: float | None, status: str = "active") -> dict:
    award: dict = {
        "id": aid,
        "date": date,
        "status": status,
        "suppliers": [{"id": s, "name": "x"} for s in suppliers],
    }
    if value is not None:
        award["value"] = {"amount": value, "currency": "CAD"}
    return award


RELEASES = [
    _release(1, [_award("11", ["FO-1"], date="2016-09-21T00:00:00Z", value=1455272.31)],
             [_supplier("FO-1", "HYDRO-QUÉBEC", HQ, key="NEQ"), _supplier("FO-9", "LOSER INC.", OTHER, role="tenderer")],
             buyer="Ville de Gatineau.", municipal="1", method="Avis d'appel d'offres",
             item=OLD_ITEM, old_host=True),
    _release(2, [_award("21", ["FO-2"], date="2026-11-09T00:00:00-05:00", value=85679)],
             [_supplier("FO-2", "Hydro-Québec", HQ)],
             contracts=[{"id": "c1", "awardID": "21", "amendments": [
                 {"id": "a1", "date": "2026-11-20", "rationale": "Conditions imprévisibles"},
                 {"id": "a2", "date": "2026-11-28", "rationale": "Ajout"},
             ]}]),
    # The same buyer under another portal id and spelling: one buyer.
    _release(3, [_award("31", ["FO-3", "FO-4"], date="2025-05-01T00:00:00Z", value=1000)],
             [_supplier("FO-3", "Hydro-Québec", HQ), _supplier("FO-4", "CIMA+", CIMA)],
             buyer="VILLE DE LAVAL.", buyer_id="OP-77"),
    # A cancelled award, an award with no value, and a sole proprietor.
    _release(4, [
        _award("41", ["FO-5"], date="2024-01-01T00:00:00Z", value=999999, status="cancelled"),
        _award("42", ["FO-5"], date="2024-02-01T00:00:00Z", value=None),
        _award("43", ["FO-6"], date="2024-03-01T00:00:00Z", value=5000),
        _award("44", ["FO-7"], date="2024-03-01T00:00:00Z", value=5000),
    ], [
        _supplier("FO-5", "Hydro-Québec", HQ),
        _supplier("FO-6", "Tremblay, Jean", SOLE),
        _supplier("FO-7", "A Foreign Supplier Ltd", None),
    ], buyer="Ministère des Transports", municipal="0", method="Contrat suite à un appel d'offres sur invitation"),
]


def _req_index(path: Path) -> Path:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE company (neq TEXT PRIMARY KEY, form TEXT)")
    conn.executemany("INSERT INTO company VALUES (?,?)", [(SOLE, "IND"), (HQ, "AUG"), (CIMA, "SENC")])
    conn.commit()
    conn.close()
    return path


@pytest.fixture()
def built(tmp_path: Path):
    src = tmp_path / "full.jsonl.gz"
    with gzip.open(src, "wt", encoding="utf-8") as fh:
        for r in RELEASES:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    out = tmp_path / "data" / "seao_quebec.sqlite"
    is_sole = sole_proprietorships_from_req(_req_index(tmp_path / "req.sqlite"))
    meta = build_index(
        iter_releases(src), out, is_sole_proprietorship=is_sole,
        source_meta={"source_last_modified": "Wed, 03 Dec 2026 04:00:00 GMT"},
    )
    os.environ["SEAO_QUEBEC_DB_FILE"] = str(out)
    get_settings.cache_clear()
    seao_quebec.reset_connection()
    yield out, meta
    os.environ.pop("SEAO_QUEBEC_DB_FILE", None)
    get_settings.cache_clear()
    seao_quebec.reset_connection()


@pytest.fixture()
def no_index(tmp_path: Path):
    os.environ.pop("SEAO_QUEBEC_DB_FILE", None)
    previous_root = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty-data-root")
    get_settings.cache_clear()
    seao_quebec.reset_connection()
    yield
    if previous_root is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous_root
    get_settings.cache_clear()
    seao_quebec.reset_connection()


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


def test_builder_counts(built) -> None:
    path, meta = built
    assert meta["releases"] == "4"
    assert meta["awards"] == "7"
    assert meta["awards_cancelled"] == "1"
    assert meta["supplier_refs_sole_proprietor"] == "1"
    assert meta["awards_without_neq"] == "2"  # the sole proprietor's and the foreign one
    assert meta["awards_shared"] == "1"
    assert meta["awards_without_value"] == "1"
    assert meta["awards_amended"] == "1"
    assert meta["data_to"] == "2026-11-09"
    conn = sqlite3.connect(path)
    # The losing bidder (a tenderer) and the sole proprietor are not suppliers.
    assert {r[0] for r in conn.execute("SELECT neq FROM supplier")} == {int(HQ), int(CIMA)}


def test_builder_stores_no_supplier_name_address_or_contact(built) -> None:
    path, _ = built
    dump = "\n".join(sqlite3.connect(path).iterdump())
    for text in ("HYDRO-QUÉBEC", "Hydro-Québec", "Tremblay", SOLE, "LOSER", "Foreign Supplier",
                 "Pierre-Roux", "achats@example.qc.ca"):
        assert text not in dump


def test_builder_refuses_without_the_req_index(tmp_path: Path) -> None:
    with pytest.raises(IndexBuildError):
        sole_proprietorships_from_req(tmp_path / "missing.sqlite")


def test_supplier_totals(built) -> None:
    path, _ = built
    row = sqlite3.connect(path).execute(
        "SELECT awards, value_cad, buyers, no_value, direct, amended, first_date, last_date"
        " FROM supplier WHERE neq = ?", (int(HQ),),
    ).fetchone()
    # Four live awards (the cancelled one is left out); one has no value.
    assert row == (4, 1455272 + 85679 + 1000, 3, 1, 2, 1, "2016-09-21", "2026-11-09")


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


async def test_fetch_by_identifiers(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch_by_identifiers(
        "6THEVG93PYJH84S4D167", HQ, "RA000081", legal_name="HYDRO-QUÉBEC"
    )
    assert bundle["neq"] == HQ and bundle["supplier"]["awards"] == 4
    awards = bundle["awards"]
    assert [a["awarded"] for a in awards] == ["2026-11-09", "2025-05-01", "2024-02-01", "2016-09-21"]
    latest = awards[0]
    assert latest["method"] == "Direct award (gré à gré)"
    assert latest["amendments"] == 2
    assert latest["buyer"] == "Ville de Laval" and latest["buyer_kind"] == "Municipal"
    assert latest["url"].endswith(NEW_ITEM)
    assert awards[1]["other_suppliers"] == 1
    assert awards[2]["value_cad"] is None
    assert awards[2]["method"] == "Call for tenders by invitation"
    assert awards[2]["buyer_kind"] == "Provincial"
    # The old host no longer answers: the ItemId opens on the current one.
    oldest = awards[3]
    assert oldest["url"] == (
        f"https://seao.gouv.qc.ca/avis-resultat-recherche/consulter?ItemId={OLD_ITEM}"
    )
    assert oldest["buyer"] == "Ville de Gatineau"
    assert oldest["category"] == "Works"
    # One buyer across portal ids and spellings.
    laval = [b for b in bundle["buyers"] if b["name"] == "Ville de Laval"]
    assert len(laval) == 1 and laval[0]["awards"] == 2
    assert bundle["link"].startswith("https://www.donneesquebec.ca/")


async def test_a_sole_proprietorship_has_no_record(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(SOLE)
    assert bundle["not_found"] is True and bundle["supplier"] is None


async def test_fetch_without_an_index_is_a_stub(no_index) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(HQ)
    assert bundle["is_stub"] is True


async def test_search_is_empty(built) -> None:
    from opencheck.sources.base import SearchKind

    assert await REGISTRY["seao_quebec"].search("Hydro", SearchKind.ENTITY) == []


def test_not_a_register_adapter() -> None:
    adapter = REGISTRY["seao_quebec"]
    assert adapter.lookup_derivers == ()
    assert adapter.info.is_national_register is False
    assert adapter.info.license == "CC-BY-4.0"
    assert "not endorsed" in adapter.info.attribution


# ---------------------------------------------------------------------------
# Finding, hit and BODS
# ---------------------------------------------------------------------------


async def test_finding(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(HQ)
    assert finding_seao_quebec(bundle) == (
        "Québec public contracts 2016–2026: 4 awards, published values totalling "
        "CAD 1,541,951, from 3 public bodies."
    )


async def test_result_hit_asserts_no_identifier(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(HQ, legal_name="HYDRO-QUÉBEC")
    hit = _build_result_hit("seao_quebec", bundle, _LookupCtx(lei="X", legal_name="Hydro"))
    assert hit is not None
    assert hit.identifiers == {}
    assert hit.name == "HYDRO-QUÉBEC"
    assert hit.summary == f"4 Québec public contract awards · 2016–2026 · NEQ {HQ}"


async def test_no_card_for_a_company_with_no_awards(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(OTHER)
    assert _build_result_hit("seao_quebec", bundle, _LookupCtx(lei="X")) is None


async def test_mapper_emits_one_entity_with_the_neq(built) -> None:
    bundle = await REGISTRY["seao_quebec"].fetch(HQ, legal_name="HYDRO-QUÉBEC")
    statements = list(map_seao_quebec(bundle))
    assert len(statements) == 1
    rd = statements[0]["recordDetails"]
    assert rd["name"] == "HYDRO-QUÉBEC"
    assert rd["identifiers"][0] == {
        "id": HQ, "scheme": "CA-QC",
        "schemeName": "Quebec enterprise number (NEQ) — Registraire des entreprises du Québec",
    }
    assert "jurisdiction" not in rd
    assert "CAD 1,541,951" in rd["entityType"]["details"]
    assert "not money paid" in rd["entityType"]["details"]
    assert statements[0]["statementDate"] == "2026-11-09"


async def test_statements_pass_libcovebods(built, tmp_path: Path) -> None:
    pytest.importorskip("libcovebods")
    from libcovebods.data_reader import DataReader
    from libcovebods.jsonschemavalidate import JSONSchemaValidator
    from libcovebods.schema import SchemaBODS

    bundle = await REGISTRY["seao_quebec"].fetch(HQ, legal_name="HYDRO-QUÉBEC")
    path = tmp_path / "seao.json"
    path.write_text(json.dumps(list(map_seao_quebec(bundle))), encoding="utf-8")
    reader = DataReader(str(path))
    errors = JSONSchemaValidator(SchemaBODS(reader)).validate(reader)
    assert errors == [], [e.json()["message"] for e in errors]


# ---------------------------------------------------------------------------
# Lookup wiring
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx) -> set[str]:
    tasks = _dispatch(ctx, only="seao_quebec")
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_dispatched_for_a_neq(built) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction="CA-QC", registered_as=HQ)
    _build_derived(ctx, "RA000081")
    assert _dispatched(ctx) == {"seao_quebec"}


@pytest.mark.parametrize(
    ("jurisdiction", "ra", "registered_as"),
    [
        ("CA", "RA000072", "7286139"),  # a federal company: decision D
        ("CA-QC", "RA000081", "116661047"),  # not ten digits
        ("EE", "RA000181", "10421629"),
    ],
)
def test_not_announced_for_an_anchor_it_cannot_answer(built, jurisdiction, ra, registered_as) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction=jurisdiction, registered_as=registered_as)
    _build_derived(ctx, ra)
    assert _dispatched(ctx) == set()


def test_not_announced_without_an_index(no_index) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction="CA-QC", registered_as=HQ)
    _build_derived(ctx, "RA000081")
    assert _dispatched(ctx) == set()


def test_a_register_anchored_lookup_asks_by_the_neq(built) -> None:
    from opencheck.routers.lookup import _register_procurement

    asked = _register_procurement("CA-QC", HQ, "HYDRO-QUÉBEC")
    for _, coro in asked:
        coro.close()
    assert [sid for sid, _ in asked] == ["seao_quebec"]


def test_warm_index_without_a_url(no_index, monkeypatch) -> None:
    monkeypatch.setenv("SEAO_QUEBEC_DB_URL", "")
    get_settings.cache_clear()
    assert seao_quebec.warm_index()["seao_quebec"].startswith("absent")


def test_warm_index_never_raises(no_index, monkeypatch) -> None:
    import opencheck.entity_pages as entity_pages

    def boom(*args, **kwargs):
        raise RuntimeError("network down")

    monkeypatch.setattr(entity_pages, "download_db", boom)
    assert seao_quebec.warm_index()["seao_quebec"].startswith("failed")
