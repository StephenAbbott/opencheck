"""The federal bridge: Corporations Canada numbers → the NEQs of their Québec
registrations (the federal (CBCA) companies ticket, 15 Dec 2026).

No open source states the link, so the REQ index builder matches it: a REQ
enterprise under a federal act whose name equals the corporation's, and whose
REQ dates hold the corporation's incorporation, continuance or amalgamation
date (tier ``date``), or — one candidate, no date agreeing — whose postcode
equals the federal registered office's (tier ``postcode``). A name alone is
never enough (decision D2). Every surface says the link is OpenCheck's.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from opencheck import provenance
from opencheck.bods.mapper import map_req_quebec, map_seao_quebec
from opencheck.findings import MAX_FINDING_CHARS, finding_req_quebec, finding_seao_quebec
from opencheck.routers.lookup import _build_derived, _build_gleif_hit, _dispatch, _LookupCtx
from opencheck.sources import REGISTRY, req_quebec
from opencheck.sources.req_quebec_bridge import (
    corporation_names,
    loose_key,
    name_key,
    postcode,
)
from tests.test_req_quebec import (
    CUT,
    FEDERAL,
    _enterprise,
    _files,
    _point_at,
    _write,
    builder,
)
from tests.test_seao_quebec import HQ, built  # noqa: F401 — the SEAO index fixture

AMALGAMATED = "1160000001"
POSTCODE_ONLY = "1160000002"
NAME_ONLY = "1160000003"
TWIN_LIVE = "1160000004"
TWIN_STRUCK = "1160000005"

CGI_CORP = "1000"           # name + incorporation date
BRENNTAG_NEW = "2000"       # name + amalgamation date, active
BRENNTAG_OLD = "2001"       # the amalgamated predecessor: loses the NEQ
KERR_CORP = "3000"          # name + postcode
NUTRIEN_CORP = "4000"       # name only: never bridged
TWIN_CORP = "5000"          # two REQ candidates agree: the registered one
COUCHE_CORP = "6000"        # a Québec-act company is never a candidate
HYDRO_CORP = "7000"         # a SEAO supplier


def _bridge_files() -> dict:
    files = _files()
    header, rows = files["Entreprise.csv"]
    files["Entreprise.csv"] = (header, rows + [
        _enterprise(AMALGAMATED, regime="104", constituted="1990-11-07"),
        _enterprise(POSTCODE_ONLY, regime="104", constituted="1973-06-13",
                    address=("181 Bay St", "Toronto (Ontario)", "", "M5H2Y4")),
        _enterprise(NAME_ONLY, regime="104", constituted="1992-12-21"),
        _enterprise(TWIN_LIVE, regime="104", constituted="2000-01-01"),
        _enterprise(TWIN_STRUCK, regime="104", status="RO", constituted="2000-01-01"),
        _enterprise(HQ, regime="104", constituted="1944-04-14"),
    ])
    names_header, names = files["Nom.csv"]
    files["Nom.csv"] = (names_header, names + [
        [AMALGAMATED, "BRENNTAG CANADA INC.", "", "V", "N", "1995-03-21", ""],
        [POSTCODE_ONLY, "KERR FINANCIAL ADVISORS INC.", "", "V", "N", "1994-01-01", ""],
        [NAME_ONLY, "NUTRIEN LTD.", "", "V", "N", "2018-01-01", ""],
        [TWIN_LIVE, "SAME NAME INC.", "", "V", "N", "2000-01-01", ""],
        [TWIN_STRUCK, "SAME NAME INC.", "", "V", "N", "2000-01-01", ""],
        [HQ, "HYDRO TEST LTÉE", "HYDRO TEST LTD.", "V", "N", "1944-04-14", ""],
    ])
    related_header, related = files["FusionScissions.csv"]
    files["FusionScissions.csv"] = (related_header, related + [
        [AMALGAMATED, "", "BRENNTAG HOLDINGS LTD.", "FS", "2022-07-01", "N", "", "", "", ""],
    ])
    return files


def _cc_index(path: Path) -> Path:
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE corp (id INTEGER PRIMARY KEY, bn TEXT, name TEXT, name_other TEXT,"
        " act TEXT, status TEXT, detail TEXT, anniversary TEXT, last_filing_year TEXT,"
        " last_agm TEXT, street TEXT, street2 TEXT, city TEXT, province TEXT, country TEXT,"
        " postal_code TEXT, directors_min INTEGER, directors_max INTEGER)"
    )

    def corp(cid, name, date, status="Active", post="H3G 1T4", other=None):
        return (int(cid), None, name, other, "Canada Business Corporations Act", status, None,
                date, None, None, None, None, None, None, "CA", post, 1, 10)

    con.executemany(f"INSERT INTO corp VALUES ({','.join('?' * 18)})", [
        corp(CGI_CORP, "CGI Inc.", "1981-09-29"),
        corp(BRENNTAG_NEW, "Brenntag Canada Inc.", "2022-07-01"),
        corp(BRENNTAG_OLD, "BRENNTAG CANADA INC.", "1990-11-07", status="Inactive"),
        corp(KERR_CORP, "Kerr Financial Advisors Inc.", "1980-12-15", post="M5H 2Y4"),
        corp(NUTRIEN_CORP, "Nutrien Ltd.", "2017-06-02", post="S7K 5R6"),
        corp(TWIN_CORP, "Same Name Inc.", "2000-01-01"),
        corp(COUCHE_CORP, "Alimentation Couche-Tard Inc.", "1988-05-01"),
        corp(HYDRO_CORP, "Hydro Test Ltd. / Hydro Test Ltée", "1944-04-14"),
    ])
    con.commit()
    con.close()
    return path


@pytest.fixture()
def bridged(tmp_path: Path):
    src = _write(tmp_path / "src", _bridge_files())
    out = tmp_path / "data" / "req_quebec.sqlite"
    out.parent.mkdir(exist_ok=True)
    stats = builder.build(
        src, out, cut=CUT, min_companies=1, min_names=1, min_vocab=1,
        corporations_canada=_cc_index(tmp_path / "corporations_canada.sqlite"),
    )
    _point_at(out)
    yield out, stats
    _point_at(None)


def _rows(path: Path) -> dict[str, tuple]:
    con = sqlite3.connect(path)
    try:
        return {str(r[0]): r[1:] for r in con.execute("SELECT * FROM federal_bridge")}
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------


def test_name_keys():
    assert name_key("Siemens Healthcare Limitée") == "SIEMENS HEALTHCARE LIMITEE"
    assert name_key("Johnson & Johnson (Canada) Inc.") == "JOHNSON AND JOHNSON CANADA INC"
    assert loose_key("Les Produits Kruger Ltée") == "PRODUITS KRUGER"
    assert postcode("1350 René-Lévesque Ouest, Montréal (Québec), H3G1T4") == "H3G1T4"
    assert postcode("WINDSOR ON N9A 5K3") == "N9A5K3"
    assert postcode("no postcode") is None
    both = "Access Industrial Mining inc. / Accès Industriel Minier inc."
    assert corporation_names(both, None) == [
        both,
        "Access Industrial Mining inc.",
        "Accès Industriel Minier inc.",
    ]


def test_the_bridge(bridged):
    out, stats = bridged
    rows = _rows(out)
    assert rows[CGI_CORP] == (FEDERAL, "date", "1981-09-29", "constitution")
    # The REQ kept the predecessor's NEQ through the amalgamation: the date
    # agrees with the amalgamation it resulted from, and the active
    # corporation wins the NEQ from the amalgamated one.
    assert rows[BRENNTAG_NEW] == (AMALGAMATED, "date", "2022-07-01", "amalgamation")
    assert BRENNTAG_OLD not in rows
    assert rows[KERR_CORP] == (POSTCODE_ONLY, "postcode", None, None)
    assert rows[TWIN_CORP][0] == TWIN_LIVE
    assert rows[HYDRO_CORP][0] == HQ  # one half of a bilingual name
    # A name alone, and a company under a Québec act, are never bridged.
    assert NUTRIEN_CORP not in rows and COUCHE_CORP not in rows
    assert stats["bridge_bridged"] == len(rows) == 5
    meta = dict(sqlite3.connect(out).execute("SELECT key, value FROM meta"))
    assert meta["count_bridge_bridged"] == "5"


def test_the_bridge_can_be_added_to_an_existing_index(tmp_path):
    src = _write(tmp_path / "src", _bridge_files())
    out = tmp_path / "req_quebec.sqlite"
    builder.build(src, out, cut=CUT, min_companies=1, min_names=1, min_vocab=1)
    assert not sqlite3.connect(out).execute(
        "SELECT name FROM sqlite_master WHERE name = 'federal_bridge'"
    ).fetchone()
    cc = _cc_index(tmp_path / "cc.sqlite")
    assert builder.main(["--add-bridge", "--out", str(out), "--corporations-canada", str(cc)]) == 0
    assert _rows(out)[CGI_CORP][0] == FEDERAL


def test_an_index_without_a_bridge_answers_none(tmp_path):
    src = _write(tmp_path / "src", _bridge_files())
    out = tmp_path / "req_quebec.sqlite"
    builder.build(src, out, cut=CUT, min_companies=1, min_names=1, min_vocab=1)
    _point_at(out)
    try:
        assert req_quebec.federal_key(CGI_CORP) is None
    finally:
        _point_at(None)


# ---------------------------------------------------------------------------
# The lookup
# ---------------------------------------------------------------------------


def _ctx(corp: str, name: str) -> _LookupCtx:
    ctx = _LookupCtx(lei="5493000000000000TEST", legal_name=name, jurisdiction="CA",
                     registered_as=corp)
    _build_derived(ctx, "RA000072")
    return ctx


def _dispatched(ctx: _LookupCtx, only: str) -> set[str]:
    tasks = _dispatch(ctx, only=only)
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_a_federal_lei_reaches_the_register_and_gleif_asserts_no_neq(bridged):
    ctx = _ctx(CGI_CORP, "CGI INC.")
    assert ctx.derived["ca_qc_neq"] == f"CA-CORP:{CGI_CORP}"
    assert ctx.derived["ca_corp_id"] == CGI_CORP
    assert _dispatched(ctx, "req_quebec") == {"req_quebec"}
    identifiers = _build_gleif_hit(ctx, {"record": {}}).identifiers
    assert "ca_qc_neq" not in identifiers and identifiers["ca_corp_id"] == CGI_CORP


def test_a_corporation_the_bridge_does_not_hold_reaches_nothing(bridged):
    ctx = _ctx(NUTRIEN_CORP, "NUTRIEN LTD.")
    assert "ca_qc_neq" not in ctx.derived
    assert _dispatched(ctx, "req_quebec") == set()


async def test_the_card_says_the_link_is_opencheck_s(bridged):
    from opencheck.routers.hit_builders import _bh_req_quebec

    ctx = _ctx(BRENNTAG_NEW, "BRENNTAG CANADA INC.")
    key = ctx.derived["ca_qc_neq"]
    bundle = await REGISTRY["req_quebec"].fetch(key, legal_name=ctx.legal_name)
    assert bundle["neq"] == AMALGAMATED and bundle["dispatch_key"] == key
    hit = _bh_req_quebec(bundle, key, ctx)
    assert hit.hit_id == key  # a re-fetch resolves the bridge again
    assert hit.identifiers == {"ca_qc_neq": AMALGAMATED}
    assert hit.summary == (
        f"CA-QC {AMALGAMATED} · linked by OpenCheck on name and amalgamation date, "
        "not by either register"
    )
    finding = finding_req_quebec(bundle)
    assert "NEQ matched by OpenCheck on name and date" in finding
    assert len(finding) <= MAX_FINDING_CHARS
    with provenance.recording():
        (statement,) = list(map_req_quebec(bundle))
    notes = [a["description"] for a in statement.get("annotations") or []]
    assert (
        f"OpenCheck linked federal corporation {BRENNTAG_NEW} (Corporations Canada) to Québec "
        f"enterprise number {AMALGAMATED} because the name and amalgamation date agree; "
        "neither the Registraire des entreprises nor Corporations Canada publishes the link."
    ) in notes


async def test_the_postcode_tier_says_so(bridged):
    ctx = _ctx(KERR_CORP, "KERR FINANCIAL ADVISORS INC.")
    key = ctx.derived["ca_qc_neq"]
    bundle = await REGISTRY["req_quebec"].fetch(key, legal_name=ctx.legal_name)
    assert "NEQ matched by OpenCheck on name and postcode" in finding_req_quebec(bundle)


async def test_a_bridged_enterprise_gleif_names_otherwise_is_no_card(bridged):
    bundle = await REGISTRY["req_quebec"].fetch(
        f"CA-CORP:{CGI_CORP}", legal_name="SOMETHING ELSE LTD"
    )
    assert bundle["is_stub"] and not bundle.get("name_mismatch")


async def test_an_unknown_corporation_key_is_a_stub(bridged):
    bundle = await REGISTRY["req_quebec"].fetch("CA-CORP:999999", legal_name="X")
    assert bundle["is_stub"]


async def test_a_neq_filed_under_the_req_is_unchanged(bridged):
    ctx = _LookupCtx(lei="X", legal_name="CGI INC.", jurisdiction="CA-QC", registered_as=FEDERAL)
    _build_derived(ctx, "RA000081")
    assert ctx.derived["ca_qc_neq"] == FEDERAL
    bundle = await REGISTRY["req_quebec"].fetch(FEDERAL, legal_name="CGI INC.")
    assert "federal_bridge" not in bundle


# ---------------------------------------------------------------------------
# SEAO
# ---------------------------------------------------------------------------


async def test_seao_reaches_a_federal_supplier_through_the_bridge(bridged, built):  # noqa: F811
    from opencheck.routers.hit_builders import _bh_seao_quebec

    ctx = _ctx(HYDRO_CORP, "HYDRO TEST LTD.")
    assert _dispatched(ctx, "seao_quebec") == {"seao_quebec"}
    adapter = REGISTRY["seao_quebec"]
    bundle = await adapter.fetch_by_identifiers(
        ctx.lei, HYDRO_CORP, "RA000072", legal_name=ctx.legal_name
    )
    assert bundle["neq"] == HQ and bundle["supplier"]["awards"] == 4
    hit = _bh_seao_quebec(bundle, ctx)
    assert hit.hit_id == f"CA-CORP:{HYDRO_CORP}" and hit.identifiers == {}
    assert hit.summary.endswith(
        "linked by OpenCheck on name and incorporation date, not by either register"
    )
    assert "NEQ matched by OpenCheck on name and date" in finding_seao_quebec(bundle)
    again = await adapter.fetch(hit.hit_id, legal_name=ctx.legal_name)
    assert again["federal_bridge"]["neq"] == HQ
    with provenance.recording():
        (statement,) = list(map_seao_quebec(bundle))
    assert any("OpenCheck linked federal corporation" in a["description"]
               for a in statement.get("annotations") or [])


async def test_seao_is_not_asked_for_a_corporation_the_bridge_does_not_hold(bridged, built):  # noqa: F811
    ctx = _ctx(NUTRIEN_CORP, "NUTRIEN LTD.")
    assert _dispatched(ctx, "seao_quebec") == set()
    assert not REGISTRY["seao_quebec"].applies_to("RA000072", NUTRIEN_CORP)
