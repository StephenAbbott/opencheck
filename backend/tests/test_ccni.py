"""The CCNI charities wiring (1 Dec 2026) — the Charity Commission for
Northern Ireland's Register of Charities, read from an index of its CSV
export and, for the charity looked up, its own register page.

Every index here is built by the **real builder** (``scripts/build_ccni_index.py``)
from a CSV in the export's exact shape (BOM, the 38 named columns plus a
trailing empty one, day-first registration dates, "31 March 2025" year ends,
the one combined status column) and read back through the **real adapter**.
Pages are the register's markup with placeholder names. Stephen's decisions
D1–D6 are pinned by name.
"""

from __future__ import annotations

import csv
import importlib.util
import io
import os
import sqlite3
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest
import respx

from opencheck import degradation, provenance
from opencheck.bods.mapper import gleif_registration_scheme, map_ccni
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_ccni
from opencheck.routers.lookup import (
    _build_derived,
    _build_gleif_hit,
    _build_result_hit,
    _dispatch,
    _LookupCtx,
)
from opencheck.sources import REGISTRY, ccni
from opencheck.sources.ccni import (
    CCNI_RA_CODE,
    RECORD_URL,
    last_place,
    normalise_charity_number,
    parse_page,
    parse_status,
    return_words,
)

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_ccni_index.py"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_ccni_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

CUT = "2026-11-30"
NAMED = "100002"     # registered, return on time, three trustees named
COUNTED = "106481"   # registered, overdue, trustees counted but not named
GONE = "100007"      # removed
ABSENT = "199999"
LEI = "98450061CB1H066ED755"

HEADER = [
    "Reg charity number", "Charity name", "Date registered", "Status",
    "Date for financial year ending", "Total income", "Total spending",
    "Charitable spending", "Income generation and governance", "Public address",
    "Website", "Email", "Telephone", "Company number", "What the charity does",
    "Who the charity helps", "How the charity works", "Charitable purposes",
    "Other name", "Type of governing document", "Financial period start",
    "Financial period end", "Total income. Previous financial period.",
    "Employed staff", "UK and Ireland volunteers", "Income from donations and legacies",
    "Income from charitable activities", "Income from other trading activities",
    "Income from investments", "Income from other", "Total income and endowments",
    "Expenditure on Raising funds", "Expenditure on Charitable activities",
    "Expenditure on Governance", "Expenditure on Other", "Total expenditure",
    "Assets and liabilities - Total fixed assets", "Total net assets and liabilities", "",
]


def _row(number, name, registered, status, year_end="31 March 2025", address="",
         other="", governing="Constitution") -> dict[str, str]:
    row = {h: "" for h in HEADER}
    row.update({
        "Reg charity number": number, "Charity name": name, "Date registered": registered,
        "Status": status, "Date for financial year ending": year_end,
        "Total income": "512345", "Total spending": "498000",
        "Public address": address, "Website": "http://www.example.org",
        "Email": "info@example.org", "Telephone": "028 9000 0000", "Company number": "0",
        "Other name": other, "Type of governing document": governing,
    })
    return row


def _rows() -> list[dict[str, str]]:
    return [
        _row(NAMED, "Example Cancer Lifeline", "13/12/2013", "Received: on time",
             address="Example Lifeline, 44 Example Avenue, Belfast"),
        _row(COUNTED, "The Example Presbytery", "19/09/2017", "Overdue: 20 days",
             year_end="31 December 2024", address="Mr A Person, Manse House, Ballymena",
             other="The Presbytery"),
        _row(GONE, "EXAMPLE SOCCER SCHOOL", "13/12/2013", "Removed", year_end="31 March 2019",
             address="12 Some Road, Mrs B Contact"),
        _row("100010", "Late Filers", "01/02/2015", "Received: 12 days late",
             address="1 High Street, Belfast."),
        _row("100011", "New Charity", "01/11/2026", "Registered", year_end="",
             address="Withheld"),
    ]


def _csv(rows: list[dict[str, str]]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=HEADER)
    writer.writeheader()
    writer.writerows(rows)
    return ("﻿" + buf.getvalue()).encode("utf-8")


def _build(tmp_path: Path, rows=None) -> tuple[Path, dict]:
    out = tmp_path / "data" / "ccni.sqlite"
    out.parent.mkdir(exist_ok=True)
    parsed = builder.read_rows(_csv(rows or _rows()))
    return out, builder.build(parsed, out, CUT, min_rows=1, min_place_uses=2)


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("CCNI_DB_FILE", None)
    else:
        os.environ["CCNI_DB_FILE"] = str(path)
    get_settings.cache_clear()
    ccni.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    from opencheck.cache import Cache

    out, stats = _build(tmp_path)
    _point_at(out)
    adapter = REGISTRY["ccni"]
    previous = adapter._cache
    adapter._cache = Cache(root=tmp_path / "cache")
    yield out, stats
    adapter._cache = previous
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


def _live():
    settings = get_settings().model_copy(update={"allow_live": True})
    return patch("opencheck.sources.ccni.get_settings", return_value=settings)


# The register's markup, placeholder names (checked against live pages,
# 1 Dec 2026).
def _page(number: str, *, trustees: list[str] | None, count: int | None,
          removed: str | None = None) -> str:
    members = (
        '<ul class="pcg-members-list"><li class="pcg-members-list__item">'
        f'<span class="pcg-members-list__amount pcg-contrast__color-main">{count}</span>\n'
        '<span class="pcg-members-list__purpose pcg-contrast__color-main">Trustees</span>'
        "</li></ul>"
    ) if count is not None else ""
    board = '<h3 class="pcg-charity-details-tab__title">Trustee board</h3>'
    if trustees:
        board += (
            '\n<ul class="pcg-charity-details-tab__column-list">'
            + "".join(f"<li>{t}</li>" for t in trustees) + "</ul>"
        )
    status = (
        '<div class="pcg-charity-status__purpose">This charity was removed from '
        f"the register on {removed}</div>"
    ) if removed else ""
    return (
        f"<html><body>{status}<ul><li>Charity no. {number}</li></ul>"
        f"{members}<div>{board}</div>"
        '<h3 class="pcg-charity-details-tab__title">Public Address</h3>'
        "<p>Ms Contact Person, 44 Example Avenue, Belfast</p>"
        '<li>Email: <a href="mailto:info@example.org">info@example.org</a></li>'
        "</body></html>"
    )


PAGES = {
    NAMED: _page(NAMED, trustees=["Ms Ann Example", "Bernard Sample &amp; Co Ltd", "G Placeholder"],
                 count=3),
    COUNTED: _page(COUNTED, trustees=None, count=35),
    GONE: _page(GONE, trustees=None, count=None, removed="22 Mar 2021"),
}


def _mock_pages(router: respx.MockRouter, status: int = 200) -> None:
    for number, body in PAGES.items():
        router.get(RECORD_URL.format(number=number)).mock(
            return_value=httpx.Response(status, text=body, headers={"content-type": "text/html"})
        )


async def _fetch(number: str, legal_name: str = "") -> dict[str, Any]:
    with _live(), respx.mock(assert_all_called=False) as router:
        _mock_pages(router)
        return await REGISTRY["ccni"].fetch(number, legal_name=legal_name)


def _by_type(statements) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {"entity": [], "person": [], "relationship": []}
    for s in statements:
        out[s["recordType"]].append(s)
    return out


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


def test_the_builder_reads_the_export_shape(index):
    out, stats = index
    assert stats["charity"] == 5 and stats["removed"] == 1
    con = sqlite3.connect(out)
    row = con.execute(
        "SELECT name, registered_on, status, return_status, return_days, year_end, locality"
        " FROM charity WHERE reg_no = ?", (COUNTED,),
    ).fetchone()
    assert row == ("The Example Presbytery", "2017-09-19", "Registered", "overdue", 20,
                   "2024-12-31", None)
    meta = dict(con.execute("SELECT key, value FROM meta"))
    assert meta["cut"] == CUT and meta["schema_version"] == ccni.INDEX_SCHEMA_VERSION


def test_the_index_holds_no_address_contact_or_money(index):
    """Stephen, D4 and D5: the town only; no street, contact, phone, e-mail
    or amount."""
    out, _ = index
    con = sqlite3.connect(out)
    columns = {r[1] for r in con.execute("PRAGMA table_info(charity)")}
    assert columns == {
        "reg_no", "name", "other_name", "registered_on", "status", "return_status",
        "return_days", "year_end", "governing_document", "locality",
    }
    dump = "\n".join(con.iterdump())
    for text in ("Example Avenue", "Mr A Person", "Mrs B Contact", "Some Road", "Manse",
                 "info@example.org", "028 9000", "512345", "example.org"):
        assert text not in dump


def test_a_place_is_kept_only_when_the_register_uses_it_as_one(index):
    out, _ = index
    con = sqlite3.connect(out)
    places = dict(con.execute("SELECT reg_no, locality FROM charity"))
    assert places[NAMED] == "Belfast" and places["100010"] == "Belfast"
    # Used once, under the threshold: Ballymena is dropped. A person's
    # name after a street never is a place.
    assert places[COUNTED] is None
    assert places[GONE] is None
    assert places["100011"] is None  # "Withheld"


def test_last_place():
    assert last_place("Cancer Lifeline, 44 Alliance Avenue, Belfast") == "Belfast"
    assert last_place("2 Abercorn Square, Strabane, Co Tyrone") == "Co Tyrone"
    assert last_place("Portside Business Park, 189 Airport Road West, Belfast.") == "Belfast"
    assert last_place("10 Shore Road") is None
    assert last_place("The Arches Centre") is None
    assert last_place("Withheld") is None
    assert last_place("") is None


def test_the_builder_refuses_a_changed_format():
    body = _csv(_rows()).replace(b"Reg charity number", b"Charity number")
    with pytest.raises(builder.RefusedInput):
        builder.read_rows(body)


def test_the_builder_refuses_a_short_or_repeated_file(tmp_path):
    with pytest.raises(builder.RefusedInput):
        builder.build(builder.read_rows(_csv(_rows())), tmp_path / "x.sqlite", CUT)
    rows = _rows() + [_rows()[0]]
    with pytest.raises(builder.RefusedInput):
        builder.build(builder.read_rows(_csv(rows)), tmp_path / "x.sqlite", CUT, min_rows=1)
    assert not (tmp_path / "x.sqlite").exists()


def test_parse_status():
    assert parse_status("Received: on time") == {"status": "Registered", "return": "on_time", "days": None}
    assert parse_status("Received: 12 days late") == {"status": "Registered", "return": "late", "days": 12}
    assert parse_status("Overdue: 1024 days") == {"status": "Registered", "return": "overdue", "days": 1024}
    assert parse_status("Registered") == {"status": "Registered", "return": "new", "days": None}
    assert parse_status("Removed") == {"status": "Removed", "return": None, "days": None}
    assert parse_status("Something else")["return"] is None


def test_the_charity_number():
    assert normalise_charity_number("106481") == "106481"
    assert normalise_charity_number("NIC 106481") == "106481"
    for bad in ("1064810", "10648", "1089464-1", "SC012345", ""):
        with pytest.raises(ValueError):
            normalise_charity_number(bad)


def test_the_adapter_declares_its_lookup_wiring():
    adapter = REGISTRY["ccni"]
    (deriver,) = adapter.lookup_derivers
    assert deriver.ra_codes == frozenset({CCNI_RA_CODE})
    assert deriver.derived_key == "gb_nic"
    assert adapter.info.license == "OGL-3.0"
    assert adapter.lookup_pass_legal_name is True


# ---------------------------------------------------------------------------
# The page (D2, D3)
# ---------------------------------------------------------------------------


def test_the_page_gives_names_count_and_removal_and_nothing_else():
    page = parse_page(PAGES[NAMED], NAMED)
    assert page == {
        "trustees": ["Ms Ann Example", "Bernard Sample & Co Ltd", "G Placeholder"],
        "trustee_count": 3,
        "removed_on": None,
    }
    assert parse_page(PAGES[COUNTED], COUNTED)["trustees"] == []
    assert parse_page(PAGES[COUNTED], COUNTED)["trustee_count"] == 35
    assert parse_page(PAGES[GONE], GONE)["removed_on"] == "2021-03-22"


def test_a_page_for_another_charity_is_refused():
    with pytest.raises(ccni.PageUnreadable):
        parse_page(PAGES[NAMED], COUNTED)


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


async def test_a_registered_charity_is_a_dated_snapshot(index):
    with provenance.recording() as rec:
        bundle = await _fetch(NAMED)
    assert bundle["name"] == "Example Cancer Lifeline" and bundle["status_class"] == "live"
    assert [t["name"] for t in bundle["trustees"]][0] == "Ms Ann Example"
    assert bundle["page_read"] == "read"
    assert bundle["link"] == RECORD_URL.format(number=NAMED)
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot"
    assert resolved.source_as_of.date().isoformat() == CUT


async def test_the_page_is_read_once_a_day(index):
    with _live(), respx.mock(assert_all_called=False) as router:
        _mock_pages(router)
        await REGISTRY["ccni"].fetch(NAMED)
        await REGISTRY["ccni"].fetch(NAMED)
        assert router.calls.call_count == 1


async def test_a_failed_page_is_a_degradation_never_an_empty_board(index):
    with degradation.recording() as found, _live(), respx.mock() as router:
        router.get(RECORD_URL.format(number=NAMED)).mock(return_value=httpx.Response(503))
        bundle = await REGISTRY["ccni"].fetch(NAMED)
    assert bundle["page_read"] == "failed" and bundle["trustees"] == []
    assert [(d.source_id, d.check) for d in found] == [("ccni", "source_read")]
    assert "trustee names not read" in finding_ccni(bundle)
    # Not cached: the next read asks again.
    with _live(), respx.mock(assert_all_called=False) as router:
        _mock_pages(router)
        again = await REGISTRY["ccni"].fetch(NAMED)
    assert again["page_read"] == "read" and len(again["trustees"]) == 3


async def test_with_live_calls_off_the_page_is_not_read(index):
    with respx.mock() as router:
        bundle = await REGISTRY["ccni"].fetch(NAMED)
        assert router.calls.call_count == 0
    assert bundle["page_read"] == "off" and bundle["trustees"] == []
    assert "trustee" not in finding_ccni(bundle)


async def test_a_removal_is_dated_from_the_page_and_never_terminal(index):
    bundle = await _fetch(GONE)
    assert bundle["status"] == "Removed" and bundle["removed_on"] == "2021-03-22"
    assert bundle["status_class"] == "unknown"


async def test_a_number_outside_the_index_is_a_note_card(index):
    bundle = await _fetch(ABSENT, "GHOST")
    assert bundle["not_found"] is True and bundle["is_stub"] is False
    assert list(map_ccni(bundle)) == []
    assert "Not in the Charity Commission for Northern Ireland" in finding_ccni(bundle)


async def test_without_an_index_nothing_is_announced(no_index):
    adapter = REGISTRY["ccni"]
    assert adapter.covers_lei(LEI) is False
    assert (await adapter.fetch(NAMED))["is_stub"] is True


async def test_search_reads_the_names(index):
    from opencheck.sources.base import SearchKind

    hits = await REGISTRY["ccni"].search("presbytery", SearchKind.ENTITY)
    assert [h.hit_id for h in hits] == [COUNTED]
    assert hits[0].identifiers == {"gb_nic": COUNTED}


# ---------------------------------------------------------------------------
# The mapper
# ---------------------------------------------------------------------------


async def test_trustees_are_board_members_never_owners(index):
    parts = _by_type(list(map_ccni(await _fetch(NAMED))))
    (charity,) = parts["entity"][:1]
    ids = charity["recordDetails"]["identifiers"]
    assert ids == [{"id": NAMED, "scheme": "GB-NIC",
                    "schemeName": "Charity Commission for Northern Ireland"}]
    assert charity["recordDetails"]["addresses"][0]["address"] == "Belfast"
    assert {p["recordDetails"]["names"][0]["fullName"] for p in parts["person"]} == {
        "Ms Ann Example", "G Placeholder",
    }
    # A legal-form word makes the trustee an organisation, with no country.
    org = [e for e in parts["entity"] if e is not charity]
    assert [o["recordDetails"]["name"] for o in org] == ["Bernard Sample & Co Ltd"]
    assert "jurisdiction" not in org[0]["recordDetails"]
    assert len(parts["relationship"]) == 3
    for rel in parts["relationship"]:
        (interest,) = rel["recordDetails"]["interests"]
        assert interest["type"] == "boardMember"
        assert interest["beneficialOwnershipOrControl"] is False
        assert "startDate" not in interest


async def test_unnamed_trustees_are_said_never_drawn(index):
    parts = _by_type(list(map_ccni(await _fetch(COUNTED))))
    assert parts["person"] == [] and parts["relationship"] == []
    (charity,) = parts["entity"]
    notes = [a["description"] for a in charity.get("annotations", [])]
    assert any("counts 35 trustees" in n for n in notes)
    assert charity["recordDetails"]["alternateNames"] == ["The Presbytery"]


async def test_a_removed_charity_says_so_and_sets_no_dissolution(index):
    (charity,) = list(map_ccni(await _fetch(GONE)))
    assert "dissolutionDate" not in charity["recordDetails"]
    notes = " ".join(a["description"] for a in charity.get("annotations", []))
    assert "Removed from the register of charities on 22 March 2021" in notes
    assert "publishes no reason" in notes


async def test_registration_is_never_a_founding_date(index):
    (charity, *_rest) = list(map_ccni(await _fetch(NAMED)))
    assert "foundingDate" not in charity["recordDetails"]


def test_stubs_and_note_cards_map_to_nothing():
    assert list(map_ccni({"is_stub": True, "reg_no": NAMED})) == []
    assert list(map_ccni({"not_found": True, "reg_no": NAMED})) == []


# ---------------------------------------------------------------------------
# The finding (D5)
# ---------------------------------------------------------------------------


async def test_the_finding(index):
    assert finding_ccni(await _fetch(NAMED)) == (
        "Registered charity since 13 December 2013, 3 trustees named, annual "
        "return received on time for the year to 31 March 2025."
    )
    assert finding_ccni(await _fetch(COUNTED)) == (
        "Registered charity since 19 September 2017, 35 trustees, names not "
        "published, annual return overdue by 20 days."
    )
    assert finding_ccni(await _fetch(GONE)) == "Removed from the register on 22 March 2021."
    for number in (NAMED, COUNTED, GONE, "100010", "100011"):
        text = finding_ccni(await _fetch(number)) or ""
        assert len(text) <= MAX_FINDING_CHARS
        assert "£" not in text and "512" not in text and "owner" not in text


def test_return_words():
    assert return_words({"return_status": "late", "return_days": 1}) == (
        "annual return received 1 day late"
    )
    assert return_words({"return_status": "new"}) == "newly registered, no annual return due yet"
    assert return_words({"return_status": None}) is None


async def test_the_hit_builder(index):
    from opencheck.routers.hit_builders import _bh_ccni

    ctx = _LookupCtx(lei=LEI, legal_name="THE ROUTE PRESBYTERY")
    hit = _bh_ccni(await _fetch(COUNTED), COUNTED, ctx)
    assert hit.identifiers == {"gb_nic": COUNTED}
    assert hit.summary == f"GB-NIC {COUNTED}"
    gone = _bh_ccni(await _fetch(GONE), GONE, ctx)
    assert gone.summary == f"GB-NIC {GONE} · removed"
    ghost = _bh_ccni(await _fetch(ABSENT, "GHOST"), ABSENT, ctx)
    assert ghost.identifiers == {} and ghost.raw["not_found"] is True


# ---------------------------------------------------------------------------
# The lookup (D1)
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx, only: str) -> set[str]:
    tasks = _dispatch(ctx, only=only)
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_a_charity_number_under_ra000701_is_not_a_company_number(index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="GB", registered_as=COUNTED)
    _build_derived(ctx, CCNI_RA_CODE)
    assert ctx.derived.get("gb_nic") == COUNTED
    assert "gb_coh" not in ctx.derived and "gb_chc" not in ctx.derived
    assert _dispatched(ctx, "ccni") == {"ccni"}
    assert _dispatched(ctx, "companies_house") == set()
    assert _dispatched(ctx, "ccew") == set()
    hit = _build_gleif_hit(ctx, {"record": {}})
    assert hit.identifiers.get("gb_nic") == COUNTED


def test_not_dispatched_without_an_index(no_index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="GB", registered_as=COUNTED)
    _build_derived(ctx, CCNI_RA_CODE)
    assert _dispatched(ctx, "ccni") == set()


async def test_the_note_card_survives_the_pipelines_stub_drop(index):
    ctx = _LookupCtx(lei=LEI, legal_name="GHOST", jurisdiction="GB", registered_as=ABSENT)
    _build_derived(ctx, CCNI_RA_CODE)
    hit = _build_result_hit("ccni", await _fetch(ABSENT, "GHOST"), ctx)
    assert hit is not None and hit.identifiers == {}


def test_gleif_writes_the_charity_number_as_gb_nic_and_reg_gb_stays_companies_house():
    from opencheck.register_hops import hop_for

    assert gleif_registration_scheme("RA000701", "GB")[0] == "GB-NIC"
    assert hop_for("GB-NIC").source_id == "ccni"
    assert hop_for("REG-GB").source_id == "companies_house"
