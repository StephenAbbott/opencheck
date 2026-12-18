"""Recent owner changes as a register dates them (the AMLA owner-change
ticket, 18 Dec 2026): Companies House PSC notified_on / ceased_on only."""

from __future__ import annotations

from datetime import date

from opencheck.owner_changes import recent_owner_changes
from opencheck.sources import SearchKind, SourceHit

AS_OF = date(2026, 12, 18)


def _ch(items: list[dict], *, stub: bool = False) -> SourceHit:
    return SourceHit(
        source_id="companies_house", hit_id="01234567", kind=SearchKind.ENTITY, name="WIDGET LTD",
        summary="", raw={"pscs": {"items": items}}, is_stub=stub,
    )


def test_a_psc_notified_in_the_last_year_is_listed() -> None:
    out = recent_owner_changes(
        [_ch([{"kind": "individual-person-with-significant-control", "name": "Ms Jane Doe", "notified_on": "2026-03-03"}])],
        AS_OF,
    )
    assert out == [{
        "change": "notified", "date": "2026-03-03", "name": "Ms Jane Doe", "protected": False,
        "source_id": "companies_house", "term": "person with significant control",
    }]


def test_a_ceased_psc_is_listed_by_its_cessation_only() -> None:
    out = recent_owner_changes(
        [_ch([{"kind": "corporate-entity-person-with-significant-control", "name": "ACME HOLDINGS LTD",
               "notified_on": "2026-02-01", "ceased_on": "2026-09-30"}])],
        AS_OF,
    )
    assert [(r["change"], r["date"]) for r in out] == [("ceased", "2026-09-30")]


def test_old_and_undated_changes_and_psc_statements_are_left_out() -> None:
    out = recent_owner_changes(
        [_ch([
            {"kind": "individual-person-with-significant-control", "name": "Old Owner", "notified_on": "2016-04-06"},
            {"kind": "individual-person-with-significant-control", "name": "No Date"},
            {"kind": "individual-person-with-significant-control", "name": "Gone Long Ago",
             "notified_on": "2026-01-10", "ceased_on": "2019-05-01"},
            {"kind": "persons-with-significant-control-statement", "notified_on": "2026-05-01"},
            {"kind": "individual-person-with-significant-control", "name": "Future", "notified_on": "2027-01-01"},
        ])],
        AS_OF,
    )
    assert out == []


def test_a_protected_psc_is_never_named() -> None:
    out = recent_owner_changes(
        [_ch([{"kind": "super-secure-person-with-significant-control", "notified_on": "2026-06-01", "name": "x"}])],
        AS_OF,
    )
    assert out[0]["name"] is None and out[0]["protected"] is True


def test_only_wired_registers_are_read_and_latest_comes_first() -> None:
    other = SourceHit(
        source_id="opencorporates", hit_id="x", kind=SearchKind.ENTITY, name="W", summary="",
        raw={"pscs": {"items": [{"name": "Secretary", "notified_on": "2026-08-18"}]}}, is_stub=False,
    )
    ch = _ch([
        {"kind": "individual-person-with-significant-control", "name": "A", "notified_on": "2026-01-05"},
        {"kind": "individual-person-with-significant-control", "name": "B", "notified_on": "2026-11-05"},
    ])
    out = recent_owner_changes([other, ch], AS_OF)
    assert [r["name"] for r in out] == ["B", "A"]
    assert recent_owner_changes([_ch([{"name": "A", "notified_on": "2026-11-05"}], stub=True)], AS_OF) == []
