"""A well-known name finds the company (the Volkswagen ticket, 24 Dec 2026).

``fixtures/search_rank_well_known.json`` is what production's ``/search``
returned for 30 names, cut to what the ranking reads. On that day "Volkswagen"
put an Australian trader, two tender parties and a brand above Volkswagen AG.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import entity_pages, search_evidence, search_rank
from opencheck.search_rank import LeiEvidence
from opencheck.sources import SearchKind, SourceHit

_FIXTURE = json.loads(
    (Path(__file__).parent / "fixtures" / "search_rank_well_known.json").read_text("utf-8")
)
_NAMES = {case["query"]: case for case in _FIXTURE["names"]}
_EVIDENCE = {
    lei: LeiEvidence(registration_status=status, subsidiaries=n)
    for lei, (status, n) in _FIXTURE["gleif"].items()
}
_VW = "529900NNUPAGGOMPXZ31"


def _hit(row: dict[str, Any], position: int) -> SourceHit:
    identifiers = {"lei": row["lei"]} if row.get("lei") else {}
    if row.get("number"):
        identifiers[row["number"]] = str(position)
    raw: dict[str, Any] = {}
    if row.get("category"):
        raw["collection"] = {"category": row["category"]}
    if row.get("description"):
        raw["description"] = row["description"]
    if row.get("former_names"):
        raw["former_names"] = row["former_names"]
    return SourceHit(
        source_id=row["source"],
        hit_id=str(position),
        kind=SearchKind.ENTITY,
        name=row["name"],
        summary=row.get("status", ""),
        identifiers=identifiers,
        raw=raw,
        is_stub=False,
    )


def _ranked(query: str, rows: list[dict[str, Any]], evidence=_EVIDENCE) -> list[tuple[str, str | None]]:
    """``(name, LEI)`` best first."""
    hits = [_hit(row, i) for i, row in enumerate(rows)]
    bridged = {
        (h.source_id, h.hit_id): {"lei": row["gleif_lei"]}
        for h, row in zip(hits, rows, strict=True)
        if row.get("gleif_lei")
    }
    ranked = search_rank.rank_hits(query, hits, bridged=bridged, evidence=evidence)
    return [(h.name, search_rank.lei_of_hit(h, bridged)) for h in ranked]


def test_the_list_holds_thirty_names() -> None:
    assert len(_NAMES) == 30


@pytest.mark.parametrize("query", _NAMES)
def test_a_well_known_name_comes_first_or_second(query: str) -> None:
    case = _NAMES[query]
    top = _ranked(query, case["rows"])[:2]
    assert case["expect"] in [lei for _name, lei in top], top


def test_volkswagen_is_volkswagen_ag() -> None:
    ranked = _ranked("Volkswagen", _NAMES["Volkswagen"]["rows"])
    assert ranked[0] == ("VOLKSWAGEN AKTIENGESELLSCHAFT", _VW)


def test_volkswagen_comes_first_without_the_mirror() -> None:
    ranked = _ranked("Volkswagen", _NAMES["Volkswagen"]["rows"], evidence=None)
    assert ranked[0][1] == _VW


def test_rows_of_one_name_go_lei_then_number_then_neither_then_not_a_company() -> None:
    rows = [
        {"source": "wikidata", "name": "Acme", "description": "brand of anvils"},
        {"source": "openaleph", "name": "Acme", "category": "procurement"},
        {"source": "climatetrace", "name": "Acme"},
        {"source": "abr_australia", "name": "Acme", "number": "au_abn"},
        {"source": "zefix", "name": "Acme GmbH", "gleif_lei": "LAPSED"},
        {"source": "gleif", "name": "Acme AG", "lei": "CURRENT"},
    ]
    evidence = {"LAPSED": LeiEvidence("LAPSED", 40), "CURRENT": LeiEvidence("ISSUED", 0)}
    assert [name for name, _ in _ranked("Acme", rows, evidence)] == [
        "Acme AG", "Acme GmbH", "Acme", "Acme", "Acme", "Acme",
    ]
    hits = [_hit(r, i) for i, r in enumerate(rows)]
    order = [h.source_id for h in search_rank.rank_hits("Acme", hits, evidence=evidence)]
    assert order.index("abr_australia") < order.index("climatetrace") < order.index("wikidata")
    assert order[-2:] == ["wikidata", "openaleph"]


def test_a_query_that_names_a_form_keeps_that_form_first() -> None:
    rows = [
        {"source": "gleif", "name": "Acme AG", "lei": "BIG"},
        {"source": "companies_house", "name": "ACME LTD", "number": "gb_coh"},
    ]
    evidence = {"BIG": LeiEvidence("ISSUED", 90)}
    assert _ranked("Acme Limited", rows, evidence)[0][0] == "ACME LTD"
    assert _ranked("Acme", rows, evidence)[0][0] == "Acme AG"


def test_a_group_parent_costs_the_exact_name_one_place_at_most() -> None:
    rows = [
        {"source": "gleif", "name": f"Acme Holdings {n}", "lei": f"GROUP{n}"} for n in range(3)
    ] + [{"source": "companies_house", "name": "ACME LTD", "number": "gb_coh"}]
    evidence = {f"GROUP{n}": LeiEvidence("ISSUED", 10 + n) for n in range(3)}
    assert [name for name, _ in _ranked("Acme", rows, evidence)][:2] == ["Acme Holdings 2", "ACME LTD"]
    # A company with an LEI and exactly the name asked for stays first.
    rows[-1]["gleif_lei"] = "SMALL"
    assert _ranked("Acme", rows, evidence)[0][0] == "ACME LTD"
    # A few subsidiaries do not make a group.
    few = {f"GROUP{n}": LeiEvidence("ISSUED", 4) for n in range(3)}
    del rows[-1]["gleif_lei"]
    assert _ranked("Acme", rows, few)[0][0] == "ACME LTD"


@pytest.mark.parametrize(
    ("description", "company"),
    [
        ("British multinational oil and gas company", True),
        ("Japanese electronics manufacturer", True),
        ("pan-European aerospace and defence group", True),
        ("company in the Czech Republic", True),
        ("German automotive brand; manufacturing subsidiary of Volkswagen Group", False),
        ("pale lager beer by the Dutch brewing company Heineken International", False),
        ("town in northwestern Hungary", False),
        ("family name", False),
        (None, False),
    ],
)
def test_a_wikidata_row_is_a_company_when_its_description_says_so(
    description: str | None, company: bool
) -> None:
    hit = _hit({"source": "wikidata", "name": "X", "description": description}, 0)
    assert search_rank.is_company_record(hit) is company


def test_evidence_is_read_from_the_mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "mirror.sqlite"
    conn = sqlite3.connect(path)
    conn.executescript(entity_pages.SCHEMA)
    conn.executemany(
        "INSERT INTO entities (lei, name, registration_status, direct_parent_lei, ultimate_parent_lei) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            ("TOP", "Top AG", "ISSUED", None, None),
            ("MID", "Mid AG", "LAPSED", "TOP", "TOP"),
            ("LOW", "Low AG", "ISSUED", "MID", "TOP"),
        ],
    )
    conn.commit()
    conn.close()
    monkeypatch.setattr(entity_pages, "_db_path", lambda: path)
    assert search_evidence.for_leis(["TOP", "MID", "LOW", "ABSENT"]) == {
        "TOP": LeiEvidence("ISSUED", 2),
        "MID": LeiEvidence("LAPSED", 1),
        "LOW": LeiEvidence("ISSUED", 0),
    }
    monkeypatch.setattr(entity_pages, "_db_path", lambda: tmp_path / "none.sqlite")
    assert search_evidence.for_leis(["TOP"]) is None
