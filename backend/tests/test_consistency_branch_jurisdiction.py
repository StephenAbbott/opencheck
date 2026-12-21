"""A branch's GLEIF jurisdiction is its head office's, not a disagreement.

Found by the weekly production explorer on 21 Dec 2026: Enercon GmbH Germany
Filial (``529900P7WTPRNZT26P36``) is a GLEIF ``BRANCH`` record, jurisdiction DE
(its head office, ENERCON GmbH), legal address SE, registered by Bolagsverket
as 516407-1630. RECORD_CONSISTENCY said "One disagreement: Bolagsverket …
records the jurisdiction as SE; GLEIF records DE", and the discrepancy-note
flow could have drafted a note to Bolagsverket about it. The two records
answer different questions; the sentence now says what each holds.
"""

from __future__ import annotations

from opencheck.bods.mapper import (
    GLEIF_BRANCH_JURISDICTION_NOTE,
    gleif_branch_address_country,
    map_gleif,
)
from opencheck.consistency import (
    AGREE,
    BRANCH_HEAD_OFFICE,
    DISAGREE,
    RELATIONS,
    annotate_disagreements,
    assess_consistency,
    build_signal,
)
from opencheck.discrepancy_note import qualifies

from tests.test_consistency import _items, _stmt

LEI = "529900P7WTPRNZT26P36"


def _gleif_branch(*, category: str = "BRANCH", address_country: str = "SE") -> dict:
    record = {
        "type": "lei-records",
        "id": LEI,
        "attributes": {
            "lei": LEI,
            "entity": {
                "legalName": {"name": "Enercon GmbH Germany Filial"},
                "legalAddress": {"country": address_country, "city": "Malmö"},
                "jurisdiction": "DE",
                "category": category,
                "status": "ACTIVE",
            },
            "registration": {"status": "ISSUED", "lastUpdateDate": "2026-11-18T16:27:32Z"},
        },
    }
    bundle = map_gleif({"lei": LEI, "record": record})
    return next(
        s for s in bundle
        if s.get("recordType") == "entity" and LEI in {i.get("id") for i in s["recordDetails"].get("identifiers") or []}
    )


def _register(source_id: str = "bolagsverket", country: tuple[str, str] = ("Sweden", "SE")) -> dict:
    return _stmt(source_id, lei=LEI, jurisdiction=country, name="Enercon GmbH Germany Filial")


def _signal(*stmts: dict) -> dict | None:
    result = assess_consistency(list(stmts))
    return build_signal(
        result, list(stmts), subject=LEI,
        subject_statement_ids={s["statementId"] for s in stmts},
    )


def test_the_gleif_branch_statement_says_where_the_branch_is() -> None:
    gl = _gleif_branch()
    assert gl["recordDetails"]["jurisdiction"]["code"] == "DE"
    assert gleif_branch_address_country(gl) == "SE"
    assert any(
        str(a.get("description", "")).startswith(GLEIF_BRANCH_JURISDICTION_NOTE)
        for a in gl.get("annotations") or []
    )


def test_a_company_or_a_domestic_branch_is_not_read_as_one() -> None:
    assert gleif_branch_address_country(_gleif_branch(category="GENERAL")) is None
    # A branch whose legal address is in the head office's country: no note.
    assert gleif_branch_address_country(_gleif_branch(address_country="DE")) is None
    assert gleif_branch_address_country(_register()) is None


def test_the_branch_register_and_gleif_are_not_a_disagreement() -> None:
    result = assess_consistency([_gleif_branch(), _register()])
    assert not _items(result, "jurisdiction", DISAGREE)
    [item] = _items(result, "jurisdiction", BRANCH_HEAD_OFFICE)
    assert set(item.values) == {"DE", "SE"}
    assert BRANCH_HEAD_OFFICE in RELATIONS  # counted by /consistencystats


def test_the_sentence_says_what_each_record_holds() -> None:
    sig = _signal(_gleif_branch(), _register())
    assert sig is not None
    summary = sig["summary"]
    assert "disagreement" not in summary
    assert "records the head office's jurisdiction (DE), as it does for an international branch;" in summary
    assert "registers the branch in SE." in summary
    assert "No field could be compared" not in summary
    assert "jurisdiction" not in sig["evidence"]["disagreed_fields"]
    assert "jurisdiction" not in sig["evidence"]["agreed_fields"]


def test_no_discrepancy_note_and_no_export_annotation() -> None:
    gl, reg = _gleif_branch(), _register()
    sig = _signal(gl, reg)
    assert sig is not None
    assert not qualifies({"risk_signals": [sig]})
    before = len(reg.get("annotations") or [])
    annotate_disagreements([gl, reg], [sig])
    assert len(reg.get("annotations") or []) == before


def test_a_third_country_is_still_a_disagreement() -> None:
    # GLEIF says DE (head office), the address SE; a record saying NO
    # matches neither, so the referent merge may be wrong: still said.
    result = assess_consistency([_gleif_branch(), _register(country=("Norway", "NO"))])
    assert _items(result, "jurisdiction", DISAGREE)
    assert not _items(result, "jurisdiction", BRANCH_HEAD_OFFICE)


def test_a_register_in_the_head_office_country_still_agrees() -> None:
    result = assess_consistency([_gleif_branch(), _register(country=("Germany", "DE"))])
    assert _items(result, "jurisdiction", AGREE)
