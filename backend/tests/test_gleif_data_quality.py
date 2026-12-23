"""GLEIF data quality checks: the conformity flag and corroboration level on
the LEI record (the "GLEIF data quality checks" ticket, Dec 2026).

Pins the words, the tones, the rule that the failing criterion is never
guessed, the BODS annotation's target, and that nothing reaches the risk
engine or the verdict.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from opencheck import entity_pages as ep
from opencheck import gleif_data_quality as dq
from opencheck import lei_registration
from opencheck.bods.statements import make_entity_statement
from opencheck.reporting.markdown_report import _identifiers as md_identifiers

LEI = "213800W92ABFLC2AZ387"


def _record(flag: str | None = None, level: str | None = None, status: str = "ISSUED") -> dict:
    reg: dict = {"status": status, "nextRenewalDate": "2027-03-01T00:00:00Z"}
    if level is not None:
        reg["corroborationLevel"] = level
    attrs: dict = {"lei": LEI, "registration": reg}
    if flag is not None:
        attrs["conformityFlag"] = flag
    return {"type": "lei-records", "id": LEI, "attributes": attrs}


# ---------------------------------------------------------------- the payload


def test_conforming_and_fully_corroborated_is_green() -> None:
    out = dq.from_gleif_record(_record("CONFORMING", "FULLY_CORROBORATED"))
    assert out is not None
    assert out["tone"] == "ok"
    assert out["chip"] == "Meets GLEIF policy · fully corroborated"
    assert out["sentences"][-1] == dq.NOT_ENTITY
    assert out["source_id"] == "gleif"


def test_non_conforming_issued_names_no_criterion() -> None:
    """Worldpay (ISSUED, NON_CONFORMING): the flag does not say which
    criterion is not met, so neither do we."""
    out = dq.from_gleif_record(_record("NON_CONFORMING", "FULLY_CORROBORATED"))
    assert out is not None
    assert out["tone"] == "warn"
    assert out["chip"] == "Does not meet GLEIF policy · fully corroborated"
    text = " ".join(out["sentences"])
    assert "renewal, on reporting its parents, or both" in text
    assert "lapsed" not in text.lower()


def test_non_conforming_lapsed_names_renewal_only() -> None:
    out = dq.from_gleif_record(_record("NON_CONFORMING", None, status="LAPSED"))
    assert out is not None
    assert out["chip"] == "Does not meet GLEIF policy · LEI renewal"
    text = " ".join(out["sentences"])
    assert "renewal part is not met" in text
    assert "whether parent reporting is also not met is not stated" in text


def test_not_applicable_is_grey() -> None:
    out = dq.from_gleif_record(_record("NOT_APPLICABLE"))
    assert out is not None
    assert out["tone"] == "neutral"
    assert out["chip"] == "GLEIF policy does not apply"


@pytest.mark.parametrize("level", ["PARTIALLY_CORROBORATED", "ENTITY_SUPPLIED_ONLY"])
def test_partial_corroboration_is_neutral_not_amber(level: str) -> None:
    out = dq.from_gleif_record(_record(None, level))
    assert out is not None
    assert out["conformity_flag"] is None
    assert out["tone"] == "neutral"


def test_absence_is_not_conformity() -> None:
    assert dq.from_gleif_record(_record()) is None
    assert dq.from_gleif_record(None) is None
    assert dq.from_gleif_record({}) is None


def test_unknown_values_are_dropped_not_shown() -> None:
    assert dq.from_gleif_record(_record("SOMETHING_NEW", "ALSO_NEW")) is None
    out = dq.from_gleif_record(_record("conforming", "SOMETHING_NEW"))
    assert out is not None
    assert out["conformity_flag"] == "CONFORMING"
    assert out["corroboration_level"] is None


def test_no_sentence_or_chip_uses_a_banned_word() -> None:
    texts: list[str] = [dq.NOT_ENTITY, dq.HEADING]
    for flag in (None, *dq.CONFORMITY_VALUES):
        for level in (None, *dq.CORROBORATION_VALUES):
            for status in ("ISSUED", "LAPSED", "RETIRED"):
                out = dq.from_gleif_record(_record(flag, level, status))
                if out:
                    texts.append(out["chip"])
                    texts.extend(out["sentences"])
    for text in texts:
        low = text.lower()
        for word in dq.BANNED_WORDS:
            assert word not in low, (word, text)


# ------------------------------------------------- where the payload comes from


def test_lei_registration_carries_it() -> None:
    reg = lei_registration.from_gleif_record(_record("NON_CONFORMING", "FULLY_CORROBORATED"))
    assert reg is not None
    assert reg["data_quality"]["conformity_flag"] == "NON_CONFORMING"
    reg = lei_registration.from_gleif_record(_record())
    assert reg is not None and reg["data_quality"] is None


def test_a_mirror_record_carries_both_fields() -> None:
    """The Golden Copy mirror renders both, so the fallback anchor has them."""
    row = ep.EntityRow(
        lei=LEI, name="X LTD", slug="x-ltd", entity_status="ACTIVE",
        registration_status="ISSUED", jurisdiction="GB", legal_form=None, city=None,
        region=None, country="GB", first_registered=None, last_updated=None,
        successor_lei=None, direct_parent_lei=None, ultimate_parent_lei=None,
        detail={"conformityFlag": "NON_CONFORMING", "corroborationLevel": "FULLY_CORROBORATED"},
    )
    out = dq.from_gleif_record(ep.gleif_record_from_row(row))
    assert out is not None
    assert out["conformity_flag"] == "NON_CONFORMING"
    assert out["corroboration_level"] == "FULLY_CORROBORATED"


# ------------------------------------------------------------------- BODS


def _entity(source_id: str, lei: str = LEI) -> dict:
    return make_entity_statement(
        source_id=source_id,
        local_id=f"{source_id}-{lei}",
        name="Example Ltd",
        identifiers=[{"scheme": "XI-LEI", "id": lei, "schemeName": "LEI"}],
    )


def _profile(flag: str = "NON_CONFORMING") -> dict:
    payload = dq.from_gleif_record(_record(flag, "FULLY_CORROBORATED"))
    return {"lei_registration": {"data_quality": payload}}


def test_annotation_lands_on_opencheck_gleif_statement_only() -> None:
    other = _entity("companies_house")
    gleif = _entity("gleif")
    bods = [other, gleif]
    out = dq.apply_to_bods(bods, LEI, _profile())
    assert out[0] is other
    anns = out[1]["annotations"]
    assert len(anns) == 1
    ann = anns[0]
    assert ann["motivation"] == "commenting"
    assert ann["statementPointerTarget"] == "/recordDetails"
    assert ann[dq.EXTENSION] == {
        "conformityFlag": "NON_CONFORMING",
        "corroborationLevel": "FULLY_CORROBORATED",
    }
    assert ann["url"] == dq.CONFORMITY_URL
    assert ann["description"].startswith(dq.HEADING)
    # Copied, never mutated.
    assert "annotations" not in gleif


def test_no_annotation_without_gleif_statement_or_payload() -> None:
    bods = [_entity("companies_house")]
    assert dq.apply_to_bods(bods, LEI, _profile()) is bods
    gleif = [_entity("gleif")]
    assert dq.apply_to_bods(gleif, LEI, {"lei_registration": {"data_quality": None}}) is gleif
    assert dq.apply_to_bods(gleif, LEI, None) is gleif
    assert dq.apply_to_bods(gleif, "549300W96W2VKSMVDF81", _profile()) is gleif


def test_report_row() -> None:
    report = {"lei": LEI, "subject_profile": _profile()}
    value = dq.report_value(report)
    assert value and value.endswith(dq.NOT_ENTITY)
    rows = "\n".join(md_identifiers(report, None))
    assert "GLEIF data quality checks" in rows
    assert dq.report_value({"subject_profile": {"lei_registration": {}}}) is None


# --------------------------------------------------- never a risk signal


def test_nothing_reaches_risk_or_the_verdict() -> None:
    """Phase 242's rule: the LEI record is not the company."""
    pkg = Path(dq.__file__).parent
    for name in ("risk.py", "cross_check.py", "verdict.py", "signal_tally.py"):
        path = pkg / name
        if not path.exists():
            continue
        text = path.read_text(encoding="utf-8")
        for needle in ("gleif_data_quality", "conformityFlag", "conformity_flag", "data_quality"):
            assert needle not in text, (name, needle)


def test_frontend_strings_match_the_backend() -> None:
    """``lib/gleifDataQuality.ts`` repeats the heading and the last sentence."""
    ts = (Path(__file__).resolve().parents[2] / "frontend/src/lib/gleifDataQuality.ts").read_text(
        encoding="utf-8"
    )
    assert f'GLEIF_DQ_HEADING = "{dq.HEADING}"' in ts
    assert f'GLEIF_DQ_NOT_ENTITY = "{dq.NOT_ENTITY}"' in ts
