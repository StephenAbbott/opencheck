"""National ownership thresholds for countries with no register-keyed regime."""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pytest

from opencheck import owners as O
from opencheck.bods.bo_regimes import REGIMES
from opencheck.bods.national_thresholds import (
    EU_MEMBERS,
    NATIONAL_THRESHOLDS,
    render_markdown,
)
from opencheck.knowability import JURISDICTIONS

BEFORE, FROM = "2027-07-09", "2027-07-10"


def test_every_eu_state_has_a_rule_of_its_own_until_the_amlr_applies():
    assert len(EU_MEMBERS) == 27
    for code in EU_MEMBERS:
        assert O.resolve_rule(code, on=BEFORE).basis == "national", code


def test_no_country_is_recorded_in_both_tables():
    """Two rows for one country could disagree; the register's regime wins."""
    with_regime = {r.jurisdiction_code for r in REGIMES.values()
                   if r.regime_kind == "bo_register" and r.threshold_value is not None}
    assert not with_regime & NATIONAL_THRESHOLDS.keys()


@pytest.mark.parametrize("code", sorted(NATIONAL_THRESHOLDS))
def test_a_holder_at_exactly_25_is_on_the_side_the_law_puts_them(code):
    at_least = code in {"HU", "CH"}
    rule = O.resolve_rule(code, rule="national", on=BEFORE)
    assert rule.passes(25.0) is at_least
    assert rule.passes(25.01) and not rule.passes(24.99)


@pytest.mark.parametrize("row", NATIONAL_THRESHOLDS.values(), ids=lambda r: r.code)
def test_a_row_carries_its_source_and_a_date(row):
    assert row.operator in (">", ">=") and row.value == 25.0
    assert row.provision and row.url.startswith("https://")
    assert re.search(r"25|twenty-five|vingt-cinq|huszonöt|είκοσι πέντε", row.wording)
    assert date.fromisoformat(row.last_verified)


@pytest.mark.parametrize("code", ["DE", "HU", "EE", "SK", "FR"])
def test_the_amlr_replaces_an_eu_states_rule_on_10_july_2027(code):
    assert O.resolve_rule(code, on=BEFORE).basis == "national"
    after = O.resolve_rule(code, on=FROM)
    assert (after.operator, after.threshold, after.basis) == (">=", 25.0, "amlr")
    assert O.resolve_rule(code, 10, on=FROM).basis == "caller"


@pytest.mark.parametrize("code", ["NO", "CH", "GB", "UA"])
def test_the_date_changes_nothing_outside_the_eu(code):
    assert O.resolve_rule(code, on=FROM) == O.resolve_rule(code, on=BEFORE)
    assert O.resolve_rule(code, on=FROM).basis == "national"


def test_a_subdivision_reads_its_countrys_rule():
    assert O.resolve_rule("es-md", on=BEFORE) == O.resolve_rule("ES", on=BEFORE)


def test_the_access_table_does_not_say_the_opposite():
    """Where the synced access table quotes a threshold too, "at least" and
    "more than" must agree with the operator applied."""
    checked = 0
    for code, row in NATIONAL_THRESHOLDS.items():
        j = JURISDICTIONS.get(code)
        wording = (j.bo_register.threshold_wording or "").lower() if j else ""
        now = wording.split("from 10 july 2027")[0]
        if now:
            checked += 1
            assert ("more than" in now) == (row.operator == ">"), (code, wording)
    assert checked


def test_the_docs_page_is_current():
    page = Path(__file__).resolve().parents[2] / "docs" / "national-thresholds.md"
    assert page.read_text(encoding="utf-8") == render_markdown(), (
        "run python3 backend/scripts/generate_national_thresholds_doc.py")
