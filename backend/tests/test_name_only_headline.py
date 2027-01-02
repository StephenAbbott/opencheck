"""A name-only match never makes the headline (the name-only ticket, 2 Jan 2027).

Stephen's rule: any match where nothing but the name agrees is a lead, whatever
its score. It stays listed, counted under "to review" and exported. The four
companies on the ticket are here with the matches production returned for them
on that day, trimmed; so is MACPAC, where a country agrees as well as the name.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck import accuracy, joint_bo
from opencheck.signal_tally import tally
from opencheck.verdict import build_verdict, is_name_only_lead
from opencheck.watchlist import SIGNAL_RULES, SIGNAL_RULES_CHANGED

CLEAR = "No risk signals surfaced across the sources that answered."


def _match(code: str, name: str, matched: str, confidence: str = "medium", **evidence: Any) -> dict[str, Any]:
    return {
        "code": code, "kind": "risk", "confidence": confidence, "source_id": "opensanctions",
        "summary": f"Possible name match only: related party '{name}' …", "hit_id": matched,
        "evidence": {
            "subject_statement_id": f"s-{name}", "search_name": name, "matched_name": matched,
            "kind": "person", "corroboration": [], "name_match_only": True, **evidence,
        },
    }


@pytest.mark.parametrize(
    ("signals", "lead"),
    [
        pytest.param(
            [_match("RELATED_DEBARMENT", "WILLIAMS, David Michael", "David Michael Williams",
                    debarment_kinds=["health_programme"])],
            "A possible name-only debarment match on one related party is listed for review.",
            id="Jaguar Land Rover",
        ),
        pytest.param(
            [_match("RELATED_PEP", "GARY MOORE", "Garry Moore"),
             _match("RELATED_DEBARMENT", "GARY MOORE", "Gary C Moore", "low")],
            "A possible name-only PEP and debarment match on one related party is listed for review.",
            id="NatWest",
        ),
        pytest.param(
            [_match("RELATED_PEP", "GARCIA GARCIA ROSA MARIA", "MARÍA ROSA GARCÍA GARCÍA"),
             _match("RELATED_PEP", "SANTAMARIA MARTIN ANGELES", "JESUS ANGEL SANTAMARIA MARTINEZ",
                    "low", name_differs=True)],
            "Possible name-only PEP matches on 2 related parties are listed for review.",
            id="MAPFRE",
        ),
        pytest.param(
            [_match("RELATED_PEP", "Mario Aria", "Mario Arias", "low", name_differs=True)],
            "A possible name-only PEP match on one related party is listed for review.",
            id="Ostusemu",
        ),
    ],
)
def test_the_tickets_companies(signals: list[dict[str, Any]], lead: str) -> None:
    assert build_verdict(signals, []) == f"{CLEAR} {lead}"
    counted = tally(signals)
    assert counted.risk == 0 and counted.lead_parties >= 1


def test_a_country_in_common_is_more_than_the_name() -> None:
    """MACPAC LIMITED: the director and the Paradise Papers officer share a
    country, so the match stays in the headline, as "possible"."""
    signal = _match("OFFSHORE_LEAKS", "CHRISTOPHER JOHN KERSHAW", "CHRISTOPHER JOHN KERSHAW",
                    jurisdiction_gate={"status": "corroborated"})
    del signal["evidence"]["name_match_only"]  # ICIJ's person matches carry the gate
    assert not is_name_only_lead(signal)
    assert build_verdict([signal], []) == "The records show a possible appearance in offshore-leaks data."
    signal["evidence"]["jurisdiction_gate"]["status"] = "not_checked"
    assert is_name_only_lead(signal)


@pytest.mark.parametrize("confidence", ["high", "medium", "low"])
def test_the_score_does_not_matter(confidence: str) -> None:
    assert is_name_only_lead(_match("RELATED_SANCTIONED", "A B", "A B", confidence))
    assert not is_name_only_lead(
        _match("RELATED_SANCTIONED", "A B", "A B", confidence, name_match_only=False,
               corroboration=["birth_year"])
    )
    assert not is_name_only_lead(
        _match("RELATED_SANCTIONED", "A B", "A B", confidence, identifier_match=True)
    )


def test_the_company_and_a_related_party() -> None:
    own = _match("SANCTIONED", "ACME LLP", "ACME LLP", subject=True, kind="entity")
    signals = [own, _match("RELATED_PEP", "GARY MOORE", "Garry Moore")]
    assert build_verdict(signals, []) == (
        f"{CLEAR} Possible name-only sanctions and PEP matches on the company's "
        "own name and one related party are listed for review."
    )


def test_a_confirmed_match_still_leads_and_keeps_its_wording() -> None:
    confirmed = _match("RELATED_PEP", "Jo Bell", "Jo Bell", "high",
                       name_match_only=False, corroboration=["birth_year"])
    assert build_verdict([confirmed, _match("RELATED_PEP", "GARY MOORE", "Garry Moore")], []) == (
        "The records show a politically exposed person among the parties named."
    )


def test_what_else_reads_the_rule() -> None:
    # The co-owner note needs a PEP something besides the name confirms.
    assert not joint_bo._corroborated_pep(_match("RELATED_PEP", "A B", "A B"))  # noqa: SLF001
    assert "JOINT_BO_WITH_PEP" in SIGNAL_RULES_CHANGED[18] and SIGNAL_RULES >= 18
    # The accuracy test does not read a lead as something OpenCheck claims.
    fact = {"fact": "signal", "code": "RELATED_PEP"}
    payload = {"risk_signals": [_match("RELATED_PEP", "A B", "A B")]}
    assert accuracy._judge_claim(fact, payload) == (False, "not raised")  # noqa: SLF001
