"""A registered office at Companies House's default address: the context signal,
the card sentence and the export note (the default-address ticket, 30 Dec 2026).

The address shapes are ones the register published on 30 Dec 2026; the
companies are invented. Decisions pinned here: context, never a finding; never
on the postcode alone; never on an officer's or PSC's service address; the
sentence dates the move only when the filing history does.
"""

from __future__ import annotations

import pytest

from opencheck import default_address, risk
from opencheck.bods import map_companies_house, validate_shape
from opencheck.bods.annotations import validate_all
from opencheck.findings import MAX_FINDING_CHARS, finding_companies_house
from opencheck.signal_tally import tally
from opencheck.watchlist import SIGNAL_RULES_CHANGED

from .test_ch_identity_verification import _bundle, _officer, _psc

CODE = risk.REGISTERED_OFFICE_DEFAULT_ADDRESS


def _default(number: str = "04366849", box: str = "4385", town: str = "Cardiff", code: str = "CF14 8LH") -> dict:
    return {
        "address_line_1": f"{number} - COMPANIES HOUSE DEFAULT ADDRESS",
        "locality": town,
        "po_box": box,
        "postal_code": code,
    }


def _raw(address: dict | None, *, officers=None, pscs=None, **profile) -> dict:
    return _bundle(
        officers or [],
        pscs,
        profile={
            "company_name": "EXAMPLE LTD",
            "company_number": "04366849",
            "company_status": "active",
            "date_of_creation": "2018-12-14",
            "registered_office_address": address,
            **profile,
        },
    )


def _signals(raw: dict) -> list[risk.RiskSignal]:
    bods = list(map_companies_house(raw))
    return [s for s in risk.assess_bundle("companies_house", raw, bods, hit_id="04366849") if s.code == CODE]


@pytest.mark.parametrize(
    "address",
    [
        _default(),
        _default(box="24238", town="Edinburgh", code="EH7 9HR"),
        _default(box="2381", town="Belfast", code="BT1 9DY"),
        # the shapes that leave the PO box field empty
        {"address_line_1": "Companies House Po Box 4385", "address_line_2": "15672428: Companies House Default Address", "postal_code": "CF14 8LH"},
        {"address_line_1": "PO Box 24238 SC868288 - Companies House Default Address", "locality": "Edinburgh", "postal_code": "EH7 9HR"},
        {"address_line_1": "Example Ltd", "address_line_2": "Companies House PO Box 4385", "postal_code": "CF14 8LH"},
        {"po_box": "4385", "locality": "Cardiff", "postal_code": "cf148lh"},
    ],
)
def test_each_default_address_is_recognised(address: dict) -> None:
    assert default_address.is_default_address(address)
    assert len(_signals(_raw(address))) == 1


@pytest.mark.parametrize(
    "address",
    [
        None,
        {},
        # an ordinary business in the same part of Cardiff, or with that postcode
        {"address_line_1": "12 Crown Way", "locality": "Cardiff", "postal_code": "CF14 3UZ"},
        {"address_line_1": "1 Example Street", "locality": "Cardiff", "postal_code": "CF14 8LH"},
        # the box number at another town, and a longer box number
        {"po_box": "4385", "locality": "London", "postal_code": "EC1A 1AA"},
        {"address_line_1": "PO Box 43851", "locality": "Cardiff", "postal_code": "CF14 8LH"},
    ],
)
def test_an_ordinary_address_is_not(address: dict | None) -> None:
    assert not default_address.is_default_address(address)
    assert _signals(_raw(address)) == []


def test_it_is_context_and_never_counted_as_a_finding() -> None:
    raw = _raw(_default(), registered_office_is_in_dispute=True)
    (signal,) = _signals(raw)
    assert (signal.kind, signal.confidence, signal.source_id) == ("context", "high", "companies_house")
    counted = tally([signal.to_dict()])
    assert (counted.risk_codes, counted.context_codes) == ([], [CODE])
    assert signal.summary == (
        "The registered office of EXAMPLE LTD is Companies House's own default address. The registrar "
        "moves a company there when satisfied that the address it gave was not appropriate, and the "
        "company must then provide a new one."
    )
    entity = next(s for s in map_companies_house(raw) if s["recordType"] == "entity")
    assert signal.evidence == {
        "company_number": "04366849",
        "registered_office": "4385, 04366849 - COMPANIES HOUSE DEFAULT ADDRESS, Cardiff, CF14 8LH",
        "proposal_to_strike_off": False,
        "law_url": default_address.LAW_URL,
        "registered_office_is_in_dispute": True,
        "statement_id": entity["statementId"],
    }


def test_the_dispute_flag_alone_fires_nothing() -> None:
    raw = _raw({"address_line_1": "1 High Street", "postal_code": "EC1A 1AA"}, registered_office_is_in_dispute=True)
    assert _signals(raw) == []


def test_a_proposal_to_strike_off_is_added() -> None:
    (signal,) = _signals(_raw(_default(), company_status_detail="active-proposal-to-strike-off"))
    assert signal.summary.endswith("The register also shows an active proposal to strike the company off.")
    assert signal.evidence["proposal_to_strike_off"] is True


def test_the_move_is_dated_only_when_the_filing_history_dates_it() -> None:
    raw = _raw(_default())
    raw["filing_history"] = {
        "items": [
            {
                "type": "RP05",
                "category": "address",
                "date": "2025-02-14",
                "description": "default-companies-house-registered-office-address-applied",
                "description_values": {"change_date": "2025-02-13"},
            },
            {"type": "AD01", "category": "address", "date": "2026-01-01", "description": "change-registered-office-address-company-with-date-old-address-new-address"},
        ]
    }
    (signal,) = _signals(raw)
    assert signal.evidence["moved_on"] == "2025-02-13"
    assert "The register dates the move 13 Feb 2025." in signal.summary


@pytest.mark.parametrize("status", ["dissolved", "converted-closed", "closed", "removed"])
def test_a_company_that_has_ended_has_no_signal(status: str) -> None:
    assert _signals(_raw(_default(), company_status=status)) == []


def test_a_company_in_liquidation_still_has_it() -> None:
    assert len(_signals(_raw(_default(), company_status="liquidation"))) == 1


def test_an_officers_or_pscs_default_address_does_not_fire() -> None:
    officer = _officer("OWNER, Pat", "ofc-1", None, address=_default())
    psc = _psc("Mx Pat Owner", "etag-1", None, address=_default())
    raw = _raw({"address_line_1": "1 High Street", "postal_code": "EC1A 1AA"}, officers=[officer], pscs=[psc])
    assert _signals(raw) == []


def test_the_export_keeps_the_address_and_says_whose_it_is() -> None:
    bods = list(map_companies_house(_raw(_default())))
    entity = next(s for s in bods if s["recordType"] == "entity")
    assert "COMPANIES HOUSE DEFAULT ADDRESS" in entity["recordDetails"]["addresses"][0]["address"]
    (note,) = [a for a in entity["annotations"] if a["statementPointerTarget"] == "/recordDetails/addresses/0"]
    assert note["motivation"] == "commenting"
    assert "not an address the company gave" in note["description"]
    assert validate_all(bods) == []
    assert validate_shape(bods) == []

    ordinary = next(s for s in map_companies_house(_raw({"address_line_1": "1 High Street"})) if s["recordType"] == "entity")
    assert not [a for a in ordinary.get("annotations") or [] if "addresses" in a["statementPointerTarget"]]


def test_the_card_says_it_and_a_long_name_gives_way() -> None:
    office = "office at Companies House's default address"
    psc = {"name": "Pat Owner", "natures_of_control": ["ownership-of-shares-75-to-100-percent"]}
    assert finding_companies_house(_raw(_default(), pscs=[psc])) == (
        f"1 person with significant control on file, including Pat Owner with 75% to 100% of shares, {office}."
    )
    long = finding_companies_house(_raw(_default(), pscs=[{**psc, "name": "Pat Bartholomew Constantine Owner-Featherstonehaugh"}]))
    assert long == f"1 person with significant control on file, {office}."
    assert len(long) <= MAX_FINDING_CHARS
    assert office not in (finding_companies_house(_raw({"address_line_1": "1 High Street"}, pscs=[psc])) or "")


def test_a_watched_company_already_there_is_not_reported_as_news() -> None:
    assert CODE in SIGNAL_RULES_CHANGED[16]
