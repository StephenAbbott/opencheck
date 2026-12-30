"""``REGISTERED_OFFICE_DEFAULT_ADDRESS`` — a context observation on a UK company
(the default-address ticket, 30 Dec 2026).

The registrar of companies may move a company's registered office to a default
address when satisfied that the office is not an appropriate address (the
Registered Office Address (Rectification of Register) Regulations 2024, SI
2024/233). The company must then give a new address within 28 days (reg. 20),
and may be struck off if it does not (reg. 22). This module reads the Companies
House profile OpenCheck already fetches; there is no extra call and no bulk
file.

Decisions (Stephen, 30 Dec 2026, on the ticket "Context signal: Companies House
default address"):

* **Context only, never a risk finding.** It is not proof of wrongdoing: a
  company can lose its address provider or miss a letter.
* **A watched company that gains it is a recheck**, the one context code that
  is, because the company may be struck off soon afterwards.
* **The company's own office only.** Officers and people with significant
  control can be moved to a default *service* address under separate rules;
  that does not fire this.

What was measured: 30,682 of the companies in the 30 Dec 2026 bulk file are at
one of the three addresses, 79% of them with a proposal to strike off, and 25
hold an ISSUED LEI. Every one of nine live records read that day also carried
``registered_office_is_in_dispute: true``. That flag is kept as evidence and is
never the trigger: what else sets it is not documented.

The sentence states where the office is and what the address is for. It does not
say when the office was moved unless the filing history carries the registrar's
entry (``default-companies-house-registered-office-address-applied``), which
none of those nine histories did.
"""

from __future__ import annotations

import re
from typing import Any

from .ui_dates import ui_date

#: The three default addresses, by PO box and postcode (the Registrar's Rules,
#: Volume 6, in force 4 March 2024). The registrar can change them.
#: https://assets.publishing.service.gov.uk/media/6925c5422945773cf12dd069/Registrar_s_Rules___Volume_6-_Nomination_of_Default_Address.pdf
DEFAULT_ADDRESSES: dict[str, str] = {
    "CF14 8LH": "4385",  # England and Wales: Cardiff
    "EH7 9HR": "24238",  # Scotland: Edinburgh
    "BT1 9DY": "2381",  # Northern Ireland: Belfast
}

LAW_URL = "https://www.legislation.gov.uk/uksi/2024/233/contents/made"

#: Companies House writes "06017787 - COMPANIES HOUSE DEFAULT ADDRESS".
_WORDS = re.compile(r"\bcompanies\s+house\s+default\s+address\b", re.IGNORECASE)

#: The register's closed states: a company that has ended has no office to move.
_ENDED = frozenset({"dissolved", "converted-closed", "closed", "removed"})

_FILING_DESCRIPTION = "default-companies-house-registered-office-address-applied"

_ADDRESS_FIELDS = (
    "care_of",
    "po_box",
    "premises",
    "address_line_1",
    "address_line_2",
    "locality",
    "region",
    "postal_code",
    "country",
)


def _joined(address: dict[str, Any]) -> str:
    return ", ".join(str(address[f]).strip() for f in _ADDRESS_FIELDS if address.get(f))


def is_default_address(address: Any) -> bool:
    """Whether *address* (a Companies House address block) is a default one.

    By the register's words, or by the PO box **and** the postcode together. A
    postcode alone is never enough: a default postcode is Companies House's,
    but its neighbours are ordinary businesses.
    """
    if not isinstance(address, dict):
        return False
    text = _joined(address)
    if _WORDS.search(text):
        return True
    postcode = re.sub(r"\s+", "", str(address.get("postal_code") or "")).upper()
    for code, box in DEFAULT_ADDRESSES.items():
        if postcode != code.replace(" ", ""):
            continue
        if str(address.get("po_box") or "").strip() == box:
            return True
        return re.search(rf"\bp\.?\s*o\.?\s*box:?\s*{box}\b", text, re.IGNORECASE) is not None
    return False


def at_default_address(profile: Any) -> bool:
    """A company that has not ended, with its registered office at a default address."""
    if not isinstance(profile, dict):
        return False
    if str(profile.get("company_status") or "").strip().lower() in _ENDED:
        return False
    return is_default_address(profile.get("registered_office_address"))


def _moved_on(raw: dict[str, Any]) -> str | None:
    """The latest date the filing history gives for the move, if it gives one."""
    dates = []
    for filing in (raw.get("filing_history") or {}).get("items") or []:
        if isinstance(filing, dict) and filing.get("description") == _FILING_DESCRIPTION:
            values = filing.get("description_values") or {}
            day = str(values.get("change_date") or filing.get("date") or "")[:10]
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                dates.append(day)
    return max(dates, default=None)


def facts(raw: dict[str, Any], bods: list[dict[str, Any]]) -> tuple[str, dict[str, Any]] | None:
    """``(summary, evidence)`` for the signal, or ``None`` when it does not apply."""
    profile = raw.get("profile") or {}
    if not at_default_address(profile):
        return None
    number = str(raw.get("company_number") or profile.get("company_number") or "").strip()
    name = str(profile.get("company_name") or "").strip() or f"Company {number}"
    moved_on = _moved_on(raw)
    strike_off = profile.get("company_status_detail") == "active-proposal-to-strike-off"

    text = (
        f"The registered office of {name} is Companies House's own default address. "
        "The registrar moves a company there when satisfied that the address it gave "
        "was not appropriate, and the company must then provide a new one."
    )
    if moved_on:
        text += f" The register dates the move {ui_date(moved_on)}."
    if strike_off:
        text += " The register also shows an active proposal to strike the company off."

    evidence: dict[str, Any] = {
        "company_number": number,
        "registered_office": _joined(profile["registered_office_address"]),
        "proposal_to_strike_off": strike_off,
        "law_url": LAW_URL,
    }
    if isinstance(profile.get("registered_office_is_in_dispute"), bool):
        evidence["registered_office_is_in_dispute"] = profile["registered_office_is_in_dispute"]
    if moved_on:
        evidence["moved_on"] = moved_on
    statement_id = _subject_statement_id(number, bods)
    if statement_id:
        evidence["statement_id"] = statement_id
    return text, evidence


def _subject_statement_id(number: str, bods: list[dict[str, Any]]) -> str | None:
    for stmt in bods:
        if not isinstance(stmt, dict) or stmt.get("recordType") != "entity":
            continue
        for identifier in (stmt.get("recordDetails") or {}).get("identifiers") or []:
            if (
                isinstance(identifier, dict)
                and identifier.get("scheme") == "GB-COH"
                and str(identifier.get("id") or "").strip().upper() == number.upper()
            ):
                return stmt.get("statementId")
    return None
