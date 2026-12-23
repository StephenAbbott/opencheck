"""GLEIF data quality checks on the LEI record — the facts GLEIF already publishes.

The "GLEIF data quality checks" ticket (Notion "Check GLEIF's MCP server
updates (December 2026)", design decided 10 Dec 2026). GLEIF's Data Quality
MCP server gives per-LEI results (each policy criterion with its reason and
first-failed date, failed checks, challenges), but whether OpenCheck may call
it server-side is still a question to GLEIF. Two of its facts need no server:
every Level 1 record — live API, Golden Copy mirror, snapshot — carries them.

* ``conformityFlag`` — GLEIF's Policy Conformity Flag: CONFORMING,
  NON_CONFORMING or NOT_APPLICABLE. It combines two criteria of the
  Regulatory Oversight Committee's policy: the LEI is renewed (registration
  status) and the record reports its parents or a reporting exception with a
  valid reason. The flag on the record does not say which criterion failed.
* ``registration.corroborationLevel`` — how far the issuer checked the
  record against an authoritative source: FULLY_CORROBORATED,
  PARTIALLY_CORROBORATED or ENTITY_SUPPLIED_ONLY.

Rules (Stephen, 10 Dec 2026), each one a decision:

* **Labelled "GLEIF data quality checks"** on the GLEIF source card: one
  summary chip that opens on press (Option C of the mockups).
* **Green met, amber not met, grey neutral — never the risk tier.** These
  describe the LEI record, not the company (the Phase 242 rule), so nothing
  here reaches ``risk.py``, the verdict or a signal count, and
  :data:`BANNED_WORDS` keeps the sentences from implying it.
* **Never guess which criterion failed.** A LAPSED LEI fails the renewal
  criterion by definition, and the sentence says so; whether parent reporting
  is also not met is left unsaid until GLEIF's per-criterion result is read.
* **Absence is not conformity.** A record with neither field gives ``None``.

BODS: one ``commenting`` annotation on OpenCheck's own GLEIF entity statement
(``listing.own_gleif_target``), targeting ``/recordDetails``, with the two
values in the ``gleifDataQuality`` extension property — applied in
``fold_lookup_events`` from the frozen ``subject_profile``, so a saved report
exports what GLEIF recorded on the day of the run.
"""

from __future__ import annotations

import copy
from typing import Any

#: Words the sentences must never contain: these are facts about how an LEI
#: record is kept, and each of these would turn them into a judgement.
BANNED_WORDS: tuple[str, ...] = (
    "risk", "suspicious", "invalid", "non-compliant", "noncompliant",
    "red flag", "warning", "fail", "bad",
)

#: The heading the card and the report use (Stephen, 10 Dec 2026).
HEADING = "GLEIF data quality checks"

#: GLEIF's own explanation of the conformity flag.
#: Checked live 10 Dec 2026.
CONFORMITY_URL = "https://www.gleif.org/en/lei-data/access-and-use-lei-data/policy-conformity-flag"

#: The extension property carrying the values on the annotation.
EXTENSION = "gleifDataQuality"

CONFORMITY_VALUES = ("CONFORMING", "NON_CONFORMING", "NOT_APPLICABLE")
CORROBORATION_VALUES = ("FULLY_CORROBORATED", "PARTIALLY_CORROBORATED", "ENTITY_SUPPLIED_ONLY")

#: Chip tone per conformity value: ok = met, warn = not met, neutral = no
#: judgement. Never "risk".
CONFORMITY_TONE: dict[str, str] = {
    "CONFORMING": "ok",
    "NON_CONFORMING": "warn",
    "NOT_APPLICABLE": "neutral",
}

#: The chip's words per conformity value.
CONFORMITY_CHIP: dict[str, str] = {
    "CONFORMING": "Meets GLEIF policy",
    "NON_CONFORMING": "Does not meet GLEIF policy",
    "NOT_APPLICABLE": "GLEIF policy does not apply",
}

#: The sentence per conformity value. NON_CONFORMING gains a clause for a
#: lapsed LEI in :func:`conformity_sentence`.
CONFORMITY_SENTENCE: dict[str, str] = {
    "CONFORMING": (
        "GLEIF's conformity flag reads conforming: the LEI is renewed and the record "
        "reports its parents, or a reporting exception with a valid reason, as GLEIF's "
        "policy asks."
    ),
    "NON_CONFORMING": (
        "GLEIF's conformity flag reads non-conforming: the record does not meet GLEIF's "
        "policy on renewal, on reporting its parents, or both."
    ),
    "NOT_APPLICABLE": (
        "GLEIF's conformity flag reads not applicable: GLEIF does not apply its renewal "
        "and parent reporting policy to this record."
    ),
}

#: Corroboration: words and tone. Partial and entity-supplied are neutral
#: facts, not "not met" — the policy does not require full corroboration.
CORROBORATION_LABEL: dict[str, str] = {
    "FULLY_CORROBORATED": "Fully corroborated",
    "PARTIALLY_CORROBORATED": "Partly corroborated",
    "ENTITY_SUPPLIED_ONLY": "Entity-supplied only",
}
CORROBORATION_TONE: dict[str, str] = {
    "FULLY_CORROBORATED": "ok",
    "PARTIALLY_CORROBORATED": "neutral",
    "ENTITY_SUPPLIED_ONLY": "neutral",
}
CORROBORATION_SENTENCE: dict[str, str] = {
    "FULLY_CORROBORATED": (
        "The LEI issuer checked the record's reference data against an "
        "authoritative source, such as the company register."
    ),
    "PARTIALLY_CORROBORATED": (
        "The LEI issuer checked part of the record's reference data against an "
        "authoritative source."
    ),
    "ENTITY_SUPPLIED_ONLY": (
        "The record's reference data is as the company supplied it; the LEI issuer "
        "did not check it against an authoritative source."
    ),
}

#: Always the last sentence: the distinction the Phase 242 line also makes.
NOT_ENTITY = "These checks describe the LEI record, not the company."


def _norm(value: Any, allowed: tuple[str, ...]) -> str | None:
    raw = str(value or "").strip().upper()
    return raw if raw in allowed else None


def from_gleif_record(record: dict[str, Any] | None) -> dict[str, Any] | None:
    """The ``data_quality`` payload from a GLEIF ``lei-records`` resource, or None.

    Shape::

        {"conformity_flag": "NON_CONFORMING", "corroboration_level": "FULLY_CORROBORATED",
         "registration_status": "LAPSED", "tone": "warn",
         "chip": "Does not meet GLEIF policy · LEI renewal",
         "sentences": ["GLEIF's conformity flag reads non-conforming: ...", ...],
         "source_id": "gleif"}

    An unknown value is dropped rather than shown, so a new GLEIF code
    renders nothing until it is worded here.
    """
    attrs = (record or {}).get("attributes") or {}
    reg = attrs.get("registration") or {}
    flag = _norm(attrs.get("conformityFlag"), CONFORMITY_VALUES)
    corroboration = _norm(reg.get("corroborationLevel"), CORROBORATION_VALUES)
    if flag is None and corroboration is None:
        return None
    status = str(reg.get("status") or "").strip().upper() or None
    out: dict[str, Any] = {
        "conformity_flag": flag,
        "corroboration_level": corroboration,
        "registration_status": status,
        "source_id": "gleif",
    }
    out["tone"] = tone(out)
    out["chip"] = chip(out)
    out["sentences"] = sentences(out)
    return out


def renewal_not_met(dq: dict[str, Any] | None) -> bool:
    """True when the one criterion we can name is not met: a LAPSED LEI."""
    if not dq:
        return False
    return (
        dq.get("conformity_flag") == "NON_CONFORMING"
        and dq.get("registration_status") == "LAPSED"
    )


def tone(dq: dict[str, Any] | None) -> str:
    """The summary chip's tone: the conformity flag's, else corroboration's."""
    if not dq:
        return "neutral"
    flag = dq.get("conformity_flag")
    if flag:
        return CONFORMITY_TONE[flag]
    level = dq.get("corroboration_level")
    return CORROBORATION_TONE.get(level or "", "neutral")


def chip(dq: dict[str, Any] | None) -> str | None:
    """The summary chip's words: "Meets GLEIF policy · fully corroborated"."""
    if not dq:
        return None
    flag = dq.get("conformity_flag")
    level = dq.get("corroboration_level")
    parts: list[str] = []
    if flag:
        word = CONFORMITY_CHIP[flag]
        if renewal_not_met(dq):
            word += " · LEI renewal"
        parts.append(word)
    if level:
        label = CORROBORATION_LABEL[level]
        parts.append(label.lower() if parts else label)
    return " · ".join(parts) or None


def conformity_sentence(dq: dict[str, Any]) -> str | None:
    flag = dq.get("conformity_flag")
    if not flag:
        return None
    text = CONFORMITY_SENTENCE[flag]
    if renewal_not_met(dq):
        text += (
            " The LEI has lapsed, so the renewal part is not met; whether parent "
            "reporting is also not met is not stated on the record."
        )
    return text


def sentences(dq: dict[str, Any] | None) -> list[str]:
    """The sentences behind the chip, in order, ending on :data:`NOT_ENTITY`."""
    if not dq:
        return []
    out: list[str] = []
    first = conformity_sentence(dq)
    if first:
        out.append(first)
    level = dq.get("corroboration_level")
    if level:
        out.append(CORROBORATION_SENTENCE[level])
    out.append(NOT_ENTITY)
    return out


def report_value(report: dict[str, Any] | None) -> str | None:
    """The identifiers-table value for the PDF/HTML and Markdown reports.

    Read from the frozen ``subject_profile.lei_registration.data_quality`` —
    never re-fetched, so a saved report states what GLEIF recorded that day.
    """
    profile = (report or {}).get("subject_profile") or {}
    reg = profile.get("lei_registration") if isinstance(profile, dict) else None
    dq = reg.get("data_quality") if isinstance(reg, dict) else None
    if not isinstance(dq, dict):
        return None
    lines = dq.get("sentences") or sentences(dq)
    return " ".join(lines) or None


def annotation(dq: dict[str, Any]) -> dict[str, Any]:
    """The ``commenting`` annotation for OpenCheck's own GLEIF statement."""
    from . import instance as _instance

    values: dict[str, Any] = {}
    if dq.get("conformity_flag"):
        values["conformityFlag"] = dq["conformity_flag"]
    if dq.get("corroboration_level"):
        values["corroborationLevel"] = dq["corroboration_level"]
    return {
        "statementPointerTarget": "/recordDetails",
        "motivation": "commenting",
        "description": f"{HEADING}, added by OpenCheck from GLEIF's record: "
        + " ".join(dq.get("sentences") or sentences(dq)),
        "url": CONFORMITY_URL,
        "createdBy": _instance.party(),
        EXTENSION: values,
    }


def apply_to_bods(
    bods: list[dict[str, Any]], lei: str | None, subject_profile: dict[str, Any] | None
) -> list[dict[str, Any]]:
    """*bods* with the annotation on OpenCheck's own GLEIF entity statement for
    *lei* (``listing.own_gleif_target`` — never another publisher's statement,
    no fallback). Copied, never mutated; unchanged when the frozen profile
    carries no data quality payload."""
    from .listing import own_gleif_target

    reg = (subject_profile or {}).get("lei_registration")
    dq = reg.get("data_quality") if isinstance(reg, dict) else None
    if not isinstance(dq, dict):
        return bods
    idx = own_gleif_target(bods, lei)
    if idx is None:
        return bods
    stmt = copy.deepcopy(bods[idx])
    stmt["annotations"] = [*(stmt.get("annotations") or []), annotation(dq)]
    out = list(bods)
    out[idx] = stmt
    return out
