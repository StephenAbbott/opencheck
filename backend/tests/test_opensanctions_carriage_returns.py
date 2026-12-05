"""OpenSanctions passes a source's ``\\r`` / ``\\r\\n`` through from 15 Dec 2026.

Before that date its loader turned them into ``\\n``; afterwards they reach the
published data in ``position``, ``reason``, ``summary``, ``notes`` and others
(technical updates for December 2026). The three places OpenCheck carries one
of those fields into what a reader sees keep it on one line: a line break in a
signal summary breaks the Markdown and PDF report tables.
"""

from __future__ import annotations

from opencheck.cross_check import _ep_finding
from opencheck.debarment import debarment_terms, terms_summary
from opencheck.pep_merge import record_positions
from opencheck.sources.base import SourceHit


def test_the_everypolitician_finding_keeps_a_position_on_one_line():
    hit = SourceHit(
        source_id="everypolitician",
        hit_id="Q1",
        kind="person",
        name="A Person",
        summary="",
        raw={"properties": {"position": ["Member of the\r\nRiksdag\r"]}},
    )
    assert _ep_finding(hit) == "PEP (Member of the Riksdag)"


def test_a_flat_position_is_read_on_one_line():
    entity = {"properties": {"position": ["Chairman,\r\nEQUINOR ASA (2013-2020)"]}}
    assert [p["name"] for p in record_positions(entity)] == [
        "Chairman, EQUINOR ASA (2013-2020)"
    ]


def test_a_debarment_reason_is_kept_on_one_line_in_the_evidence():
    entity = {
        "properties": {
            "topics": ["debarment"],
            "sanctions": [
                {
                    "datasets": ["adb_sanctions"],
                    "properties": {
                        "authority": ["Asian Development Bank"],
                        "reason": ["Fraudulent practice\r\nin a tender\r"],
                        "startDate": ["2024-03-01"],
                    },
                }
            ],
        }
    }
    terms = debarment_terms(entity, today="2026-12-15")
    assert terms[0]["reason"] == "Fraudulent practice in a tender"
    assert "\r" not in terms_summary(terms) and "\n" not in terms_summary(terms)
