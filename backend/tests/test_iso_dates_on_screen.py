"""No reader-facing sentence carries a YYYY-MM-DD (the 30 Nov 2026 ISO-dates ticket).

The weekly production explorer found "On the register since 2014-05-20"
(KBO), "register of 2024-12-31" (MEIP), "LEI first registered 2026-11-09" and
"Rendered as of 2026-11-30" (entity pages) and "Entry source: Electronic
submission, 2020-12-18" (an Estonian interest's details, in the reports).
The house form is "16 Sept 2026" (`opencheck.ui_dates`).

BODS keeps the register's ISO day in `details`: only the reading is reworded.
"""

from __future__ import annotations

import re

from fastapi.testclient import TestClient

from opencheck.findings import clauses_to_sentence
from opencheck.reporting.diagram import _row_interest
from opencheck.ui_dates import ui_dates_in
from tests.test_entity_pages import ACME_LEI, client, db_path  # noqa: F401 — fixtures

ISO_DAY = re.compile(r"(?<![\w/.-])\d{4}-\d{2}-\d{2}(?![\w/-])")


def test_ui_dates_in_rewords_days_and_leaves_identifiers_alone() -> None:
    assert ui_dates_in("Entry source: Electronic submission, 2020-12-18") == (
        "Entry source: Electronic submission, 18 Dec 2020"
    )
    assert ui_dates_in("from 2026-03-09 to 2026-09-16.") == "from 9 Mar 2026 to 16 Sept 2026."
    assert ui_dates_in("at 2026-11-30T09:00:00Z") == "at 30 Nov 2026"
    # Prozorro's contract id and a file number built on a date keep their digits.
    assert ui_dates_in("UA-2026-11-20-001568-a-c1") == "UA-2026-11-20-001568-a-c1"
    assert ui_dates_in("ref 12/2026-11-20") == "ref 12/2026-11-20"
    assert ui_dates_in("not a day 2026-13-45") == "not a day 2026-13-45"
    assert ui_dates_in(None) == ""


def test_every_finding_sentence_reads_its_dates_in_words() -> None:
    """`clauses_to_sentence` is the one place every finding template ends,
    so a template that passes a register's ISO day still reads in words."""
    s = clauses_to_sentence(["On the register since 2014-05-20", "register of 2024-12-31"])
    assert s == "On the register since 20 May 2014, register of 31 Dec 2024."
    assert not ISO_DAY.search(s or "")


def test_the_report_table_rewords_details_but_bods_keeps_them() -> None:
    interest = {"type": "shareholding", "details": "Entry source: Electronic submission, 2020-12-18"}
    row = _row_interest([interest])
    assert "18 Dec 2020" in row and not ISO_DAY.search(row)
    assert interest["details"].endswith("2020-12-18")


def test_entity_page_dates_read_in_words(client: TestClient) -> None:
    body = client.get(f"/entity/{ACME_LEI}-acme-widgets-sons-ltd").text
    rendered = re.search(r"Rendered as of ([^<]+)\.", body)
    assert rendered and not ISO_DAY.search(rendered.group(1))
    dl = re.search(r"<dl>.*?</dl>", body, re.S)
    assert dl and "LEI first registered" in dl.group(0)
    assert not ISO_DAY.search(dl.group(0))
