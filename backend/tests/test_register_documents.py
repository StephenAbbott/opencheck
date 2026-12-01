"""Links to the registers' own documents on source cards (the "Link to
registers' own documents on source cards" ticket, 1 Dec 2026)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from opencheck.bods import ch_filings
from opencheck.mcp.shaping import _sources_summary
from opencheck.routers.hit_builders import _bh_borme, _bh_brreg, _bh_companies_house, _hit
from opencheck.sources import REGISTRY, borme, brreg_accounts
from opencheck.sources.documents import (
    DOCUMENT_HOSTS,
    KIND_WORDS,
    MAX_DOCUMENTS,
    DocumentRejected,
    make_document,
)

FRONTEND = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "registerDocuments.ts"
CH_SITE = "https://find-and-update.company-information.service.gov.uk"


class _Ctx:
    legal_name = "EXAMPLE"


# --- the model ---------------------------------------------------------------


def test_only_the_registers_own_https_urls_are_accepted() -> None:
    ok = make_document("brreg", title="x", kind="accounts", url="https://data.brreg.no/a")
    assert ok.access == "open"
    for url in ("http://data.brreg.no/a", "https://example.com/a", "https://data.brreg.no.evil.com/a", ""):
        with pytest.raises(DocumentRejected):
            make_document("brreg", title="x", kind="accounts", url=url)
    with pytest.raises(DocumentRejected):
        make_document("opensanctions", title="x", kind="filing", url="https://data.brreg.no/a")


def test_every_source_with_document_hosts_is_registered() -> None:
    assert set(DOCUMENT_HOSTS) <= set(REGISTRY)


def test_the_frontend_kind_words_match() -> None:
    text = FRONTEND.read_text(encoding="utf-8")
    block = text[text.index("export const KIND_WORDS"):]
    block = block[: block.index("};")]
    words = dict(re.findall(r"(\w+): \"([^\"]+)\"", block))
    assert words == KIND_WORDS


def test_a_hit_carries_ten_newest_first_and_counts_the_rest() -> None:
    docs = [
        make_document("borme", title=f"act {i}", kind="gazette_notice",
                      url=f"https://www.boe.es/{i}.pdf", date=f"2024-01-{i + 1:02d}")
        for i in range(14)
    ] + [make_document("borme", title="undated", kind="filing", url="https://www.boe.es/u.pdf")]
    hit = _hit("borme", "M-1", name="X", summary="ES", identifiers={}, raw={}, documents=docs)
    assert len(hit.documents) == MAX_DOCUMENTS
    assert hit.documents_total == 15
    assert hit.documents[0].date == "2024-01-14"
    assert [d.date for d in hit.documents] == sorted((d.date for d in hit.documents), reverse=True)
    dumped = hit.model_dump()
    assert dumped["documents"][0]["url"] == "https://www.boe.es/13.pdf"


def test_a_hit_without_documents_is_unchanged() -> None:
    hit = _hit("kvk", "1", name="X", summary="KvK 1", identifiers={}, raw={})
    assert hit.documents == [] and hit.documents_total == 0


# --- Brreg -------------------------------------------------------------------


def test_brreg_lists_the_accounts_pdf_only_when_the_register_holds_one() -> None:
    pdf = brreg_accounts.pdf_url("923609016", 2025)
    accounts = {"status": "filed", "year": 2025, "pdf_url": pdf}
    hit = _bh_brreg({"entity": {"navn": "EQUINOR ASA"}, "accounts": accounts}, "923609016", _Ctx())
    assert [(d.kind, d.url, d.format) for d in hit.documents] == [("accounts", pdf, "pdf")]
    assert hit.documents[0].title == "Annual accounts 2025 (årsregnskap)"
    assert brreg_accounts.documents({"status": "filed", "pdf_url": None}) == []
    assert brreg_accounts.documents(None) == []


# --- BORME -------------------------------------------------------------------


def test_borme_lists_each_acts_signed_pdf_newest_first() -> None:
    bundle = {
        "sheet": "M-694405",
        "name": "EJEMPLO SL",
        "events": [
            {"date": "2021-02-01", "published": "2021-02-03", "act": 51, "doc": "BORME-A-2021-22-28",
             "kinds": ["constitution"]},
            {"date": "2024-03-10", "published": "2024-03-12", "act": 1234, "doc": "BORME-A-2024-50-28",
             "kinds": ["appointed", "ceased", "other"]},
            {"date": "2024-05-01", "published": None, "act": 9, "doc": "X", "kinds": []},
        ],
    }
    docs = borme.documents(bundle)
    assert [d.url for d in docs] == [
        "https://www.boe.es/borme/dias/2024/03/12/pdfs/BORME-A-2024-50-28.pdf",
        "https://www.boe.es/borme/dias/2021/02/03/pdfs/BORME-A-2021-22-28.pdf",
    ]
    assert docs[0].title == "BORME act 1234: Officers appointed; Officers ceased or resigned"
    assert docs[0].kind == "gazette_notice" and docs[0].date == "2024-03-12"
    hit = _bh_borme(bundle, "M-694405", _Ctx())
    assert hit.documents_total == 2


def test_a_borme_note_card_links_nothing() -> None:
    hit = _bh_borme({"not_found": True, "is_stub": True}, "X", _Ctx())
    assert hit.documents == []


# --- Companies House -----------------------------------------------------------


def _filing(category: str, form: str, day: str, tx: str, *, document: bool = True, **values: str) -> dict:
    return {
        "category": category,
        "type": form,
        "date": day,
        "transaction_id": tx,
        "description_values": values,
        "links": {"document_metadata": f"https://document-api/{tx}"} if document else {},
    }


HISTORY = {
    "filing_history_status": "filing-history-available",
    "total_count": 7,
    "items": [
        _filing("accounts", "AA", "2025-03-12", "TXA2", made_up_date="2024-12-31"),
        _filing("accounts", "AA", "2024-03-14", "TXA1", made_up_date="2023-12-31"),
        _filing("confirmation-statement", "CS01", "2025-02-20", "TXC2", made_up_date="2025-02-10"),
        _filing("confirmation-statement", "CS01", "2024-02-20", "TXC1", made_up_date="2024-02-10"),
        _filing("persons-with-significant-control", "PSC02", "2023-06-01", "TXP1"),
        _filing("incorporation", "NEWINC", "2001-05-01", "TXI1"),
        _filing("persons-with-significant-control", "PSC07", "2022-01-01", "TXP0", document=False),
    ],
}


def test_companies_house_lists_the_latest_accounts_return_incorporation_and_psc_filings() -> None:
    docs = ch_filings.documents("04366849", HISTORY)
    by_kind = {d.kind: d for d in docs}
    assert set(by_kind) == {"accounts", "annual_return", "incorporation", "ownership_filing"}
    assert by_kind["accounts"].title == "Accounts made up to 2024-12-31 (AA)"
    assert by_kind["accounts"].date == "2025-03-12"
    assert by_kind["accounts"].url == (
        f"{CH_SITE}/company/04366849/filing-history/TXA2/document?format=pdf&download=0"
    )
    assert by_kind["annual_return"].title == "Confirmation statement made up to 2025-02-10 (CS01)"
    assert by_kind["ownership_filing"].title == "PSC filing (PSC02)"
    # A filing with no document is not listed.
    assert all("TXP0" not in d.url for d in docs)


def test_companies_house_lists_nothing_without_a_history() -> None:
    assert ch_filings.documents("04366849", None) == []
    assert ch_filings.documents("04366849", {"items": [], "opencheck_unavailable": "HTTP 503"}) == []


def test_the_companies_house_hit_carries_the_documents() -> None:
    bundle = {"company_number": "04366849", "profile": {"company_name": "SHELL PLC"}, "filing_history": HISTORY}
    hit = _bh_companies_house(bundle, "04366849", _Ctx())
    assert hit.documents_total == 4
    assert hit.documents[0].kind == "accounts"


def test_the_subject_reads_its_accounts_in_the_same_filing_history_call() -> None:
    assert ch_filings.DOCUMENT_CATEGORIES.split(",")[0] == "accounts"
    assert set(ch_filings.FILING_CATEGORIES.split(",")) < set(ch_filings.DOCUMENT_CATEGORIES.split(","))


# --- carried on --------------------------------------------------------------


def test_the_mcp_source_row_carries_the_documents() -> None:
    bundle = {"company_number": "04366849", "profile": {"company_name": "SHELL PLC"}, "filing_history": HISTORY}
    hit = _bh_companies_house(bundle, "04366849", _Ctx())
    row = next(r for r in _sources_summary([hit], {}, ["companies_house"]) if r["id"] == "companies_house")
    assert row["documents_total"] == 4
    assert row["documents"][0]["url"].startswith(CH_SITE)
    other = _hit("kvk", "1", name="X", summary="KvK 1", identifiers={}, raw={})
    row = next(r for r in _sources_summary([other], {}) if r["id"] == "kvk")
    assert "documents" not in row


def test_the_reports_link_the_documents() -> None:
    from opencheck.reporting import html_report, markdown_report

    bundle = {"company_number": "04366849", "profile": {"company_name": "SHELL PLC"}, "filing_history": HISTORY}
    hit = _bh_companies_house(bundle, "04366849", _Ctx()).model_dump(mode="json")
    hit["is_stub"] = False
    report = {"hits": [hit]}
    md = "\n".join(markdown_report._sources_found(report))
    assert "The register's own documents" in md
    assert f"]({CH_SITE}/company/04366849/filing-history/TXA2/document?format=pdf&download=0)" in md
    html = html_report._sources_found(report)
    assert "TXA2/document" in html and "register’s own documents" in html
