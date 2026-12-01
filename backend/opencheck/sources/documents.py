"""Links to a register's own documents, carried on a source result.

Much of what a register holds about a company exists only inside documents —
filed accounts, a gazette's act, a confirmation statement. OpenCheck does not
read them, but it can say where they are (the "Link to registers' own
documents on source cards" ticket, 1 Dec 2026, after Topograph's
``availableDocuments``).

The rules, each enforced here or in the tests:

* **Linked, never fetched, never stored.** A document is a title, a kind, a
  date and the register's own URL, built from what the adapter already read.
  Nothing here makes a request.
* **Only the register's own URLs.** Each source names the hosts its documents
  live on (:data:`DOCUMENT_HOSTS`); :func:`make_document` refuses an ``http``
  URL or a host the source does not own, so a builder cannot link a third
  party.
* **Open documents only, for now.** ``access`` is ``open``; ``login`` and
  ``paid`` are reserved so a later source can say so instead of being left
  out.
* **Never in BODS.** The list rides on :class:`~opencheck.sources.base.SourceHit`
  and is frozen with the run (replay cache, saved reports). The BODS uses
  that predate it — BORME's ``source.url``, the Companies House filing
  annotations — are unchanged.
* **A cut is said.** At most :data:`MAX_DOCUMENTS` per result, newest first;
  ``documents_total`` on the hit says how many there were.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, Field

DocumentKind = Literal[
    "accounts",
    "annual_return",
    "incorporation",
    "articles",
    "extract",
    "gazette_notice",
    "ownership_filing",
    "filing",
]

#: The closed vocabulary of ``kind``, in the reader's words. Mirrored by
#: ``KIND_WORDS`` in ``frontend/src/lib/registerDocuments.ts`` (parsed by
#: ``tests/test_register_documents.py``).
KIND_WORDS: dict[str, str] = {
    "accounts": "Accounts",
    "annual_return": "Annual return",
    "incorporation": "Incorporation",
    "articles": "Articles",
    "extract": "Register extract",
    "gazette_notice": "Gazette notice",
    "ownership_filing": "Ownership filing",
    "filing": "Filing",
}

Access = Literal["open", "login", "paid"]

#: How many documents one result carries. The rest are counted, never dropped
#: silently (``SourceHit.documents_total``).
MAX_DOCUMENTS = 10

#: The hosts each source's documents may live on. A source not listed here
#: cannot carry documents.
DOCUMENT_HOSTS: dict[str, frozenset[str]] = {
    "brreg": frozenset({"data.brreg.no"}),
    "borme": frozenset({"www.boe.es", "boe.es"}),
    "companies_house": frozenset({"find-and-update.company-information.service.gov.uk"}),
    "ruz_slovakia": frozenset({"www.registeruz.sk"}),
}


class RegisterDocument(BaseModel):
    """One document a register publishes about the subject."""

    title: str = Field(description="The document as the register names it, in its words where it gives any.")
    kind: DocumentKind = Field(
        description=(
            "What sort of document it is: accounts, annual_return, incorporation, "
            "articles, extract, gazette_notice, ownership_filing or filing."
        )
    )
    date: str | None = Field(
        default=None,
        description="The day the register filed or published it (ISO 8601), where it says.",
    )
    url: str = Field(description="The register's own URL for the document. OpenCheck never fetches it.")
    access: Access = Field(
        default="open",
        description="open: anyone can read it. login and paid are reserved for registers that ask for either.",
    )
    format: str | None = Field(
        default=None, description="pdf, html or xml, where the register's URL says so."
    )


class DocumentRejected(ValueError):
    """A document whose URL is not the register's own."""


def make_document(
    source_id: str,
    *,
    title: str,
    kind: str,
    url: str,
    date: str | None = None,
    access: str = "open",
    format: str | None = None,
) -> RegisterDocument:
    """A document, after checking its URL is https on one of the source's hosts."""
    parts = urlsplit(url or "")
    hosts = DOCUMENT_HOSTS.get(source_id, frozenset())
    if parts.scheme != "https" or (parts.hostname or "").lower() not in hosts:
        raise DocumentRejected(f"{source_id}: not one of its register's own URLs: {url!r}")
    day = (date or "")[:10] or None
    return RegisterDocument(
        title=" ".join((title or "").split()) or KIND_WORDS.get(kind, "Document"),
        kind=kind,  # type: ignore[arg-type]
        date=day,
        url=url,
        access=access,  # type: ignore[arg-type]
        format=format,
    )


def newest_first(documents: Iterable[RegisterDocument]) -> list[RegisterDocument]:
    """Newest first, undated last, the order given kept among equals; one per URL."""
    seen: set[str] = set()
    unique: list[RegisterDocument] = []
    for doc in documents:
        if doc.url in seen:
            continue
        seen.add(doc.url)
        unique.append(doc)
    dated = sorted((d for d in unique if d.date), key=lambda d: d.date or "", reverse=True)
    return dated + [d for d in unique if not d.date]


def cut(documents: Iterable[RegisterDocument]) -> tuple[list[RegisterDocument], int]:
    """The documents a result carries, and how many there were before the cut."""
    ordered = newest_first(documents)
    return ordered[:MAX_DOCUMENTS], len(ordered)
