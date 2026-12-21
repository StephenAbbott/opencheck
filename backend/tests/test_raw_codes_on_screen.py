"""Raw codes and ISO dates on the reader's screen — the 7 Dec 2026 explorer.

The weekly production explorer found, after two Done tickets (23 Nov and
30 Nov 2026) that had fixed the same class of defect elsewhere:

- every ``/entity`` page's "What can be known" badge reading
  "(checked 2026-09-18)";
- ``/entity/635400NGWBBPRJK8KC64``: "Legal form | 9999", GLEIF's "no ELF
  code fits" code, where GLEIF's ``legalForm.other`` says "Unit Trust";
- the Zefix card for Fineva AG reading "CHE CHE488246016" with no sentence;
- the ABR card reading "AU-ABN 77635895126" with no sentence.

None of these was a regression of the earlier fixes: each was a surface the
earlier fixes did not reach, because they went surface by surface. So the
guards here are whole-surface, not per-string:

- the entity page is rendered for **every** jurisdiction OpenCheck holds a
  statement for, and its visible text is scanned for an ISO day and a bare
  9999;
- every ``_bh_*`` hit builder must pass a ``finding`` sentence, except the
  ones listed in ``_NO_FINDING_YET`` — a ratchet that can only shrink, so a
  new source cannot ship with only its identifier fragment on the card.
"""

from __future__ import annotations

import ast
import re
from datetime import date
from html.parser import HTMLParser
from pathlib import Path

import pytest

from opencheck import entity_pages as ep
from opencheck.findings import finding_abr_australia, finding_zefix
from opencheck.knowability import JURISDICTIONS
from opencheck.routers import hit_builders

from tests.test_one_date_style import OFF_STYLE_DAY

ISO_DAY = re.compile(r"(?<![\w/.-])\d{4}-\d{2}-\d{2}(?![\w/-])")
TODAY = date(2026, 12, 7)


class _VisibleText(HTMLParser):
    """The text a reader sees: no <script> (the JSON-LD keeps ISO dates on
    purpose, for machines), no <style>, no <head>."""

    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs) -> None:  # noqa: ANN001
        if tag in ("script", "style", "head"):
            self._skip += 1

    def handle_endtag(self, tag: str) -> None:
        if tag in ("script", "style", "head") and self._skip:
            self._skip -= 1

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data)


def _visible(page: str) -> str:
    parser = _VisibleText()
    parser.feed(page)
    return " ".join(" ".join(parser.parts).split())


def _row(jurisdiction: str, *, legal_form: str = "H0PO", detail: dict | None = None) -> ep.EntityRow:
    return ep.EntityRow(
        lei="635400NGWBBPRJK8KC64",
        name="Example Unit Trust",
        slug="example-unit-trust",
        entity_status="ACTIVE",
        registration_status="ISSUED",
        jurisdiction=jurisdiction,
        legal_form=legal_form,
        city="Dublin",
        region=None,
        country=jurisdiction[:2],
        first_registered="2013-07-01T00:00:00Z",
        last_updated="2026-11-30T08:00:00.000Z",
        successor_lei=None,
        direct_parent_lei=None,
        ultimate_parent_lei=None,
        detail=detail,
    )


def _page(row: ep.EntityRow) -> str:
    return ep.render_entity_page(
        row,
        frontend="https://opencheck.world",
        api_base="https://api.opencheck.world",
        related={},
        children=[],
        children_total=0,
        built="2026-12-01",
        today=TODAY,
    )


@pytest.mark.parametrize("code", sorted(JURISDICTIONS))
def test_no_iso_date_on_any_jurisdictions_entity_page(code: str) -> None:
    text = _visible(_page(_row(code)))
    assert not ISO_DAY.search(text), ISO_DAY.search(text).group(0)  # type: ignore[union-attr]
    # One month style too (the 21 Dec 2026 explorer: "1 Sept 2025" beside
    # "29 Sept 2023"); see tests/test_one_date_style.py.
    off = OFF_STYLE_DAY.search(text)
    assert not off, off.group(0)


def test_the_knowability_badge_says_the_checked_day_in_words() -> None:
    verified = [j for j in JURISDICTIONS.values() if getattr(j, "last_verified", None)]
    assert verified, "no verified jurisdiction to test against"
    section = ep.knowability_section(verified[0].code, TODAY)
    assert "(checked " in section
    assert not ISO_DAY.search(section)


def test_an_elf_9999_page_shows_gleifs_own_words_for_the_form() -> None:
    row = _row("IE", legal_form="9999", detail={"legalFormOther": "Unit Trust"})
    text = _visible(_page(row))
    assert "Legal form Unit Trust" in text
    assert "9999" not in text


def test_legal_form_text() -> None:
    assert ep.legal_form_text("9999", "Unit Trust") == "Unit Trust"
    assert ep.legal_form_text("9999", None) is None
    assert ep.legal_form_text("H0PO", None).endswith("(H0PO)")  # type: ignore[union-attr]
    assert ep.legal_form_text("ZZZZ", "Fonds commun") == "Fonds commun"
    assert ep.legal_form_text("ZZZZ", None) == "ELF code ZZZZ"
    assert ep.legal_form_text(None, None) is None


# ---------------------------------------------------------------------------
# Source cards: Zefix and ABR
# ---------------------------------------------------------------------------

_FINEVA = {
    "source_id": "zefix",
    "uid": "CHE488246016",
    "is_stub": False,
    "company": {
        "name": "Fineva AG",
        "uid": "CHE488246016",
        "legalSeat": "Zug",
        "status": "ACTIVE",
        "legalForm": {"name": {"en": "Corporation", "de": "Aktiengesellschaft"}},
    },
}


def test_finding_zefix() -> None:
    assert finding_zefix(_FINEVA) == "Active corporation, seat in Zug."
    gone = {**_FINEVA, "company": {**_FINEVA["company"], "status": "CANCELLED"}}
    assert finding_zefix(gone) == "Deleted from the commercial register, corporation, seat in Zug."
    assert finding_zefix({"is_stub": True}) is None
    assert finding_zefix({"company": {"name": "X"}}) is None


def test_the_zefix_card_names_the_uid_once_and_carries_a_sentence() -> None:
    hit = hit_builders._bh_zefix(_FINEVA, "CHE488246016", hit_builders._LookupCtx(lei="x"))
    assert hit.summary == "CHE-488.246.016"
    assert hit.finding == "Active corporation, seat in Zug."


_ABR = {
    "source_id": "abr_australia",
    "abn": "77635895126",
    "acn": "635895126",
    "name": "EXAMPLE PTY LTD",
    "entity_type_name": "Australian Private Company",
    "abn_status": "Active",
    "abn_status_from": "2019-08-14",
    "gst": "2019-08-14",
    "business_names": [],
    "is_stub": False,
}


def test_finding_abr_australia() -> None:
    assert finding_abr_australia(_ABR) == (
        "ABN active since 14 Aug 2019, Australian Private Company, "
        "registered for GST from 14 Aug 2019."
    )
    no_gst = {**_ABR, "gst": None, "business_names": ["EXAMPLE"]}
    assert finding_abr_australia(no_gst) == (
        "ABN active since 14 Aug 2019, Australian Private Company, "
        "not registered for GST, 1 business name registered."
    )
    assert finding_abr_australia({**_ABR, "is_stub": True}) is None


def test_the_abr_card_carries_a_sentence() -> None:
    hit = hit_builders._bh_abr_australia(_ABR, "77635895126", hit_builders._LookupCtx(lei="x"))
    assert hit.summary == "AU-ABN 77 635 895 126"
    assert hit.finding and not ISO_DAY.search(hit.finding)


# ---------------------------------------------------------------------------
# The ratchet: every hit builder passes a finding, bar these
# ---------------------------------------------------------------------------

#: Builders that still pass no ``finding`` (7 Dec 2026). Their cards fall back
#: to the identifier fragment in ``summary``. Remove a name when its template
#: lands; never add one — write the template instead (``findings.py`` rules).
_NO_FINDING_YET = frozenset({
    "_bh_kvk", "_bh_bolagsverket", "_bh_cro", "_bh_cnpj_brazil",
    "_bh_nz_companies", "_bh_malta_mbr",
    "_bh_ares", "_bh_krs_poland", "_bh_firmenbuch", "_bh_rpo_slovakia",
    "_bh_rpvs_slovakia", "_bh_cvr_denmark", "_bh_sudreg_croatia",
    "_bh_mca_india", "_bh_eiti", "_bh_cac_nigeria", "_bh_eiti_bo",
    "_bh_wikirate",
})


def _builders_without_finding() -> set[str]:
    tree = ast.parse(Path(hit_builders.__file__).read_text(encoding="utf-8"))
    out: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name.startswith("_bh_"):
            if not any(isinstance(k, ast.keyword) and k.arg == "finding" for k in ast.walk(node)):
                out.add(node.name)
    return out


def test_no_new_hit_builder_ships_without_a_finding() -> None:
    new = _builders_without_finding() - _NO_FINDING_YET
    assert not new, f"write a finding template for {sorted(new)} (findings.py)"


def test_the_no_finding_list_is_not_stale() -> None:
    stale = _NO_FINDING_YET - _builders_without_finding()
    assert not stale, f"remove {sorted(stale)} from _NO_FINDING_YET: they pass a finding now"
