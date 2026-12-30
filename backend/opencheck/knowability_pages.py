"""The public "What can be known, by country" pages: ``/knowability`` and one
page per country (the Knowability page ticket, 23 Dec 2026).

The facts are the ones ``knowability.py`` already holds, synced from Stephen's
Notion table, so a page is one more view and never a second dataset. What this
module adds is the **public subset** and the plain words around it. The
table's rows also carry working notes (who drafted a cell, what is still
unverified, a pasted URL); a reader of the site must never meet one, so:

1. **Fields are chosen, never passed through.** ``CountryPage`` names every
   value a page may show, and :data:`WITHHELD_FIELDS` names every free-text
   column it leaves out. ``tests/test_knowability_pages.py`` checks no
   withheld text reaches the API, the Markdown or the HTML, and that a column
   added to the table is put on one side or the other.
2. **An unrecorded country never reads as a finding.** It has a page, so a
   report can link to it, that says only that the answer is not recorded; it
   is left out of the site map and marked noindex, and its register name (a
   description, in the rows not yet reviewed) is not shown.
3. **What OpenCheck reads comes from ``field_sources``**, which is checked
   against the mappers, and a state register is named with its state: only
   Washington, DC publishes beneficial owners in the United States.

Everything describes and dates; ``knowability.BANNED_VOCABULARY`` applies.
"""

from __future__ import annotations

import csv
import io
import re
import unicodedata
from datetime import date
from functools import lru_cache
from typing import Literal

from pydantic import BaseModel, Field

from .knowability import JURISDICTIONS, Jurisdiction, with_article
from .ui_dates import ui_day

#: The list's address on the site; a country page is ``{SITE_PATH}/{slug}``.
SITE_PATH = "/knowability"

TITLE = "What can be known about owners, by country"
LEAD = (
    "In most countries listed here, the names of beneficial owners are not public. "
    "This page says, for each country, who can see them and what OpenCheck reads, so "
    "you can tell a register that is closed from a company with nothing on file."
)
KEPT = (
    "OpenCheck keeps this table by hand. Each country shows the date it was last "
    "checked. A row marked Draft has not been checked yet."
)

Group = Literal["anyone", "legitimate_interest", "authorities", "no_register", "in_progress", "not_recorded"]

#: Access status → (filter group, the words in the "Who can see" column).
ACCESS_WORDS: dict[str | None, tuple[Group, str]] = {
    "public": ("anyone", "Anyone"),
    "public_with_registration_or_justification": (
        "anyone",
        "Anyone, after registering, paying a fee or giving a reason",
    ),
    "legitimate_interest": (
        "legitimate_interest",
        "Authorities, obliged entities, and others with a legitimate interest",
    ),
    "restricted_no_lia_route_yet": (
        "authorities",
        "Authorities and obliged entities. No route for a legitimate interest is open yet",
    ),
    "authorities_and_obliged_entities_only": ("authorities", "Authorities and obliged entities only"),
    "authorities_only": ("authorities", "Authorities only. Obliged entities have no direct access"),
    "no_register": ("no_register", "No central register"),
    "in_progress": ("in_progress", "Register being set up"),
    None: ("not_recorded", "Not recorded yet"),
}

#: Free-text columns that hold working notes or long legal detail. Named so
#: that leaving one out is a decision, and a new column cannot slip through.
WITHHELD_FIELDS: dict[str, frozenset[str]] = {
    "jurisdiction": frozenset({"groups", "notes", "opencheck_source_note", "notion_page_id", "company_register"}),
    "bo_register": frozenset(
        {
            "access_url",
            "threshold_wording",
            "fields_published",
            "reporting_basis",
            "covers",
            "verification",
            "verification_note",
            "amld6_details",
            "boris",
            "amlr_alignment_watch",
            "pending_changes",
            "discrepancy_route",
            "discrepancy_note",
        }
    ),
    "trust_register": frozenset({"access_since", "covers", "legal_basis", "note"}),
    "fatf": frozenset({"plenary"}),
}

_HELD_BY: dict[str, str] = {
    "fiu": "the financial intelligence unit",
    "tax_authority": "the tax authority",
    "company_registry": "the company registry",
    "financial_supervisor": "the financial supervisor",
    "central_bank": "the central bank",
    "court_or_master": "the courts",
    "other_agency": "another public agency",
}

#: Table fields a country page lists. ``parent`` is GLEIF's, everywhere.
_PAGE_FIELDS: tuple[str, ...] = (
    "identity",
    "status",
    "officers",
    "shareholders",
    "beneficial_owners",
    "history",
)


class CountryRow(BaseModel):
    """One country in the list."""

    #: ISO 3166-1 alpha-2.
    code: str
    name: str
    #: The country's address on the site: ``/knowability/{slug}``.
    slug: str
    #: False when the table has no access status for the country yet.
    recorded: bool
    #: The filter the country falls under.
    group: Group
    #: Who can see beneficial owners, in words.
    who: str
    #: What OpenCheck reads there, in words.
    reads: str
    #: The day the row was last checked by hand, or null for a draft.
    last_checked: date | None = None
    #: The date of an announced change of access, while it is still ahead.
    next_change: date | None = None


class Link(BaseModel):
    title: str
    url: str | None = None


class FieldLine(BaseModel):
    """What a report can show for one field, and the sources it comes from."""

    field: str
    label: str
    #: Source names; a state register carries its state. Empty: none.
    sources: list[str] = Field(default_factory=list)


class TrustRegisterPublic(BaseModel):
    name: str
    url: str | None = None
    #: Who keeps it, in words.
    held_by: str | None = None
    #: Who can see it, in words.
    who: str


class CountryPage(CountryRow):
    """Everything one country page may show."""

    #: The name as it reads in a sentence ("the Bahamas").
    name_in_text: str
    #: Two sentences: who can see beneficial owners, and what OpenCheck reads.
    summary: str
    #: The beneficial ownership register. Null when there is none or the row
    #: is not recorded.
    bo_register: Link | None = None
    #: Whether others can apply on a legitimate interest, or null where the
    #: question does not arise.
    legitimate_interest: str | None = None
    #: EU and EEA only: whether the 2024 directive's access rules are in
    #: national law, "Yes" or "No".
    amld6: Literal["Yes", "No"] | None = None
    trust_register: TrustRegisterPublic | None = None
    fields: list[FieldLine]
    #: People a source names that no field above describes.
    also_names: list[str] = Field(default_factory=list)
    #: How to read a report on a company registered there.
    reading: str
    #: The body and month of the next FATF-style visit, while it is ahead.
    next_assessment: str | None = None
    sources: list[Link] = Field(default_factory=list)


def slug_for(name: str) -> str:
    folded = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", folded.lower()).strip("-")


@lru_cache(maxsize=1)
def _by_slug() -> dict[str, str]:
    out: dict[str, str] = {}
    for code, j in JURISDICTIONS.items():
        slug = slug_for(j.name)
        if slug in out:
            raise ValueError(f"two countries share the address {slug!r}: {out[slug]}, {code}")
        out[slug] = code
    return out


def resolve(key: str) -> Jurisdiction | None:
    """The country at ``key``: its slug, or its two-letter code.

    Reports link by code, which a renamed country keeps; the server sends a
    code on to the slug's address.
    """
    k = key.strip().strip("/")
    if re.fullmatch(r"[A-Za-z]{2}", k):
        return JURISDICTIONS.get(k.upper())
    code = _by_slug().get(k.lower())
    return JURISDICTIONS[code] if code else None


def country_path(j: Jurisdiction) -> str:
    return f"{SITE_PATH}/{slug_for(j.name)}"


def _join(parts: list[str]) -> str:
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]


@lru_cache(maxsize=None)
def _field_lines(code: str) -> tuple[FieldLine, ...]:
    from .field_sources import FIELD_WORDS, field_sources, state_name

    table = field_sources(code)
    names: dict[str, list[str]] = {
        row.field: [s.name for s in row.sources] for row in table.rows
    }
    for sub in table.subdivisions:
        place = state_name(sub)
        for row in field_sources(sub).rows:
            for s in row.sources:
                names[row.field].append(s.name if place in s.name else f"{s.name} ({place} only)")
    return tuple(FieldLine(field=f, label=FIELD_WORDS[f], sources=names[f]) for f in _PAGE_FIELDS)


_PEOPLE_WORDS = {
    "beneficial_owners": "beneficial owners",
    "officers": "officers",
    "shareholders": "shareholders",
}


def _reads(code: str) -> tuple[list[str], list[str], bool]:
    """(people fields read nationally, those read in some states only, any source)."""
    from .field_sources import field_sources

    table = field_sources(code)
    national = {r.field for r in table.rows if r.sources}
    states: set[str] = set()
    for sub in table.subdivisions:
        states |= {r.field for r in field_sources(sub).rows if r.sources}
    return (
        [f for f in _PEOPLE_WORDS if f in national],
        [f for f in _PEOPLE_WORDS if f in states - national],
        bool(national or states),
    )


def _reads_words(code: str) -> str:
    national, states, any_source = _reads(code)
    if not any_source:
        return "No national register yet"
    if not national and not states:
        return "Company record only"
    words = _join([_PEOPLE_WORDS[f] for f in national]).capitalize() if national else ""
    if states:
        extra = _join([_PEOPLE_WORDS[f] for f in states]) + " in some states"
        return f"{words}; {extra}" if words else extra.capitalize()
    return words


def _upcoming(d: date | None, today: date) -> date | None:
    return d if d and d > today else None


def _row_values(j: Jurisdiction, today: date) -> dict:
    group, who = ACCESS_WORDS[j.bo_register.access]
    recorded = j.bo_register.access is not None
    return {
        "code": j.code,
        "name": j.name,
        "slug": slug_for(j.name),
        "recorded": recorded,
        "group": group,
        "who": who,
        "reads": _reads_words(j.code),
        "last_checked": j.last_verified if recorded else None,
        "next_change": _upcoming(j.bo_register.next_change_expected, today) if recorded else None,
    }


def country_rows(today: date | None = None) -> list[CountryRow]:
    today = today or date.today()
    rows = [CountryRow(**_row_values(j, today)) for j in JURISDICTIONS.values()]
    return sorted(rows, key=lambda r: slug_for(r.name))


def _summary_access(j: Jurisdiction) -> str:
    place = with_article(j.code, j.name)
    opening = place[0].upper() + place[1:]
    return {
        "public": f"Anyone can look up beneficial owners in {place}.",
        "public_with_registration_or_justification": (
            f"Anyone can look up beneficial owners in {place} after registering, "
            "paying a fee or giving a reason."
        ),
        "legitimate_interest": (
            f"{opening} has a register of beneficial owners. Authorities and obliged entities "
            "can see it, and so can others who show a legitimate interest."
        ),
        "restricted_no_lia_route_yet": (
            f"{opening} has a register of beneficial owners that only authorities and obliged "
            "entities can see today."
        ),
        "authorities_and_obliged_entities_only": (
            f"{opening} has a register of beneficial owners that only authorities and obliged "
            "entities can see."
        ),
        "authorities_only": (
            f"{opening} has a register of beneficial owners that only authorities can see. "
            "Obliged entities have no direct access."
        ),
        "no_register": f"{opening} keeps no central register of beneficial owners.",
        "in_progress": (
            f"{opening} is setting up a register of beneficial owners. It is not open yet."
        ),
        None: f"Who can look up beneficial owners in {place} is not recorded here yet.",
    }[j.bo_register.access]


def _bo_places(code: str) -> list[str]:
    """The states whose register gives beneficial owners, where the country's does not."""
    from .field_sources import field_sources, state_name

    out = []
    for sub in field_sources(code).subdivisions:
        if any(r.field == "beneficial_owners" and r.sources for r in field_sources(sub).rows):
            out.append(state_name(sub))
    return out


def _summary_reads(j: Jurisdiction) -> str:
    national, states, any_source = _reads(j.code)
    if not any_source:
        return "OpenCheck reads no national register there yet."
    if "beneficial_owners" in national:
        return f"OpenCheck reads {_join([_PEOPLE_WORDS[f] for f in national])} there."
    if "beneficial_owners" in states:
        return f"OpenCheck reads beneficial owners only in {_join(_bo_places(j.code))}."
    if national:
        return f"OpenCheck reads {_join([_PEOPLE_WORDS[f] for f in national])} there, not beneficial owners."
    return "OpenCheck reads the company's own record there, not its officers or owners."


def _reading(j: Jurisdiction) -> str:
    national, states, _ = _reads(j.code)
    place = with_article(j.code, j.name)
    if "beneficial_owners" in national:
        return (
            "If a report names no beneficial owner, look at the sources in it: the register may "
            "hold no owner for that company, or may not have answered. The report says which."
        )
    if "beneficial_owners" in states:
        return (
            f"Outside {_join(_bo_places(j.code))}, a report that names no beneficial owner shows the "
            f"limit of what OpenCheck can read in {place}. It says nothing about the company."
        )
    return (
        f"If a report names no beneficial owner, that is the limit of what OpenCheck can read in "
        f"{place}. It does not mean the company has none, or that anything is wrong."
    )


_LEGITIMATE_INTEREST = {
    "legitimate_interest": "Yes",
    "restricted_no_lia_route_yet": "Not yet. No way to apply is open",
    "authorities_and_obliged_entities_only": "No open route is recorded",
    "authorities_only": "No open route is recorded",
}


def _source_links(j: Jurisdiction) -> list[Link]:
    """The row's sources, by title or site; a site cited twice is numbered."""
    seen: dict[str, int] = {}
    out = []
    for s in j.sources:
        title = s.title or re.sub(r"^https?://(www\.)?", "", s.url).split("/")[0]
        seen[title] = seen.get(title, 0) + 1
        out.append(Link(title=title if seen[title] == 1 else f"{title} ({seen[title]})", url=s.url))
    return out


def country_page(key: str, today: date | None = None) -> CountryPage | None:
    """The public page for a slug or code, or None when the table lacks it."""
    from .field_sources import field_sources

    j = resolve(key)
    if j is None:
        return None
    today = today or date.today()
    r, t = j.bo_register, j.trust_register
    recorded = r.access is not None
    trust = None
    if recorded and t.name:
        trust = TrustRegisterPublic(
            name=t.name,
            url=t.url,
            held_by=_HELD_BY.get(t.held_by or ""),
            who=ACCESS_WORDS[t.access][1],
        )
    onsite = _upcoming(j.fatf.onsite, today)
    body = re.sub(r"\s*\(.*\)", "", j.fatf.body or "").strip()
    return CountryPage(
        **_row_values(j, today),
        name_in_text=with_article(j.code, j.name),
        summary=f"{_summary_access(j)} {_summary_reads(j)}",
        bo_register=(
            Link(title=r.name, url=r.url)
            if recorded and r.name and r.access != "no_register"
            else None
        ),
        legitimate_interest=_LEGITIMATE_INTEREST.get(r.access or ""),
        amld6=r.amld6_lia if recorded and j.eu_eea and r.amld6_lia != "Not applicable" else None,
        trust_register=trust,
        fields=list(_field_lines(j.code)),
        also_names=field_sources(j.code).also_names,
        reading=_reading(j),
        next_assessment=f"{body}, {ui_day(onsite).split(' ', 1)[1]}" if onsite and body else None,
        sources=_source_links(j) if recorded else [],
    )


def recorded_paths() -> list[str]:
    """The country pages a search engine should find."""
    return [f"{SITE_PATH}/{r.slug}" for r in country_rows() if r.recorded]


def is_unrecorded(path: str) -> bool:
    j = _country_at(path)
    return j is not None and j.bo_register.access is None


def _country_at(path: str) -> Jurisdiction | None:
    norm = "/" + path.strip("/")
    if not norm.startswith(SITE_PATH + "/"):
        return None
    return resolve(norm[len(SITE_PATH) + 1 :])


def canonical_path(path: str) -> str | None:
    """The address of the country page ``path`` names, or None."""
    j = _country_at(path)
    return country_path(j) if j else None


#: The way in for a reader who knows more than the table (Stephen, 23 Dec 2026).
SUBMIT = (
    "[Know more? Submit details to help us keep OpenCheck up to date]"
    "(https://github.com/StephenAbbott/opencheck/issues/new?template=country-details.yml)"
)


# ----------------------------------------------------------------------
# The same pages as text: CSV, and Markdown for readers with no JavaScript
# ----------------------------------------------------------------------
CSV_COLUMNS = ("code", "country", "who_can_see_beneficial_owners", "what_opencheck_reads", "last_checked", "next_change", "status")


def render_csv(today: date | None = None) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(CSV_COLUMNS)
    for r in country_rows(today):
        status = "not recorded" if not r.recorded else "checked" if r.last_checked else "draft"
        writer.writerow([r.code, r.name, r.who, r.reads, r.last_checked or "", r.next_change or "", status])
    return buf.getvalue()


def _cell(text: str) -> str:
    return text.replace("|", "\\|")


def _checked(r: CountryRow) -> str:
    return ui_day(r.last_checked) if r.last_checked else "Draft"


def list_markdown(frontend: str, today: date | None = None) -> str:
    rows = country_rows(today)
    lines = [
        f"# {TITLE}",
        "",
        LEAD,
        "",
        "| Country | Who can see beneficial owners | What OpenCheck reads | Last checked |",
        "| --- | --- | --- | --- |",
    ]
    for r in rows:
        if not r.recorded:
            continue
        change = f". A change is announced for {ui_day(r.next_change)}" if r.next_change else ""
        lines.append(
            f"| [{_cell(r.name)}]({frontend}{SITE_PATH}/{r.slug}) | {_cell(r.who)}{change} "
            f"| {_cell(r.reads)} | {_checked(r)} |"
        )
    missing = [r.name for r in rows if not r.recorded]
    lines += ["", f"Not recorded yet: {'; '.join(missing)}.", "", KEPT, "", SUBMIT, ""]
    return "\n".join(lines)


def country_markdown(key: str, frontend: str, today: date | None = None) -> str | None:
    c = country_page(key, today)
    if c is None:
        return None

    def link(item: Link | TrustRegisterPublic) -> str:
        title = item.title if isinstance(item, Link) else item.name
        return f"[{title}]({item.url})" if item.url else title

    lines = [f"# What can be known about owners in {c.name_in_text}", "", c.summary, ""]
    if c.recorded:
        lines += [
            f"Last checked: {ui_day(c.last_checked)}." if c.last_checked else "Draft: not checked by hand yet.",
            "",
        ]
    if c.next_change:
        lines += [f"A change is announced for {ui_day(c.next_change)}.", ""]
    if c.recorded:
        lines += ["## The register", ""]
        lines.append(f"- Beneficial ownership register: {link(c.bo_register) if c.bo_register else c.who}")
        if c.bo_register:
            lines.append(f"- Who can see it: {c.who}")
        if c.legitimate_interest:
            lines.append(f"- Can others apply with a legitimate interest: {c.legitimate_interest}")
        if c.amld6:
            lines.append(f"- 6AMLD legitimate interest access in national law: {c.amld6}")
        if c.trust_register:
            kept = f", kept by {c.trust_register.held_by}" if c.trust_register.held_by else ""
            lines.append(f"- Trusts: {link(c.trust_register)}{kept}. Who can see it: {c.trust_register.who}")
        lines.append("")
    lines += ["## What OpenCheck reads", "", "| What a report can show | From |", "| --- | --- |"]
    lines += [f"| {f.label} | {_cell('; '.join(f.sources)) or 'Not available'} |" for f in c.fields]
    lines += ["", *c.also_names, "", f"## How to read a report on a company in {c.name_in_text}", "", c.reading, ""]
    if c.sources:
        lines += ["## Sources", "", *[f"- {link(s)}" for s in c.sources], ""]
    lines += [SUBMIT, "", f"[All countries]({frontend}{SITE_PATH})", ""]
    return "\n".join(lines)
