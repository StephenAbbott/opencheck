"""The Wikidata queries are written for WDQS v2 (QLever).

Wikimedia replaces the Blazegraph Query Service with QLever: the v2 endpoint
has been public since 23 November 2026 and the Blazegraph one is switched off
on 30 June 2027. Two query shapes that Blazegraph answered at once ran past
QLever's 60-second limit, or close to it, and a timeout reads as "Wikidata did
not answer" on every lookup, so these tests pin the shapes that work on both.
See docs/dev-notes/sources/wikidata.md.
"""

from __future__ import annotations

import re

from opencheck.config import Settings
from opencheck.sources.wikidata import (
    _CLASS_ROOTS_QUERY,
    _FETCH_QUERY,
    _OWNERSHIP_QUERY,
    _ROLEHOLDER_QUERY,
)

_QUERIES = {
    "fetch": _FETCH_QUERY,
    "roleholders": _ROLEHOLDER_QUERY,
    "ownership": _OWNERSHIP_QUERY,
}


def test_default_endpoint_is_wdqs_v2() -> None:
    field = Settings.model_fields["wikidata_sparql_endpoint"]
    assert field.default == "https://query-next.wikidata.org/sparql"


def test_no_query_binds_its_subject_to_a_variable() -> None:
    # BIND(wd:Q… AS ?qid) left every OPTIONAL in the fetch query scanning the
    # whole graph on QLever: a 60-second timeout instead of half a second.
    for name, query in _QUERIES.items():
        assert not re.search(r"BIND\s*\(\s*wd:", query), name
        assert "wd:%(qid)s" in query, name


def test_fetch_query_names_its_subject_in_every_pattern() -> None:
    assert "?qid" not in _FETCH_QUERY
    for prop in ("P31", "P569", "P27", "P1278", "P17", "P749", "P127"):
        assert f"wd:%(qid)s wdt:{prop} " in _FETCH_QUERY, prop


def test_ownership_references_are_anchored_on_the_subject() -> None:
    # As a free-standing nested OPTIONAL, QLever read every reference in
    # Wikidata before the join (~30 s). The subquery starts from this
    # entity's own P127/P749 statements.
    m = re.search(r"OPTIONAL \{\s*(?:#[^\n]*\n\s*)*SELECT (.*?)\n  \}", _OWNERSHIP_QUERY, re.S)
    assert m, "references must be read in an anchored subquery"
    sub = m.group(1)
    assert "wd:%(qid)s p:P127|p:P749 ?st" in sub
    assert "prov:wasDerivedFrom ?ref" in sub
    for var in ("?statedIn", "?refUrl", "?retrieved"):
        assert var in sub.split("WHERE", 1)[0], var


def test_queries_avoid_blazegraph_only_features() -> None:
    # Not available on WDQS v2 (Wikimedia's migration guide).
    banned = ("wikibase:mwapi", "wikibase:around", "wikibase:box", "bd:sample",
              "bd:slice", "gas:", "wikibase:decodeUri", "hint:")
    for name, query in {**_QUERIES, "class roots": _CLASS_ROOTS_QUERY}.items():
        for b in banned:
            assert b not in query, (name, b)
