"""What a statement says about how it was read and what wrote it.

From the PROV-O alignment ticket (16 Dec 2026): three facts OpenCheck held
that an export did not carry. The read kind and the source's own cut were in
the lookup response's ``source_liveness`` only; the release that wrote a
statement was on saved reports only; and ``source.assertedBy`` was in the BODS
JSON but not written to RDF.
"""

from __future__ import annotations

from datetime import datetime, timezone

from rdflib import Dataset, Literal, URIRef

from opencheck import __version__, instance, provenance
from opencheck.bods import to_rdf
from opencheck.bods.rdf import BODS, OC, STMT
from opencheck.bods.statements import make_entity_statement

RETRIEVED = datetime(2026, 12, 2, 4, 30, tzinfo=timezone.utc)
CUT = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _entity(prov: provenance.Provenance | None) -> dict:
    with provenance.mapping_provenance(prov):
        return make_entity_statement(
            source_id="gleif", local_id="PROV-1", name="Example Limited",
            jurisdiction=("United Kingdom", "GB"),
            source_url="https://example.invalid/prov-1",
        )


def _source_node(statement: dict):
    ds = Dataset()
    ds.parse(data=to_rdf([statement]), format="trig")
    uri = STMT[statement["statementId"]]
    graph = ds.graph(uri)
    return graph, uri, graph.value(uri, BODS.source)


def test_a_snapshot_statement_carries_the_read_kind_and_both_clocks():
    stmt = _entity(provenance.Provenance(
        liveness="snapshot", retrieved_at=RETRIEVED, source_as_of=CUT,
    ))
    source = stmt["source"]
    assert source["opencheckReadAs"] == "snapshot"
    assert source["retrievedAt"] == "2026-12-02T04:30:00Z"
    assert source["opencheckSourceAsOf"] == "2026-12-01T00:00:00Z"


def test_a_live_statement_has_no_cut():
    stmt = _entity(provenance.Provenance(liveness="live", retrieved_at=RETRIEVED))
    assert stmt["source"]["opencheckReadAs"] == "live"
    assert "opencheckSourceAsOf" not in stmt["source"]


def test_a_curated_statement_says_curated_and_claims_no_retrieval():
    stmt = _entity(provenance.Provenance(liveness="curated"))
    assert stmt["source"]["opencheckReadAs"] == "curated"
    assert "retrievedAt" not in stmt["source"]


def test_a_stub_statement_claims_nothing():
    """Nothing observed, nothing claimed: the rule ``retrievedAt`` follows."""
    stmt = _entity(None)
    for key in ("opencheckReadAs", "opencheckSourceAsOf", "retrievedAt"):
        assert key not in stmt["source"]


def test_the_read_fields_do_not_move_the_statement_id():
    """``source`` is outside the content digest, so a re-read that finds the
    same record gives the same id however it was read."""
    live = _entity(provenance.Provenance(liveness="live", retrieved_at=RETRIEVED))
    snap = _entity(provenance.Provenance(
        liveness="snapshot", retrieved_at=RETRIEVED, source_as_of=CUT,
    ))
    assert live["statementId"] == snap["statementId"]


def test_every_statement_names_the_release_that_wrote_it(monkeypatch):
    monkeypatch.delenv("RENDER_GIT_COMMIT", raising=False)
    details = _entity(None)["publicationDetails"]
    assert details["opencheckVersion"] == __version__
    assert "opencheckCommit" not in details

    monkeypatch.setenv("RENDER_GIT_COMMIT", "abc123")
    assert _entity(None)["publicationDetails"]["opencheckCommit"] == "abc123"
    assert instance.software() == {
        "opencheckVersion": __version__, "opencheckCommit": "abc123",
    }


def test_rdf_carries_the_read_kind_the_cut_and_the_release(monkeypatch):
    monkeypatch.setenv("RENDER_GIT_COMMIT", "abc123")
    stmt = _entity(provenance.Provenance(
        liveness="snapshot", retrieved_at=RETRIEVED, source_as_of=CUT,
    ))
    graph, uri, source = _source_node(stmt)
    assert (source, OC.readAs, Literal("snapshot")) in graph
    assert graph.value(source, OC.sourceAsOf).toPython() == CUT
    assert (uri, OC.softwareVersion, Literal(__version__)) in graph
    assert (uri, OC.softwareCommit, Literal("abc123")) in graph


def test_rdf_writes_asserted_by():
    """A claim repeated from another publisher keeps its attribution."""
    stmt = _entity(provenance.Provenance(liveness="live", retrieved_at=RETRIEVED))
    stmt["source"]["assertedBy"] = [
        {"name": "Global Energy Monitor", "uri": "https://globalenergymonitor.org/"},
        {"name": "Name Only"},
        {},
        "not an agent",
    ]
    graph, _uri, source = _source_node(stmt)
    agents = list(graph.objects(source, BODS.assertedBy))
    assert len(agents) == 2
    names = {str(graph.value(a, BODS.agentName)) for a in agents}
    assert names == {"Global Energy Monitor", "Name Only"}
    gem = next(a for a in agents if str(graph.value(a, BODS.agentName)).startswith("Global"))
    assert graph.value(gem, BODS.uri) == URIRef("https://globalenergymonitor.org/")


def test_rdf_writes_none_of_it_for_another_publishers_statement():
    """Open Ownership's and the OECD's statements pass through as published."""
    stmt = {
        "statementId": "oo-1", "recordId": "oo-1", "recordType": "entity",
        "recordStatus": "new", "statementDate": "2024-06-06",
        "publicationDetails": {"publicationDate": "2025-02-28", "bodsVersion": "0.4",
                               "publisher": {"name": "Open Ownership"}},
        "recordDetails": {"entityType": {"type": "registeredEntity"}, "name": "X"},
        "source": {"type": ["officialRegister"], "description": "GLEIF"},
    }
    graph, uri, source = _source_node(stmt)
    assert graph.value(source, OC.readAs) is None
    assert graph.value(source, OC.sourceAsOf) is None
    assert graph.value(source, BODS.assertedBy) is None
    assert graph.value(uri, OC.softwareVersion) is None
