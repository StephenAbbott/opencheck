"""The icebug-disk export and the network-measures script.

From the ticket "Investigate Icebug for graph analysis" (decisions of
3 Dec 2026): one node per BODS record with a ``referent_id``; one edge per
interest in the bods-neo4j families; measures are context, never a signal;
neither icebug nor icebug-format is a backend dependency.

The fixture is a small bundle built with OpenCheck's statement factories
(``fixtures/icebug/bundle.jsonl``) and the CSVs ``bods-neo4j to-csv`` wrote
from it (``fixtures/icebug/csv``, node and family files only). The row
builders need neither graph package; the full build and the measures need
icebug-format / icebug (and numpy, which they bring) and skip where those are
not installed, as in CI.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest

_BACKEND = Path(__file__).resolve().parents[1]
_FIXTURE = Path(__file__).resolve().parent / "fixtures" / "icebug"
_BUNDLE = _FIXTURE / "bundle.jsonl"
_CSV = _FIXTURE / "csv"
_AS_OF = "2026-12-03"


def _load(name: str) -> Any:
    path = _BACKEND / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_{name}", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[f"_{name}"] = module
    spec.loader.exec_module(module)
    return module


bid = _load("build_icebug_dir")
bnm = _load("bods_network_measures")


def _bods() -> list[dict[str, Any]]:
    return bid.read_bods(_BUNDLE)


def _by_id() -> dict[str, dict[str, Any]]:
    return {s["statementId"]: s for s in _bods()}


def _nodes() -> list[dict[str, Any]]:
    from opencheck.integrated_ownership import lookup_canon

    canon = lookup_canon(bid.register_identifiers_only(_bods()))
    return bid.node_rows(_CSV, _by_id(), canon)


def _named(nodes: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [n for n in nodes if n["name"] == name]


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------


def test_one_node_per_record_with_dense_ids_and_the_neo4j_key() -> None:
    nodes = _nodes()
    assert [n["node_id"] for n in nodes] == list(range(len(nodes)))
    assert [n["label"] for n in nodes].count("Entity") == 5
    assert [n["label"] for n in nodes].count("Person") == 2
    assert [n["label"] for n in nodes].count("UnspecifiedParty") == 1
    for n in nodes:
        if n["label"] != "UnspecifiedParty":
            # bods-neo4j keys a party on its recordId: the edge files name it so.
            assert n["key"] == n["record_id"]
            assert n["source_id"] in {"gleif", "ariregister"}


def test_the_two_records_of_one_company_share_a_referent_and_stay_two_nodes() -> None:
    alpha = _named(_nodes(), "Alpha OÜ")
    assert len(alpha) == 2
    assert {n["source_id"] for n in alpha} == {"gleif", "ariregister"}
    assert alpha[0]["referent_id"] == alpha[1]["referent_id"]


def test_a_shared_vat_group_number_does_not_merge_two_companies() -> None:
    # Beta and Gamma file one EE-KMKR (an Estonian VAT group); only the LEI
    # and register numbers join records in the export.
    nodes = _nodes()
    beta, gamma = _named(nodes, "Beta OÜ")[0], _named(nodes, "Gamma AS")[0]
    assert beta["referent_id"] != gamma["referent_id"]
    kept = bid.register_identifiers_only(_bods())
    schemes = {i["scheme"] for s in kept for i in (s.get("recordDetails") or {}).get("identifiers") or []}
    assert "EE-KMKR" not in schemes
    assert {"XI-LEI", "EE-ARIREGISTER"} <= schemes


def test_people_are_never_merged_and_the_placeholder_says_why() -> None:
    nodes = _nodes()
    for n in nodes:
        if n["label"] != "Entity":
            assert n["referent_id"] == n["key"]
    (placeholder,) = [n for n in nodes if n["label"] == "UnspecifiedParty"]
    assert placeholder["kind"] == "informationUnknownToPublisher"
    assert placeholder["name"] == "No known controlling person"
    assert placeholder["statement_id"] is None


# ---------------------------------------------------------------------------
# Edges
# ---------------------------------------------------------------------------


def _edges(family: str) -> list[dict[str, Any]]:
    return bid.edge_rows(_CSV, family, _by_id(), _AS_OF)


def test_one_edge_per_interest_in_each_family() -> None:
    assert len(_edges("owns")) == 3
    assert len(_edges("controls")) == 4
    assert len(_edges("manages")) == 1
    controls = {e["interest_type"] for e in _edges("controls")}
    # The second interest of one statement (voting rights) is its own edge.
    assert "votingRights" in controls


def test_an_ended_holding_is_kept_and_flagged_with_its_band() -> None:
    (ended,) = [e for e in _edges("owns") if e["ended"]]
    assert ended["end_date"] == "2020-01-01"
    assert ended["interest_ended"] is True
    assert (ended["share_min"], ended["share_max"]) == (25.0, 50.0)
    assert ended["share_min_exclusive"] is False
    assert ended["share_max_exclusive"] is True
    current = [e for e in _edges("owns") if not e["ended"]]
    assert {e["share_exact"] for e in current} == {60.0, 100.0}


def test_an_officer_and_a_consolidation_edge_are_marked() -> None:
    controls = _edges("controls")
    (secretary,) = [e for e in controls if e["officer_position"]]
    assert secretary["officer_position"] == "Secretary"
    gleif = [e for e in controls if e["source_id"] == "gleif"]
    assert gleif and all(e["not_ownership"] for e in gleif)
    assert not any(e["not_ownership"] for e in controls if e["source_id"] == "ariregister")


def test_edges_run_from_the_interested_party_to_the_subject() -> None:
    nodes = {n["key"]: n for n in _nodes()}
    (person_owns,) = [e for e in _edges("owns") if e["share_exact"] == 60.0]
    assert nodes[person_owns["source"]]["name"] == "Mari Maasikas"
    assert nodes[person_owns["target"]]["name"] == "Alpha OÜ"


# ---------------------------------------------------------------------------
# The full build (needs icebug-format)
# ---------------------------------------------------------------------------


@pytest.fixture
def built(tmp_path: Path) -> tuple[Path, dict[str, Any]]:
    pytest.importorskip("icebug_format")
    out = tmp_path / "fixture.icebug.zip"
    manifest = bid.build(_BUNDLE, out, as_of=_AS_OF, csv_dir=_CSV)
    return out, manifest


def test_the_build_writes_a_zip_and_a_manifest_that_agree(built: tuple[Path, dict[str, Any]]) -> None:
    out, manifest = built
    assert manifest["nodes"] == 8
    assert manifest["edges_by_family"] == {"owns": 3, "controls": 4, "manages": 1}
    assert manifest["referent_groups"] == 7
    assert manifest["ended_as_of"] == _AS_OF
    assert json.loads(out.with_suffix("").with_suffix(".icebug.json").read_text()) == manifest
    names = set(zipfile.ZipFile(out).namelist())
    assert "fixture.icebug/nodes_party.parquet" in names
    assert "fixture.icebug/schema.cypher" in names
    for fam in ("owns", "controls", "manages"):
        assert f"fixture.icebug/indices_{fam}.parquet" in names
        assert f"fixture.icebug/indptr_{fam}.parquet" in names
    assert "never evidence of wrongdoing" in manifest["note"]


def test_the_csr_reproduces_every_edge(built: tuple[Path, dict[str, Any]], tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    out, _ = built
    zipfile.ZipFile(out).extractall(tmp_path / "x")
    g = tmp_path / "x" / "fixture.icebug"
    keys = pq.read_table(g / "nodes_party.parquet").column("key").to_pylist()
    for fam in ("owns", "controls", "manages"):
        ptr = pq.read_table(g / f"indptr_{fam}.parquet").column("ptr").to_pylist()
        ind = pq.read_table(g / f"indices_{fam}.parquet").to_pydict()
        assert len(ptr) == len(keys) + 1
        got = sorted(
            (keys[s], keys[ind["target"][i]], ind["statement_id"][i], ind["interest_index"][i])
            for s in range(len(keys)) for i in range(ptr[s], ptr[s + 1])
        )
        want = sorted((e["source"], e["target"], e["statement_id"], e["interest_index"]) for e in _edges(fam))
        assert got == want
        assert pq.read_metadata(g / f"indices_{fam}.parquet").metadata[b"icebug_disk_version"] == b"v1"


def test_an_edge_to_a_party_with_no_node_is_refused(tmp_path: Path) -> None:
    pytest.importorskip("icebug_format")
    nodes = _nodes()
    edges = {"owns": [{**_edges("owns")[0], "target": "opencheck-nowhere"}]}
    with pytest.raises(SystemExit, match="opencheck-nowhere"):
        bid.write_dir(tmp_path / "g", nodes, edges)


def test_a_family_count_that_differs_from_the_csv_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("icebug_format")
    real = bid.edge_rows
    monkeypatch.setattr(bid, "edge_rows", lambda *a, **k: real(*a, **k)[1:])
    with pytest.raises(SystemExit, match="edge counts differ"):
        bid.build(_BUNDLE, tmp_path / "t.icebug.zip", as_of=_AS_OF, csv_dir=_CSV)
    assert not (tmp_path / "t.icebug.zip").exists()


# ---------------------------------------------------------------------------
# The measures script
# ---------------------------------------------------------------------------


def _toy_edges() -> dict[str, dict[str, Any]]:
    np = pytest.importorskip("numpy")

    # 0 → 1 → 2 → 3 owns, with 3 → 2 closing a cycle; 4 → 1 ended;
    # 5 → 1 an officer in controls; 6 → 1 a consolidation edge; 5 → 2 manages.
    return {
        "owns": {"src": np.array([0, 1, 2, 3, 4]), "dst": np.array([1, 2, 3, 2, 1]),
                 "ended": [False, False, False, False, True],
                 "interest_ended": [False] * 5, "officer_position": [None] * 5,
                 "not_ownership": [False] * 5},
        "controls": {"src": np.array([5, 6]), "dst": np.array([1, 1]),
                     "ended": [False, False], "interest_ended": [False, False],
                     "officer_position": ["Secretary", None], "not_ownership": [False, True]},
        "manages": {"src": np.array([5]), "dst": np.array([2]),
                    "ended": [False], "interest_ended": [False],
                    "officer_position": [None], "not_ownership": [False]},
    }


def _pairs(variant_name: str) -> set[tuple[int, int]]:
    (variant,) = [v for v in bnm.VARIANTS if v.name == variant_name]
    s, d, _ = bnm.select(_toy_edges(), variant)
    return set(zip(s.tolist(), d.tolist(), strict=True))


def test_the_headline_is_current_ownership_and_control_without_officers() -> None:
    assert _pairs("headline") == {(0, 1), (1, 2), (2, 3), (3, 2), (6, 1)}
    assert _pairs("with_ended") == _pairs("headline") | {(4, 1)}
    assert _pairs("with_officers") == _pairs("headline") | {(5, 1), (5, 2)}
    assert _pairs("without_consolidation") == _pairs("headline") - {(6, 1)}


def test_consolidation_is_never_counted_as_an_owner_or_a_holding() -> None:
    np = pytest.importorskip("numpy")

    (headline,) = [v for v in bnm.VARIANTS if v.name == "headline"]
    s, d, c = bnm.select(_toy_edges(), headline)
    flagged = zip(s.tolist(), d.tolist(), c.tolist(), strict=True)
    assert {(a, b) for a, b, x in flagged if x} == {(6, 1)}
    src, dst, only, loops = bnm.edge_pairs(7, s, d, c)
    assert loops == 0
    assert bnm.neighbour_counts(1, src, dst, only) == {
        "above_ownership_or_control": 1, "above_consolidation": 1,
        "below_ownership_or_control": 1, "below_consolidation": 0,
    }
    assert bnm.neighbour_counts(6, src, dst, only)["below_consolidation"] == 1
    assert bnm.neighbour_counts(6, src, dst, only)["below_ownership_or_control"] == 0

    # A pair joined by consolidation and by a stated holding is ownership.
    src, dst, only, _ = bnm.edge_pairs(
        3, np.array([0, 0, 1]), np.array([1, 1, 2]), np.array([True, False, True]))
    assert list(zip(src.tolist(), dst.tolist(), only.tolist(), strict=True)) == [
        (0, 1, False), (1, 2, True)]


def test_the_centrality_tables_never_call_consolidation_ownership() -> None:
    row = {"name": "HSBC HOLDINGS PLC", "label": "Entity", "records": 1, "sources": ["gleif"],
           "score": 0.1, "above_ownership_or_control": 0, "above_consolidation": 2,
           "below_ownership_or_control": 0, "below_consolidation": 465}
    rep = {"graph": "g", "context": bnm.CONTEXT_NOTE, "results": [{
        "variant": "headline", "mode": "record", "nodes_with_an_edge": 1, "edges": 1,
        "components": 1, "largest_component": 2, "longest_chain_hops": 1,
        "parties_with_3_or_more_hops_above": 0, "parties_in_ownership_cycles": 0,
        "top_pagerank": [row], "top_betweenness": [row]}]}
    text = bnm.markdown(rep)
    assert bnm.CONSOLIDATION_NOTE in text
    for word in ("Owners in", "Holdings out", "owners_in", "holdings_out"):
        assert word not in text
    assert "| 0 | 2 | 0 | 465 |" in text


def test_chain_depth_counts_a_cycle_as_one_step() -> None:
    np = pytest.importorskip("numpy")

    src, dst = np.array([0, 1, 2, 3]), np.array([1, 2, 3, 2])
    depth, cycle = bnm.depths(4, src, dst)
    assert depth.tolist() == [0, 1, 2, 2]
    assert cycle.tolist() == [1, 1, 2, 2]


def test_referent_mode_collapses_records_on_referent_id() -> None:
    pytest.importorskip("numpy")
    nodes = {"node_id": [0, 1, 2], "key": ["a", "b", "c"], "referent_id": ["g", "g", None]}
    mapping, members = bnm.collapse(nodes, "referent")
    assert mapping.tolist() == [0, 0, 1]
    assert members == [[0, 1], [2]]
    mapping, members = bnm.collapse(nodes, "record")
    assert members == [[0], [1], [2]]


def test_the_report_leads_with_the_context_note(built: tuple[Path, dict[str, Any]]) -> None:
    pytest.importorskip("networkit")
    out, _ = built
    report = bnm.report(out, top=3)
    text = bnm.markdown(report)
    assert text.index(bnm.CONTEXT_NOTE) < text.index("| Variant |")
    headline = [r for r in report["results"] if r["variant"] == "headline" and r["mode"] == "record"][0]
    # Distinct owner → owned pairs: the person, Beta → Gamma (shares and votes
    # are one pair), the GLEIF parent and the placeholder above it.
    assert headline["edges"] == 4
    referent = [r for r in report["results"] if r["variant"] == "headline" and r["mode"] == "referent"][0]
    assert (referent["nodes_with_an_edge"], headline["nodes_with_an_edge"]) == (6, 7)


# ---------------------------------------------------------------------------
# Isolation
# ---------------------------------------------------------------------------


def test_nothing_in_the_package_reads_the_scripts_or_the_graph_packages() -> None:
    banned = {"build_icebug_dir", "bods_network_measures", "networkit", "icebug", "icebug_format"}
    offenders: list[str] = []
    for path in (_BACKEND / "opencheck").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            if any(n.split(".")[0] in banned or n.split(".")[-1] in banned for n in names):
                offenders.append(str(path.relative_to(_BACKEND)))
    assert offenders == []


def test_neither_graph_package_is_a_backend_dependency() -> None:
    text = (_BACKEND / "pyproject.toml").read_text(encoding="utf-8").lower()
    assert "icebug" not in text
