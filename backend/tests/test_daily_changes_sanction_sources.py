"""A sanctions list's own change on /changes and the watchlist.

The "Use OpenSanctions' new Sanction dates" ticket (17 Dec 2026), part 2:
a Sanction whose ``modifiedAt`` moves into the delta's window names a change
the source made, which /changes files under Record changes as
``os_source_changed``; OpenSanctions' own reprocessing (the same
``modifiedAt``) is not one. The watchlist only rewords a re-run it already
queued.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from opencheck import daily_changes as dc
from opencheck import watchlist as wl
from tests.test_daily_changes import V1, V2, V3, _Client, _os, env  # noqa: F401
from tests.test_gleif_mirror_store import EASY


def _sanction(sid: str, target: str = "os-easy", *, modified: str | None = "2026-09-07",
              datasets: list[str] | None = None) -> dict[str, Any]:
    props: dict[str, Any] = {"entity": [target], "authority": ["SECRET AUTHORITY"]}
    if modified:
        props["modifiedAt"] = [modified]
    return {"id": sid, "schema": "Sanction", "properties": props, "datasets": datasets or ["us_ofac_sdn"]}


# ---------------------------------------------------------------------------
# Pure parts
# ---------------------------------------------------------------------------


def test_a_sanction_is_remembered_by_its_targets_lists_and_latest_change() -> None:
    s = _sanction("s1")
    s["properties"]["modifiedAt"] = ["2025-01-02", "2026-09-07T10:00:00"]
    assert dc.os_sanction_projection(s) == {
        "entities": ["os-easy"], "datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07",
    }
    assert dc.os_sanction_projection(_os("os-easy")) is None
    assert dc.os_sanction_projection(_sanction("s2", modified=None))["modified_at"] is None
    assert "SECRET" not in json.dumps(dc.os_sanction_projection(s))


def test_the_window_runs_seven_days_back_to_the_versions_day() -> None:
    assert dc.source_changed_in_window("2026-09-08", "2026-09-08")
    assert dc.source_changed_in_window("2026-09-01", "2026-09-08")
    assert not dc.source_changed_in_window("2026-08-31", "2026-09-08")
    assert not dc.source_changed_in_window("2026-09-09", "2026-09-08")
    assert not dc.source_changed_in_window(None, "2026-09-08")


def test_only_a_moved_modified_at_in_the_window_is_a_source_change() -> None:
    cur = {"entities": ["a"], "datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07"}
    day = "2026-09-08"
    assert dc.grade_os_sanction("MOD", None, cur, day=day) == {
        "datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07",
    }
    assert dc.grade_os_sanction("MOD", {**cur, "modified_at": "2026-01-01"}, cur, day=day)
    # OpenSanctions reprocessed it: the same modifiedAt is no change at the source.
    assert dc.grade_os_sanction("MOD", dict(cur), cur, day=day) is None
    assert dc.grade_os_sanction("MOD", None, {**cur, "modified_at": "2024-05-01"}, day=day) is None
    assert dc.grade_os_sanction("MOD", None, {**cur, "modified_at": None}, day=day) is None
    assert dc.grade_os_sanction("DEL", cur, None, day=day) is None
    assert dc.REASON_BAND["os_source_changed"] == dc.RECORD


def test_the_seed_keeps_only_sanctions_naming_an_lei_bearing_organisation() -> None:
    lines = [json.dumps(e) for e in (
        _os("os-easy"), _os("os-nolei", lei=None),
        _sanction("s1"), _sanction("s2", target="os-nolei"),
        {**_sanction("s3"), "properties": {"entity": ["os-easy", "os-nolei"], "modifiedAt": ["2026-01-01"]}},
    )]
    states, sanctions = dc.seed_all(lines)
    assert set(states) == {"os-easy"}
    assert set(sanctions) == {"s1", "s3"}
    assert sanctions["s3"]["entities"] == ["os-easy"]
    assert dc.seed_states(lines) == states
    _, only = dc.seed_all(lines, org_ids={"os-nolei"})
    assert set(only) == {"s2", "s3"}


# ---------------------------------------------------------------------------
# Through the tick
# ---------------------------------------------------------------------------


def test_a_source_change_is_a_record_row_naming_the_list_and_the_day(env: Path) -> None:  # noqa: F811
    client = _Client()
    client.catalog = {"datasets": [
        {"name": "us_ofac_sdn", "title": "US OFAC Specially Designated Nationals (SDN) List",
         "tags": ["list.sanction"]},
    ]}
    client.versions = [V1]
    client.full[V1] = [_os("os-easy", topics=["sanction"]), _sanction("s1", modified="2024-05-01")]
    result = dc.opensanctions_tick(client)
    store = dc.get_store()
    assert result["seeded"] == 1 and store.sanction_count() == 1
    assert store.get_meta(dc.OS_SANCTIONS_META) == V1

    client.versions = [V1, V2, V3]
    # V2: the list changed its entry (modifiedAt moved into the window).
    client.deltas[V2] = [{"op": "MOD", "entity": _sanction("s1", modified="2026-09-07")}]
    # V3: OpenSanctions reprocessed it; modifiedAt did not move.
    client.deltas[V3] = [{"op": "MOD", "entity": _sanction("s1", modified="2026-09-07")}]
    dc.opensanctions_tick(client)

    (row,) = store.day("2026-09-08", dc.BANDS)
    assert row["lei"] == EASY and row["band"] == dc.RECORD
    assert row["reasons"] == ["os_source_changed"]
    assert row["changes"] == [{"source_changed": [{"datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07"}]}]
    assert row["ref"]["opensanctions_id"] == "os-easy"
    assert "SECRET" not in json.dumps(row)
    assert store.day("2026-09-09", dc.BANDS) == []
    payload = dc.day_payload("2026-09-08", dc.BANDS)
    assert payload["dataset_titles"] == {"us_ofac_sdn": "US OFAC Specially Designated Nationals (SDN) List"}


def test_a_source_change_folds_into_the_listing_row_of_the_same_delta(env: Path) -> None:  # noqa: F811
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy")]
    dc.opensanctions_tick(client)
    client.versions = [V1, V2]
    # The Sanction comes first in the file; the organisation it names is
    # graded first all the same.
    client.deltas[V2] = [
        {"op": "ADD", "entity": _sanction("s9", modified="2026-09-08")},
        {"op": "MOD", "entity": _os("os-easy", topics=["sanction"], datasets=["x", "us_ofac_sdn"])},
    ]
    dc.opensanctions_tick(client)
    (row,) = dc.get_store().day("2026-09-08", dc.BANDS)
    assert row["band"] == dc.HEADLINE
    assert row["reasons"] == ["os_list_added", "os_topic_added", "os_source_changed"]
    assert {"source_changed": [{"datasets": ["us_ofac_sdn"], "modified_at": "2026-09-08"}]} in row["changes"]


def test_a_store_from_before_the_sanctions_were_kept_reads_them_once(env: Path) -> None:  # noqa: F811
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy"), _sanction("s1", modified="2026-09-07")]
    dc.opensanctions_tick(client)
    store = dc.get_store()
    # As a store seeded before the upgrade: no Sanctions, no marker.
    store.sanctions_replace_all({})
    store.set_meta(dc.OS_SANCTIONS_META, None)
    client.versions = [V1, V2]
    client.deltas[V2] = [{"op": "MOD", "entity": _sanction("s1", modified="2026-09-07")}]
    result = dc.opensanctions_tick(client)
    assert result["sanctions_seeded"] == 1
    assert store.get_meta(dc.OS_SANCTIONS_META) == V1
    # Read from the full file first, the unchanged modifiedAt is no row.
    assert store.day("2026-09-08", dc.BANDS) == []


# ---------------------------------------------------------------------------
# The watchlist: rewords, never queues
# ---------------------------------------------------------------------------


def test_the_watchlist_trigger_names_the_lists_own_change() -> None:
    watched = {EASY: ["Easy Ltd"]}
    lines = [json.dumps(r) for r in (
        {"op": "MOD", "entity": _os("os-easy", topics=["sanction"])},
        {"op": "MOD", "entity": _sanction("s1", modified="2026-09-07")},
        {"op": "MOD", "entity": _sanction("s-old", modified="2020-01-01")},
    )]
    (item,) = wl.scan_os_delta(lines, watched, V2)
    assert item["trigger"]["source_changed"] == [{"datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07"}]


def test_a_sanction_alone_queues_no_watchlist_rerun() -> None:
    watched = {EASY: ["Easy Ltd"]}
    lines = [json.dumps({"op": "MOD", "entity": _sanction("s1", modified="2026-09-07")})]
    assert wl.scan_os_delta(lines, watched, V2) == []


def test_the_feed_entry_says_the_list_changed_its_entry() -> None:
    from opencheck.routers.watch import _entry_content

    text = _entry_content({
        "tier": wl.TIER_OPENSANCTIONS,
        "trigger": {
            "version": V2, "op": "MOD", "caption": "Easy Ltd", "matched_on": "lei",
            "datasets": ["us_ofac_sdn"],
            "source_changed": [{"datasets": ["us_ofac_sdn"], "modified_at": "2026-09-07"}],
        },
        "changes": [],
    })
    assert "The list itself changed its entry: us_ofac_sdn, on " in text
    assert "2026-09-07" not in text.split("The list itself")[1]
