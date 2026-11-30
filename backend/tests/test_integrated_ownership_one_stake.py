"""One stake per holder per company within a source (the "at least 100%" ticket).

MARMINT OÜ (``984500BFCE10PE3FCE29``), read by the weekly production explorer
on 30 Nov 2026: the e-Business Register states Andrus Roosaare's 100%
shareholding and, separately, his beneficial-owner entry ("direct
participation") with no share. The share-less row is the same holding; it
must not turn 100% into "at least 100%". The shape itself is a case in
``integratedOwnershipCases.json``, run by both sides.
"""

from __future__ import annotations

from opencheck.bods.mappers.estonia import _ee_share_value
from opencheck.ownership_math import Edge, integrated_ownership


def test_a_share_less_reading_gives_way_to_a_stated_one() -> None:
    for edges in (
        [Edge("P", "M", 1.0, 1.0), Edge("P", "M", 0.0, None)],
        [Edge("P", "M", 0.0, None), Edge("P", "M", 1.0, 1.0)],
    ):
        r = integrated_ownership(edges, {"P"}, "M")
        assert (r.minimum, r.maximum, r.incomplete) == (100.0, 100.0, False)


def test_an_open_band_still_leaves_the_figure_open() -> None:
    # "at least 25%" states a share; it is not the same as no share.
    r = integrated_ownership(
        [Edge("P", "M", 0.3, 0.3), Edge("P", "M", 0.25, None)], {"P"}, "M"
    )
    assert r.minimum == 30.0 and r.maximum is None and r.incomplete


def test_only_share_less_readings_stay_unknown() -> None:
    r = integrated_ownership(
        [Edge("P", "M", 0.0, None), Edge("P", "M", 0.0, None)], {"P"}, "M"
    )
    assert r.minimum is None


def test_share_value_reads_the_same_on_every_path() -> None:
    assert _ee_share_value("2500.00") == _ee_share_value("2500.000000") == "2500.00"
    assert _ee_share_value("12.3456000") == "12.3456"
    assert _ee_share_value("n/a") == "n/a"
