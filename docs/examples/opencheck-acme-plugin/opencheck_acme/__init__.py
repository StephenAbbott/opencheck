"""An example OpenCheck source plugin: Acme Registry Data.

The entry point in ``pyproject.toml`` names :data:`plugin`. OpenCheck reads it
at start-up and runs the source beside its own (``docs/source-plugins.md``).
"""

from __future__ import annotations

import json
from importlib import resources
from typing import Any

from opencheck.plugins import SourcePlugin
from opencheck.sources.probes import SourceProbe

from .adapter import AcmeRegistryAdapter
from .hits import build_hit
from .mapper import map_acme_registry


def sample_bundle() -> dict[str, Any]:
    """One ``fetch`` result, read from the fixture, for the contract tests."""
    text = resources.files(__package__).joinpath("fixtures/company.json").read_text("utf-8")
    return {
        "source_id": "acme_registry",
        "local_id": "GB:00102498",
        "company": json.loads(text),
        "is_stub": False,
    }


plugin = SourcePlugin(
    adapter=AcmeRegistryAdapter(),
    mapper=map_acme_registry,
    hit_builder=build_hit,
    display_name="Acme Registry Data",
    official_register=False,
    probe=SourceProbe(
        tier="live",
        subject="BP P.L.C. (GB 00102498)",
        args=("GB:00102498",),
        requires_env=("ACME_REGISTRY_API_KEY",),
    ),
    sample_bundle=sample_bundle,
    sample_local_id="GB:00102498",
    # The source contract this package was built for (opencheck.plugins.
    # SOURCE_API_VERSION). Another major version stops OpenCheck at start-up
    # with both named, rather than failing on the first lookup.
    opencheck_api="1.0",
)
