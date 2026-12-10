"""OpenCheck's contract, one test per rule (``opencheck.testing``)."""

from __future__ import annotations

from opencheck.testing import SourceContract

from opencheck_acme import plugin


class TestAcmeRegistryContract(SourceContract):
    plugin = plugin
