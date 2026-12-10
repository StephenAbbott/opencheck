"""The contract a source plugin meets, as checks a provider runs offline.

Each check takes a :class:`~opencheck.plugins.SourcePlugin` and returns what
is wrong with it — an empty list when nothing is — so the same rules serve
the start-up loader, these tests and OpenCheck's own test of its example
plugin. They need no network and no key: a check that would reach one runs
with live calls off and every socket refused, and says so if the source tried.

What the checks hold a plugin to, and why each matters on a provider's own
instance:

* **well formed** — the loader's own checks (``plugins.check_plugin``): an id
  that matches the entry point and no built-in source, a name, a licence, a
  hit builder when the lookup reaches the source;
* **offline search and fetch** — with live calls off the source answers
  with a placeholder and sends nothing: a keyless instance must start and run
  every other source;
* **the mapper** — on the plugin's sample bundle, statements that pass
  OpenCheck's BODS checks (shape, ISO countries, schemes on identifiers,
  address types, annotation pointers, entity subtypes), that name the source
  by its id and its display name, and whose ids name their content;
* **nothing for a stub** — a bundle that was not read maps to no statement,
  so "not read" never reads as a record;
* **the card** — on the sample bundle, a hit for this source, keyed by the
  sample id, with a finding sentence;
* **country + number** — a ``lookup_by_registration`` source's ``fetch``
  takes ``registration=`` and reads its own ``<country>:<number>`` id.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import socket
from collections.abc import Callable, Iterator
from typing import Any

from ..plugins import SourcePlugin, check_plugin

#: A real LEI shape for the lookup context the hit builder is given.
_SAMPLE_LEI = "5493000IBP32UQZ0KL24"


class _NetworkUsed(OSError):
    """Raised in place of a connection while a check runs offline."""


@contextlib.contextmanager
def offline() -> Iterator[list[str]]:
    """Live calls off and every socket refused; yields the hosts tried."""
    from ..config import get_settings

    tried: list[str] = []
    saved_env = {k: os.environ.get(k) for k in ("OPENCHECK_ALLOW_LIVE",)}
    os.environ["OPENCHECK_ALLOW_LIVE"] = "false"
    get_settings.cache_clear()
    real_connect = socket.socket.connect
    real_getaddrinfo = socket.getaddrinfo

    def _connect(self: socket.socket, address: Any) -> None:  # noqa: ARG001
        tried.append(str(address))
        raise _NetworkUsed(f"network call during an offline check: {address!r}")

    def _getaddrinfo(host: Any, *args: Any, **kwargs: Any) -> Any:
        if host in (None, "localhost", "127.0.0.1", "::1"):
            return real_getaddrinfo(host, *args, **kwargs)
        tried.append(str(host))
        raise _NetworkUsed(f"name lookup during an offline check: {host!r}")

    socket.socket.connect = _connect  # type: ignore[method-assign,assignment]
    socket.getaddrinfo = _getaddrinfo  # type: ignore[assignment]
    try:
        yield tried
    finally:
        socket.socket.connect = real_connect  # type: ignore[method-assign,assignment]
        socket.getaddrinfo = real_getaddrinfo  # type: ignore[assignment]
        for key, value in saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        get_settings.cache_clear()


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


def _builtin_ids() -> frozenset[str]:
    from ..sources import ALL_SOURCES, PLUGIN_SOURCES

    return frozenset(ALL_SOURCES) - PLUGIN_SOURCES


def _sample(plugin: SourcePlugin) -> dict[str, Any] | None:
    return plugin.sample_bundle() if plugin.sample_bundle is not None else None


def check_well_formed(plugin: SourcePlugin) -> list[str]:
    problems = check_plugin(plugin, name=plugin.source_id, builtin_ids=_builtin_ids())
    if plugin.sample_bundle is None:
        problems.append("no sample_bundle: the mapper and the card cannot be checked")
    if plugin.reached_by_lookup() and not plugin.sample_local_id:
        problems.append("no sample_local_id: the card cannot be checked")
    if plugin.probe is not None and not callable(getattr(plugin.adapter, plugin.probe.method, None)):
        problems.append(f"the probe calls {plugin.probe.method!r}, which the adapter lacks")
    # Step 5 (opencheck.proprietary): a licence that says "Proprietary" on an
    # adapter that does not say proprietary = True would let the data into
    # every export and saved report.
    try:
        license_id = str(plugin.adapter.info.license or "")
    except Exception:  # noqa: BLE001 - reported by the other checks
        license_id = ""
    if license_id.strip().lower() == "proprietary" and not getattr(
        plugin.adapter, "proprietary", False
    ):
        problems.append(
            "the licence is 'Proprietary' but the adapter does not set proprietary = True, "
            "so its data would reach exports and saved reports"
        )
    return problems


def check_offline_search(plugin: SourcePlugin) -> list[str]:
    from ..sources.base import SearchKind

    problems: list[str] = []
    with offline() as tried:
        try:
            hits = _run(plugin.adapter.search("Example Holdings", SearchKind.ENTITY))
        except Exception as exc:  # noqa: BLE001
            from ..secret_scrub import describe_exception

            return [f"search raised with live calls off ({describe_exception(exc)})"]
    if tried:
        problems.append(f"search reached the network with live calls off: {tried[:3]}")
    for hit in hits or []:
        if hit.source_id != plugin.source_id:
            problems.append(f"a search hit names source {hit.source_id!r}")
        if not hit.is_stub:
            problems.append("a search hit with live calls off is not marked is_stub")
    return problems


def check_offline_fetch(plugin: SourcePlugin) -> list[str]:
    local_id = plugin.sample_local_id
    if not local_id:
        return []
    with offline() as tried:
        try:
            bundle = _run(plugin.adapter.fetch(local_id))
        except Exception as exc:  # noqa: BLE001
            from ..secret_scrub import describe_exception

            return [f"fetch raised with live calls off ({describe_exception(exc)})"]
    problems: list[str] = []
    if tried:
        problems.append(f"fetch reached the network with live calls off: {tried[:3]}")
    if not isinstance(bundle, dict) or not bundle.get("is_stub"):
        problems.append("fetch with live calls off did not return a bundle marked is_stub")
    else:
        statements = list(_map(plugin, bundle))
        if statements:
            problems.append(f"the mapper drew {len(statements)} statements from a stub")
    return problems


def _map(plugin: SourcePlugin, bundle: dict[str, Any]) -> list[dict[str, Any]]:
    from .. import plugins as _plugins
    from ..bods.statements import content_addressed
    from ..provenance import Provenance, _utcnow, mapping_provenance

    mapper = _plugins.mapper_for(plugin.source_id) if plugin.source_id in _plugins.PLUGINS else None
    mapper = mapper or content_addressed(plugin.mapper)
    with mapping_provenance(Provenance(liveness="live", retrieved_at=_utcnow())):
        statements = list(mapper(bundle))
    return [s for s in statements if isinstance(s, dict)]


def _register_name(plugin: SourcePlugin) -> None:
    """Statements name their source from ``SOURCE_NAMES``; a plugin checked
    without being installed is named there for the check."""
    from ..bods import statements

    statements.SOURCE_NAMES.setdefault(plugin.source_id, plugin.name)


def check_mapper(plugin: SourcePlugin) -> list[str]:
    bundle = _sample(plugin)
    if bundle is None:
        return []
    _register_name(plugin)
    from ..bods.statements import stale_statement_id
    from ..bods.validator import (
        address_type_issues,
        annotation_pointer_issues,
        entity_subtype_issue,
        jurisdiction_input_issues,
        validate_shape,
    )

    try:
        statements = _map(plugin, bundle)
    except Exception as exc:  # noqa: BLE001
        from ..secret_scrub import describe_exception

        return [f"the mapper raised on the sample bundle ({describe_exception(exc)})"]
    if not statements:
        return ["the mapper drew no statement from the sample bundle"]
    problems = [f"BODS shape: {issue}" for issue in validate_shape(statements)]
    for stmt in statements:
        sid = stmt.get("statementId", "?")
        source = stmt.get("source") or {}
        if source.get("opencheckSourceId") != plugin.source_id:
            problems.append(f"{sid}: source.opencheckSourceId is not {plugin.source_id!r}")
        if source.get("description") != plugin.name:
            problems.append(f"{sid}: source.description is not {plugin.name!r}")
        for issue in (
            jurisdiction_input_issues(stmt)
            + address_type_issues(stmt)
            + annotation_pointer_issues(stmt)
        ):
            problems.append(f"{sid}: {issue}")
        details = stmt.get("recordDetails") or {}
        if stmt.get("recordType") == "entity":
            subtype_issue = entity_subtype_issue(details)
            if subtype_issue:
                problems.append(f"{sid}: {subtype_issue}")
        if stale_statement_id(stmt):
            problems.append(f"{sid}: statementId does not name the statement's content")
    return problems


def check_hit_builder(plugin: SourcePlugin) -> list[str]:
    if not plugin.reached_by_lookup() or plugin.hit_builder is None:
        return []
    bundle = _sample(plugin)
    if bundle is None or not plugin.sample_local_id:
        return []
    from ..routers.hit_builders import _LookupCtx

    ctx = _LookupCtx(lei=_SAMPLE_LEI, legal_name="Example Holdings Limited")
    try:
        hit = plugin.hit_builder(bundle, plugin.sample_local_id, ctx)
    except Exception as exc:  # noqa: BLE001
        from ..secret_scrub import describe_exception

        return [f"the hit builder raised on the sample bundle ({describe_exception(exc)})"]
    if hit is None:
        return ["the hit builder made no card from the sample bundle"]
    problems: list[str] = []
    if hit.source_id != plugin.source_id:
        problems.append(f"the card names source {hit.source_id!r}")
    if hit.hit_id != plugin.sample_local_id:
        problems.append(
            f"the card's hit_id {hit.hit_id!r} is not the id it was built for "
            f"({plugin.sample_local_id!r}): a re-fetch would ask for another record"
        )
    if not (hit.finding or "").strip():
        problems.append("the card has no finding sentence")
    if hit.is_stub:
        problems.append("the card from a read record is marked is_stub")
    return problems


def check_registration(plugin: SourcePlugin) -> list[str]:
    adapter = plugin.adapter
    if not getattr(adapter, "lookup_by_registration", False):
        return []
    from ..sources.base import parse_registration_local_id

    problems: list[str] = []
    params = inspect.signature(adapter.fetch).parameters
    if "registration" not in params:
        problems.append("fetch takes no registration= keyword")
    if plugin.sample_local_id:
        try:
            parse_registration_local_id(plugin.sample_local_id)
        except ValueError:
            problems.append(
                f"sample_local_id {plugin.sample_local_id!r} is not <country>:<number>"
            )
    return problems


#: Every check, by the name its test carries.
CONTRACT_CHECKS: dict[str, Callable[[SourcePlugin], list[str]]] = {
    "well_formed": check_well_formed,
    "offline_search": check_offline_search,
    "offline_fetch": check_offline_fetch,
    "mapper": check_mapper,
    "hit_builder": check_hit_builder,
    "registration": check_registration,
}


def check_all(plugin: SourcePlugin) -> dict[str, list[str]]:
    """Every check's problems, by check name; only the checks that found any."""
    out = {name: check(plugin) for name, check in CONTRACT_CHECKS.items()}
    return {name: problems for name, problems in out.items() if problems}


def _assert_none(problems: list[str]) -> None:
    # An explicit message: pytest does not rewrite asserts in an installed
    # package, so a bare ``== []`` would fail with no word of why.
    assert not problems, "\n".join(problems)


class SourceContract:
    """The contract as pytest tests. In a provider's suite::

        from opencheck.testing import SourceContract
        from opencheck_acme import plugin

        class TestAcmeContract(SourceContract):
            plugin = plugin

    Each check is one test, so a failure names the rule it broke.
    """

    plugin: SourcePlugin | None = None

    def _plugin(self) -> SourcePlugin:
        plugin = type(self).plugin
        assert isinstance(plugin, SourcePlugin), (
            "set `plugin = <your SourcePlugin>` on the SourceContract subclass"
        )
        return plugin

    def test_well_formed(self) -> None:
        _assert_none(check_well_formed(self._plugin()))

    def test_offline_search(self) -> None:
        _assert_none(check_offline_search(self._plugin()))

    def test_offline_fetch(self) -> None:
        _assert_none(check_offline_fetch(self._plugin()))

    def test_mapper(self) -> None:
        _assert_none(check_mapper(self._plugin()))

    def test_hit_builder(self) -> None:
        _assert_none(check_hit_builder(self._plugin()))

    def test_registration(self) -> None:
        _assert_none(check_registration(self._plugin()))


__all__ = [
    "CONTRACT_CHECKS",
    "SourceContract",
    "check_all",
    "offline",
]
