"""Sources shipped as their own Python package (Step 4 of the "OpenCheck Out"
ticket).

A provider running its own instance adds its sources without editing
OpenCheck: it publishes a package that declares an entry point in the
``opencheck.sources`` group, named for the source id::

    [project.entry-points."opencheck.sources"]
    acme_data = "opencheck_acme:plugin"

The entry point names a :class:`SourcePlugin` (or a function returning one).
At start-up :func:`load_plugins` reads every installed one and the registry
takes it in beside the built-in adapters (``sources/__init__.py``); from there
the lookup dispatches it, maps its bundle with ``mapper``, builds its card
with ``hit_builder``, and names it in every statement with ``display_name``.
Nothing else in the code is edited. The reader's page is
``docs/source-plugins.md``.

Rules that will be re-derived otherwise:

* **A plugin that cannot load stops the app**, as a mistyped
  ``OPENCHECK_SOURCES_OFF`` does: an instance must never run without a source
  its operator installed and think it did. ``OPENCHECK_LOAD_PLUGINS=0`` turns
  discovery off (the test suite sets it, so a developer's installed plugin
  cannot change a verdict — the dataless-suite rule).
* **A plugin id never replaces a built-in one.** Two sources with one id is
  a start-up error, whichever came first.
* **The mapper is content-addressed here**, so a plugin's statements carry
  ids that name their content whether or not its author used the decorator.
* Everything a plugin is checked against is in :mod:`opencheck.testing`,
  which a provider runs in its own test suite (the pytest plugin).
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # sources/__init__ imports this module: no import at run time
    from .sources.base import SourceAdapter, SourceHit

#: The entry-point group a provider's package declares its sources in.
ENTRY_POINT_GROUP = "opencheck.sources"

#: The version of the source contract a plugin is written against (Step 7 of
#: the "OpenCheck Out" ticket): ``SourceAdapter``, ``SourcePlugin``, the
#: statement factories, ``paid_sources``, ``proprietary``, ``testing``.
#: Semver, apart from the app's calendar version: a minor bump adds names, a
#: major one removes or changes them. ``opencheck.testing.surface`` and
#: ``tests/test_contract_surface.py`` keep it honest. A plugin states the one
#: it was built for in ``SourcePlugin.opencheck_api``.
SOURCE_API_VERSION = "1.0"

#: Switches discovery off when "0", "false" or "no".
ENV_SWITCH = "OPENCHECK_LOAD_PLUGINS"

_ID_SHAPE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")

#: A hit builder: ``(fetch result, local id, lookup context) -> SourceHit``.
HitBuilder = Callable[[dict, str, Any], "SourceHit | None"]


class PluginError(RuntimeError):
    """An installed source plugin that cannot be taken in. Raised at start-up."""


@dataclass(frozen=True)
class SourcePlugin:
    """Everything OpenCheck needs to run one provider source.

    ``adapter`` is the source (a :class:`SourceAdapter`; its ``id`` is the
    source id). ``mapper`` turns a ``fetch`` result into BODS v0.4 statements,
    built with the factories in ``opencheck.bods.statements``. ``hit_builder``
    makes the card a lookup shows; it is required when the adapter is reached
    by the lookup (``lookup_derivers``, ``lookup_dispatch_keys`` or
    ``lookup_by_registration``). ``display_name`` is the name statements give
    the source (``source.description``); blank means ``adapter.info.name``.
    ``official_register`` marks the source as the official register
    (``source.type`` ``officialRegister``) — say so only of a register's own
    data. ``probe`` is an ``opencheck.sources.probes.SourceProbe`` for the
    weekly health sweep. ``sample_bundle`` (a zero-argument function returning
    one ``fetch`` result, read from a fixture) and ``sample_local_id`` feed
    the contract tests (:mod:`opencheck.testing`).
    """

    adapter: SourceAdapter
    mapper: Callable[..., Iterable[dict[str, Any]]]
    hit_builder: HitBuilder | None = None
    display_name: str = ""
    official_register: bool = False
    probe: Any = None
    sample_bundle: Callable[[], dict[str, Any]] | None = None
    sample_local_id: str = ""
    #: The source contract this plugin was built for: ``"1"`` or ``"1.0"``
    #: (:data:`SOURCE_API_VERSION`). Another major version, or a later minor
    #: one, stops the app at start-up with the two versions named. Blank is
    #: accepted and logged: declare it.
    opencheck_api: str = ""
    #: Where the plugin came from (``package==version``), filled in by
    #: :func:`load_plugins`; shown on ``GET /instance``.
    origin: str = field(default="", compare=False)

    @property
    def source_id(self) -> str:
        return self.adapter.id

    @property
    def name(self) -> str:
        return self.display_name or self.adapter.info.name

    def reached_by_lookup(self) -> bool:
        adapter = self.adapter
        return bool(adapter.lookup_keys()) or bool(
            getattr(adapter, "lookup_by_registration", False)
        )


def plugin_setting(name: str, default: str = "") -> str:
    """A plugin's own setting (its API key), read where OpenCheck reads its
    own: the environment first, then the ``.env`` files ``config.py`` reads.
    A plugin cannot add fields to ``Settings``, so this is how it reads a key
    set the same way as every other one."""
    value = os.environ.get(name)
    if value is not None:
        return value.strip()
    from .config import _resolved_env_files

    for path in _resolved_env_files():
        if not os.path.isfile(path):
            continue
        from dotenv import dotenv_values

        found = dotenv_values(path).get(name)
        if found is not None:
            return str(found).strip()
    return default


def plugins_enabled(environ: dict[str, str] | None = None) -> bool:
    value = (environ if environ is not None else os.environ).get(ENV_SWITCH, "")
    return value.strip().lower() not in ("0", "false", "no", "off")


def check_plugin(plugin: Any, *, name: str, builtin_ids: Iterable[str] = ()) -> list[str]:
    """What is wrong with ``plugin`` as the source the entry point ``name``
    declares; an empty list when nothing is. Shared by the loader and the
    contract tests, so the two cannot disagree."""
    from .sources.base import SourceAdapter

    if not isinstance(plugin, SourcePlugin):
        return [f"entry point {name!r} gives {type(plugin).__name__}, not a SourcePlugin"]
    problems: list[str] = []
    adapter = plugin.adapter
    if not isinstance(adapter, SourceAdapter):
        return [f"{name!r}: adapter is {type(adapter).__name__}, not a SourceAdapter"]
    sid = getattr(adapter, "id", "")
    if sid != name:
        problems.append(f"entry point {name!r} names an adapter with id {sid!r}")
    if not _ID_SHAPE.match(sid or ""):
        problems.append(f"{sid!r}: a source id is lower case letters, digits and _")
    if sid in set(builtin_ids):
        problems.append(f"{sid!r}: OpenCheck already has a source with this id")
    try:
        info = adapter.info
    except Exception as exc:  # noqa: BLE001 - reported, never raised past here
        from .secret_scrub import describe_exception

        problems.append(f"{sid!r}: adapter.info failed ({describe_exception(exc)})")
    else:
        if info.id != sid:
            problems.append(f"{sid!r}: info.id is {info.id!r}")
        if not (info.name or "").strip():
            problems.append(f"{sid!r}: info.name is blank")
        if not (info.license or "").strip():
            problems.append(f"{sid!r}: info.license is blank")
    api_problem = api_mismatch(plugin.opencheck_api)
    if api_problem:
        problems.append(f"{sid!r}: {api_problem}")
    if not callable(plugin.mapper):
        problems.append(f"{sid!r}: mapper is not callable")
    if plugin.reached_by_lookup() and not callable(plugin.hit_builder):
        problems.append(
            f"{sid!r}: the lookup reaches this source, so it needs a hit_builder"
        )
    if getattr(adapter, "lookup_by_registration", False):
        bad = sorted(
            c for c in adapter.registration_countries
            if not (len(c) == 2 and c.isalpha() and c.isupper())
        )
        if bad:
            problems.append(
                f"{sid!r}: registration_countries must be ISO alpha-2 codes, not {bad}"
            )
    return problems


def api_mismatch(declared: str, running: str = SOURCE_API_VERSION) -> str | None:
    """Why a plugin built for source contract ``declared`` cannot run on this
    OpenCheck, or ``None`` when it can (or declares none)."""
    declared = (declared or "").strip()
    if not declared:
        return None
    try:
        want_major, _, want_minor = declared.partition(".")
        want = (int(want_major), int(want_minor or 0))
        have_major, _, have_minor = running.partition(".")
        have = (int(have_major), int(have_minor or 0))
    except ValueError:
        return f"opencheck_api {declared!r} is not a version such as \"1\" or \"1.0\""
    if want[0] != have[0] or want[1] > have[1]:
        return (
            f"built for source contract {declared}, and this OpenCheck runs "
            f"{running}; see CHANGELOG.md for what changed"
        )
    return None


def _distribution_of(entry_point: Any) -> str:
    dist = getattr(entry_point, "dist", None)
    if dist is None:
        return ""
    try:
        return f"{dist.metadata['Name']}=={dist.version}"
    except Exception:  # noqa: BLE001
        return ""


def discover(environ: dict[str, str] | None = None) -> list[Any]:
    """The installed entry points in :data:`ENTRY_POINT_GROUP`, by name."""
    if not plugins_enabled(environ):
        return []
    from importlib.metadata import entry_points

    found = list(entry_points(group=ENTRY_POINT_GROUP))
    names = [ep.name for ep in found]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        raise PluginError(
            "Two installed packages declare the source " + ", ".join(map(repr, twice))
        )
    return sorted(found, key=lambda ep: ep.name)


def load_entry_point(entry_point: Any, *, builtin_ids: Iterable[str] = ()) -> SourcePlugin:
    """One entry point → a checked :class:`SourcePlugin`, or PluginError."""
    from .secret_scrub import describe_exception

    try:
        obj = entry_point.load()
        plugin = obj() if callable(obj) and not isinstance(obj, SourcePlugin) else obj
    except Exception as exc:  # noqa: BLE001
        raise PluginError(
            f"The source plugin {entry_point.name!r} could not be loaded: "
            f"{describe_exception(exc)}"
        ) from exc
    problems = check_plugin(plugin, name=entry_point.name, builtin_ids=builtin_ids)
    if problems:
        raise PluginError(
            f"The source plugin {entry_point.name!r} cannot run: " + "; ".join(problems)
        )
    from dataclasses import replace

    if not plugin.opencheck_api:
        import logging

        logging.getLogger(__name__).warning(
            "source plugin %r does not say which source contract it was built "
            "for; set SourcePlugin(opencheck_api=%r)",
            entry_point.name, SOURCE_API_VERSION,
        )
    return replace(plugin, origin=_distribution_of(entry_point))


def load_plugins(
    builtin_ids: Iterable[str], environ: dict[str, str] | None = None
) -> dict[str, SourcePlugin]:
    """Every installed source plugin, checked, by source id."""
    builtin = frozenset(builtin_ids)
    return {
        ep.name: load_entry_point(ep, builtin_ids=builtin) for ep in discover(environ)
    }


#: The plugins this process took in, by source id (``sources/__init__``).
PLUGINS: dict[str, SourcePlugin] = {}


def install(plugins: dict[str, SourcePlugin]) -> None:
    """Register what the core reads by source id: the statements' source name
    and type, the mapper, the probe. Called once, from ``sources/__init__``,
    before anything that copies those tables is imported."""
    from .bods import statements

    PLUGINS.update(plugins)
    for sid, plugin in plugins.items():
        statements.SOURCE_NAMES[sid] = plugin.name
    official = {sid for sid, p in plugins.items() if p.official_register}
    if official:
        statements.OFFICIAL_REGISTER_SOURCES = (
            statements.OFFICIAL_REGISTER_SOURCES | frozenset(official)
        )
    probes = [(sid, p.probe) for sid, p in plugins.items() if p.probe is not None]
    if probes:
        from .sources import probes as _probes

        for sid, probe in probes:
            _probes.PROBES.setdefault(sid, probe)


_WRAPPED: dict[str, Callable[..., Any]] = {}


def mapper_for(source_id: str) -> Callable[..., Any] | None:
    """A plugin's mapper, content-addressed (``bods.statements``), or None."""
    plugin = PLUGINS.get(source_id)
    if plugin is None:
        return None
    if source_id not in _WRAPPED:
        from .bods.statements import content_addressed

        _WRAPPED[source_id] = content_addressed(plugin.mapper)
    return _WRAPPED[source_id]


def hit_builder_for(source_id: str) -> HitBuilder | None:
    plugin = PLUGINS.get(source_id)
    return plugin.hit_builder if plugin is not None else None


def describe() -> list[dict[str, str]]:
    """The plugins this instance runs, for ``GET /instance``."""
    return [
        {"id": sid, "name": p.name, "package": p.origin, "opencheck_api": p.opencheck_api}
        for sid, p in sorted(PLUGINS.items())
    ]


__all__ = [
    "ENTRY_POINT_GROUP",
    "ENV_SWITCH",
    "SOURCE_API_VERSION",
    "api_mismatch",
    "PLUGINS",
    "PluginError",
    "SourcePlugin",
    "check_plugin",
    "describe",
    "discover",
    "hit_builder_for",
    "install",
    "load_plugins",
    "mapper_for",
    "plugin_setting",
]
