"""Registry-wide guard: no mapper may emit an invalid ``entityType.subtype``.

Phase 214. ``entityType.subtype`` is a closed codelist in BODS v0.4, and four
mappers wrote the register's own entity-type wording into it for months
without a test noticing: the one libcovebods case that existed validated a
fixture the mapper never read, and three of the mappers had no case at all.
A per-mapper test only protects the mappers someone remembered to test.

So instead of relying on per-mapper coverage, ``tests/conftest.py`` calls
:func:`install` at import time, before any test module is imported. It
replaces every source mapper (``map_*``, but not the ``map_to_*`` exporters)
in the ``opencheck.bods`` namespaces with a wrapper that inspects each
statement the mapper yields or returns. Every existing mapper test fixture
in the suite therefore runs through the check, and so will the next mapper's.

A violation is recorded rather than raised, because many callers (the lookup
router, the batch runner) catch mapper exceptions and degrade the source —
a raise could be swallowed and the test would still pass. The autouse
fixture in ``conftest.py`` fails the test that produced the violation, at
teardown, with the mapper name and the offending value.

``tests/test_entity_subtype_guard.py`` proves the guard is installed on every
mapper, that no module holds an unwrapped reference, and that it catches a
bad statement from each return shape.
"""

from __future__ import annotations

import collections.abc
import datetime as _dt
import functools
import importlib
import pkgutil
import types
from typing import Any, Callable, Iterator

from opencheck import field_sources as _field_sources
from opencheck import provenance as _provenance
from opencheck.bods import identifier_kinds
from opencheck.bods.annotations import person_identifiers_from_annotations
from opencheck.bods.statements import stale_statement_id
from opencheck.bods.validator import (
    address_type_issues,
    annotation_pointer_issues,
    entity_subtype_issue,
    jurisdiction_input_issues,
)
from opencheck.data_dictionary import EXTENSION_KEYS
from tests._bods_schema_keys import non_schema_keys

#: Violations recorded since the last :func:`drain`, as
#: ``(mapper name, statementId, issue)``.
VIOLATIONS: list[tuple[str, str, str]] = []

#: Original (unwrapped) mapper function → its wrapper.
WRAPPED: dict[Callable[..., Any], Callable[..., Any]] = {}

_MARK = "__opencheck_subtype_guard__"


def _namespaces() -> list[types.ModuleType]:
    import opencheck.bods as bods_pkg
    import opencheck.bods.mapper as mapper_mod
    import opencheck.bods.mappers as mappers_pkg

    mods = [bods_pkg, mapper_mod, mappers_pkg]
    for info in pkgutil.iter_modules(mappers_pkg.__path__):
        mods.append(importlib.import_module(f"opencheck.bods.mappers.{info.name}"))
    return mods


def is_source_mapper(name: str, value: Any) -> bool:
    return (
        name.startswith("map_")
        and not name.startswith("map_to_")
        and isinstance(value, types.FunctionType)
    )


#: Mappers that hand on a publisher's own BODS verbatim, whose identifiers
#: are the publisher's to fix, not OpenCheck's (Phase 208: "do not improve"
#: the OECD's statements). Exempt from the identifier-scheme rule only.
PUBLISHER_VERBATIM: frozenset[str] = frozenset({"map_meip"})

#: Mappers that yielded at least one statement since the session began —
#: read by ``test_mapper_contract.py`` to prove every registered source's
#: mapper went through the checks, not just the ones someone tested.
EXERCISED: set[str] = set()

#: Mappers that yielded at least one person or relationship statement — read
#: by ``test_mapper_contract.py`` to check ``knowability.record_only_sources()``
#: against what each source's mapper actually draws.
PEOPLE_OR_RELATIONSHIPS: set[str] = set()

#: Mapper → the ``field_sources`` fields its statements showed, read by
#: ``test_field_sources.py`` to check each adapter's ``supplies``.
FIELDS_SEEN: dict[str, set[str]] = {}


def _unclassified_schemes(stmt: dict) -> list[str]:
    rd = stmt.get("recordDetails") or {}
    idents = list(rd.get("identifiers") or [])
    if stmt.get("recordType") == "person":
        idents += person_identifiers_from_annotations(stmt)
    issues = []
    for ident in idents:
        if not isinstance(ident, dict) or not str(ident.get("id") or "").strip():
            continue
        if identifier_kinds.identifier_kind(ident) == identifier_kinds.UNCLASSIFIED:
            issues.append(
                f"identifier scheme {ident.get('scheme')!r} has no kind: add it to "
                "opencheck.bods.identifier_kinds (SCHEME_KINDS or REGISTER_SCHEMES)"
            )
    return issues


def check_statement(mapper: str, stmt: Any) -> None:
    if not isinstance(stmt, dict):
        return
    EXERCISED.add(mapper)
    if stmt.get("recordType") in ("person", "relationship"):
        PEOPLE_OR_RELATIONSHIPS.add(mapper)
    if mapper.startswith("map_"):
        FIELDS_SEEN.setdefault(mapper, set()).update(
            _field_sources.statement_fields(mapper[len("map_"):], stmt)
        )
    sid = str(stmt.get("statementId") or "?")
    # Phase 239: the risk engine's jurisdiction / identifier input contract.
    for issue in jurisdiction_input_issues(
        stmt, identifier_schemes=mapper not in PUBLISHER_VERBATIM
    ):
        VIOLATIONS.append((mapper, sid, issue))
    # Phase 274: an address type the record kind does not allow (an FtM
    # person's ``registered``). A publisher's own BODS is theirs to fix.
    if mapper not in PUBLISHER_VERBATIM:
        for issue in address_type_issues(stmt):
            VIOLATIONS.append((mapper, sid, issue))
        # An annotation must point at a fragment of its own statement — the
        # ЄДР founder-share notes carried a sentence as their target.
        for issue in annotation_pointer_issues(stmt):
            VIOLATIONS.append((mapper, sid, issue))
        # The Senzing identifier ticket (13 Nov 2026): every scheme a mapper
        # writes has a kind, so the export never guesses whether a number is
        # a register number, a tax number or another database's key.
        for issue in _unclassified_schemes(stmt):
            VIOLATIONS.append((mapper, sid, issue))
    # The content-addressed statementId phase: a statement edited after the
    # factory built it must have been through ``refresh_statement_id``, or
    # its id names content it no longer has.
    if stale_statement_id(stmt):
        VIOLATIONS.append((
            mapper, sid,
            "statementId is stale: recordDetails or recordStatus were edited "
            "after the factory without refresh_statement_id",
        ))
    # The data dictionary: every key a statement carries that BODS v0.4 does
    # not define is a documented extension (``opencheck.data_dictionary.
    # EXTENSIONS``), or a reader meets a key nothing explains. Judged against
    # the schema, not a name prefix — the prefix rule missed legalFormLabel,
    # formerName and identityVerification (post-deploy check, 4 Nov 2026).
    # A publisher's own BODS is theirs to document.
    if mapper not in PUBLISHER_VERBATIM:
        for path, key in non_schema_keys(stmt):
            if key not in EXTENSION_KEYS:
                VIOLATIONS.append((
                    mapper, sid,
                    f"undocumented BODS extension key {key!r} at {path}: register "
                    "it in opencheck.data_dictionary.EXTENSIONS",
                ))
    if stmt.get("recordType") != "entity":
        return
    issue = entity_subtype_issue(stmt.get("recordDetails") or {})
    if issue:
        VIOLATIONS.append((mapper, sid, issue))


#: Liveness values that describe a bulk or committed dataset: data that was
#: true on some earlier day, never "this morning" (Phase 314).
_DATED_LIVENESS = frozenset({"snapshot", "curated"})


def check_dates(mapper: str, stmt: Any, created_under: str) -> None:
    """The two Phase 314 date rules, checked as each statement is built.

    1. A statement mapped under a ``snapshot`` / ``curated`` provenance must
       not be dated today: the dataset was cut, built or harvested on an
       earlier day, and the two-clock model always has one of those to fall
       back to. ``statementDate`` == today here means a bulk adapter declared
       neither clock.
    2. A generator must be drained inside the scope it was created in. Created
       under a real provenance and drained under the stub default means the
       caller closed ``mapping_provenance`` before consuming the statements —
       the Phase 314 ``/deepen`` defect, which dated 41 sources' statements
       today with no ``retrievedAt`` in production.
    """
    if not isinstance(stmt, dict):
        return
    sid = str(stmt.get("statementId") or "?")
    liveness = _provenance.current_mapping_provenance().liveness
    if created_under != "stub" and liveness == "stub":
        VIOLATIONS.append((
            mapper, sid,
            f"built outside the provenance scope it was created in "
            f"({created_under} at the call, stub when drained) — materialise "
            f"the mapper's output inside mapping_provenance",
        ))
    if liveness in _DATED_LIVENESS:
        today = _dt.datetime.now(_dt.timezone.utc).date().isoformat()
        if stmt.get("statementDate") == today:
            VIOLATIONS.append((
                mapper, sid,
                f"statementDate is today under {liveness} provenance — a bulk "
                f"dataset must be dated by its cut (source_as_of) or its build "
                f"(retrieved_at), never by the day it was read",
            ))


def _checked(mapper: str, gen: Iterator[Any], created_under: str) -> Iterator[Any]:
    for stmt in gen:
        check_statement(mapper, stmt)
        check_dates(mapper, stmt, created_under)
        yield stmt


def wrap(fn: Callable[..., Any]) -> Callable[..., Any]:
    if getattr(fn, _MARK, False):
        return fn
    if fn in WRAPPED:
        return WRAPPED[fn]

    @functools.wraps(fn)
    def guarded(*args: Any, **kwargs: Any) -> Any:
        created_under = _provenance.current_mapping_provenance().liveness
        result = fn(*args, **kwargs)
        # Any iterator, not only a generator: the passthrough mappers
        # (``map_bods_gleif``, ``map_bods_uk_psc``, ``map_meip``) return
        # ``iter(list)``, which went through this guard unchecked until
        # Phase 239's coverage test noticed.
        if isinstance(result, collections.abc.Iterator):
            return _checked(fn.__name__, result, created_under)
        statements = getattr(result, "statements", None)
        if isinstance(statements, list):
            for stmt in statements:
                check_statement(fn.__name__, stmt)
                check_dates(fn.__name__, stmt, created_under)
        elif isinstance(result, list):
            for stmt in result:
                check_statement(fn.__name__, stmt)
                check_dates(fn.__name__, stmt, created_under)
        return result

    setattr(guarded, _MARK, True)
    WRAPPED[fn] = guarded
    return guarded


def install() -> None:
    """Wrap every source mapper in every ``opencheck.bods`` namespace."""
    for mod in _namespaces():
        for name, value in list(vars(mod).items()):
            if is_source_mapper(name, value):
                setattr(mod, name, wrap(value))


def drain() -> list[tuple[str, str, str]]:
    found = list(VIOLATIONS)
    VIOLATIONS.clear()
    return found
