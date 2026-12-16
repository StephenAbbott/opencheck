"""Reading and checking Open Knowledge Format (OKF) v0.2 concept documents.

OpenCheck ships an OKF bundle at ``okf/`` (see ``docs/dev-notes/okf.md``).
This module is the one reader of that bundle: the generator
(``scripts/generate_okf.py``), the viewer (``scripts/generate_okf_viz.py``)
and the tests all parse a concept here, so the three cannot disagree about
what a frontmatter block says.

The spec is https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/okf/SPEC.md
— section numbers in the comments below are its sections.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from typing import Any

import yaml  # type: ignore[import-untyped]

OKF_VERSION = "0.2"

#: Reserved filenames (§3.1): not concepts, and no frontmatter of their own
#: except ``okf_version`` on the bundle root's ``index.md`` (§8, §12).
RESERVED = frozenset({"index.md", "log.md"})

STATUSES = frozenset({"draft", "stable", "deprecated"})

_FENCE_RE = re.compile(r"^(```|~~~).*?^\1[^\n]*$", re.MULTILINE | re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`\n]*`")
_FOOTNOTE_DEF_RE = re.compile(r"^\[\^([^\]\s]+)\]:", re.MULTILINE)
_FOOTNOTE_REF_RE = re.compile(r"\[\^([^\]\s]+)\](?!:)")
_LOG_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class FrontmatterError(ValueError):
    """A concept's frontmatter block is missing, unterminated or not YAML."""


def split_frontmatter(text: str) -> tuple[str | None, str]:
    """``(frontmatter_yaml, body)``; the first is ``None`` when there is no block."""
    if not text.startswith("---"):
        return None, text
    lines = text.split("\n")
    if lines[0].strip() != "---":
        return None, text
    for i in range(1, len(lines)):
        if lines[i].strip() == "---":
            return "\n".join(lines[1:i]), "\n".join(lines[i + 1 :]).lstrip("\n")
    raise FrontmatterError("unterminated frontmatter")


def parse_concept(text: str) -> tuple[dict[str, Any], str]:
    """Parse one concept document into ``(frontmatter, body)``.

    Raises :class:`FrontmatterError` when the block is missing, unterminated,
    not parseable YAML, or not a mapping (§11.1).
    """
    raw, body = split_frontmatter(text)
    if raw is None:
        raise FrontmatterError("missing YAML frontmatter")
    try:
        meta = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise FrontmatterError(f"frontmatter is not valid YAML: {exc.__class__.__name__}") from exc
    if not isinstance(meta, dict):
        raise FrontmatterError("frontmatter is not a mapping")
    return meta, body


def as_datetime(value: Any) -> datetime | None:
    """An OKF timestamp as an aware datetime, or ``None`` when it is not one.

    YAML reads an unquoted ``2026-06-30T14:00:00Z`` as a datetime and a quoted
    one as a string, so both arrive here. §5 asks for an explicit UTC offset; a
    value without one (a bare date, a naive datetime) is not an OKF timestamp.
    """
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else None
    if isinstance(value, date):
        return None
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else None
    return None


def normalize_verified(meta: dict[str, Any]) -> list[dict[str, Any]]:
    """``verified`` as a list of events; a bare mapping is one event (§5.2)."""
    raw = meta.get("verified")
    if isinstance(raw, dict):
        return [raw]
    if isinstance(raw, list):
        return [v for v in raw if isinstance(v, dict)]
    return []


def trust_tier(meta: dict[str, Any]) -> str:
    """``unverified``, ``machine-confirmed`` or ``human-reviewed`` (§5.3)."""
    events = normalize_verified(meta)
    if not events:
        return "unverified"
    if any(str(e.get("by", "")).startswith("human:") for e in events):
        return "human-reviewed"
    return "machine-confirmed"


def status_of(meta: dict[str, Any]) -> str:
    """The lifecycle status; absent means ``stable`` (§5.4)."""
    return str(meta.get("status") or "stable")


def is_stale(meta: dict[str, Any], now: datetime | None = None) -> bool:
    """Whether ``now >= stale_after`` (§5.5). False when the key is absent or unreadable."""
    stale_after = as_datetime(meta.get("stale_after"))
    if stale_after is None:
        return False
    return (now or datetime.now(timezone.utc)) >= stale_after


def _prose(body: str) -> str:
    """The body without code: a ``[^A-Z]`` in a regex is not a citation."""
    return _INLINE_CODE_RE.sub("", _FENCE_RE.sub("", body))


def footnote_definitions(body: str) -> list[str]:
    """Labels of the ``[^label]: …`` definitions in a body, in order."""
    return _FOOTNOTE_DEF_RE.findall(_prose(body))


def footnote_references(body: str) -> list[str]:
    """Labels a body cites as ``[^label]``, in order, without the definitions."""
    prose = _FOOTNOTE_DEF_RE.sub("", _prose(body))
    return _FOOTNOTE_REF_RE.findall(prose)


def _check_event(where: str, event: Any, issues: list[str]) -> None:
    if not isinstance(event, dict):
        issues.append(f"{where} is not a mapping")
        return
    if not str(event.get("by") or "").strip():
        issues.append(f"{where} has no `by`")
    if "at" in event and as_datetime(event["at"]) is None:
        issues.append(f"{where}.at is not an ISO 8601 datetime with a UTC offset")


def concept_issues(meta: dict[str, Any], body: str) -> list[str]:
    """Everything wrong with one concept, as sentences. Empty when it is sound.

    §11 makes only a parseable block and a non-empty ``type`` binding; the rest
    is what a *producer* SHOULD do (§5), and OpenCheck holds its own bundle to
    it — a consumer deciding how far to trust a concept reads exactly these
    fields.
    """
    issues: list[str] = []
    if not str(meta.get("type") or "").strip():
        issues.append("missing or empty required `type` field")
    if "timestamp" in meta:
        issues.append("`timestamp` is the v0.1 key; v0.2 is `generated: { by, at }`")
    if "generated" in meta:
        _check_event("generated", meta["generated"], issues)
    if "verified" in meta:
        raw = meta["verified"]
        if not isinstance(raw, (dict, list)):
            issues.append("`verified` is neither a mapping nor a list")
        else:
            for i, event in enumerate([raw] if isinstance(raw, dict) else raw):
                _check_event(f"verified[{i}]", event, issues)
                if isinstance(event, dict) and "at" not in event:
                    issues.append(f"verified[{i}] has no `at`")
    if "status" in meta and meta["status"] not in STATUSES:
        issues.append(f"`status` is {meta['status']!r}, not draft, stable or deprecated")
    if "stale_after" in meta and as_datetime(meta["stale_after"]) is None:
        issues.append("`stale_after` is not an ISO 8601 datetime with a UTC offset")

    ids: list[str] = []
    sources = meta.get("sources")
    if sources is not None:
        if not isinstance(sources, list):
            issues.append("`sources` is not a list")
        else:
            for i, entry in enumerate(sources):
                if not isinstance(entry, dict):
                    issues.append(f"sources[{i}] is not a mapping")
                    continue
                if not str(entry.get("resource") or "").strip():
                    issues.append(f"sources[{i}] has no `resource`")
                if "last_modified" in entry and as_datetime(entry["last_modified"]) is None:
                    issues.append(
                        f"sources[{i}].last_modified is not an ISO 8601 datetime with a UTC offset"
                    )
                if entry.get("id") is not None:
                    ids.append(str(entry["id"]))
    for dup in sorted({i for i in ids if ids.count(i) > 1}):
        issues.append(f"sources id {dup!r} is used more than once")

    if re.search(r"^#+\s*Citations\s*$", _prose(body), re.MULTILINE):
        issues.append("`# Citations` is the v0.1 heading; v0.2 is `sources` plus footnotes")
    refs = footnote_references(body)
    defs = footnote_definitions(body)
    for label in sorted(set(refs) - set(ids)):
        issues.append(f"footnote [^{label}] names no `sources` id")
    for label in sorted(set(refs) - set(defs)):
        issues.append(f"footnote [^{label}] has no definition")
    for label in sorted(set(defs) - set(refs)):
        issues.append(f"footnote definition [^{label}] is never cited")
    return issues


def index_issues(text: str, *, is_root: bool) -> list[str]:
    """An ``index.md`` carries no frontmatter, save ``okf_version`` at the root (§8)."""
    try:
        raw, _ = split_frontmatter(text)
    except FrontmatterError as exc:
        return [str(exc)]
    if raw is None:
        return ["bundle-root index.md does not declare `okf_version`"] if is_root else []
    if not is_root:
        return ["index.md below the bundle root carries frontmatter"]
    try:
        meta = yaml.safe_load(raw) or {}
    except yaml.YAMLError:
        return ["index.md frontmatter is not valid YAML"]
    issues = []
    if set(meta) - {"okf_version"}:
        issues.append("bundle-root index.md carries keys other than `okf_version`")
    if str(meta.get("okf_version")) != OKF_VERSION:
        issues.append(f"`okf_version` is {meta.get('okf_version')!r}, not {OKF_VERSION!r}")
    return issues


def log_issues(text: str) -> list[str]:
    """Every ``## `` heading of a ``log.md`` is an ISO date (§9)."""
    issues = []
    for line in text.splitlines():
        if line.startswith("## ") and not _LOG_DATE_RE.match(line[3:].strip()):
            issues.append(f"log heading {line[3:].strip()!r} is not YYYY-MM-DD")
    return issues
