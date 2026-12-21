#!/usr/bin/env python3
"""Cut a tagged release of OpenCheck (Step 7 of the "OpenCheck Out" ticket).

A provider running its own instance needs a known point to upgrade from, not
a ``main`` that moves several phases a day. Stephen chose (12 Dec 2026) a
release on the 1st of each month, plus one by hand when he wants it:
``.github/workflows/release.yml`` runs this script for both.

Versions are calendar versions, ``YYYY.MM.N``: the first release in a month
is ``.0``, a second one by hand ``.1``. The git tag is ``v<version>``; the
``v`` keeps code tags apart from the data releases (``borme-index``,
``bods-series-2026-12`` …), which are untouched. The version lives in six
files, kept equal (``--check``, run by ``tests/test_release.py``):
``backend/opencheck/__init__.py``, ``backend/pyproject.toml``,
``backend/uv.lock``, ``frontend/package.json``,
``frontend/package-lock.json`` and ``server.json`` (the MCP registry entry).

The release notes open with **For reusers**: the ``reuser:`` lines the stamp
filed under "## Unreleased" in ``CHANGELOG.md``, the settings added or
removed since the last release (every ``alias="…"`` in ``config.py``,
compared at the two tags, so a change that forgot its ``reuser:`` line still
shows), and the source contract version (``plugins.SOURCE_API_VERSION``).
Then the phases stamped since the last release, from ``docs/status.md``.

Usage::

    python3 backend/scripts/release.py --check
        the six version files agree
    python3 backend/scripts/release.py --plan [--today YYYY-MM-DD]
        print the next version and its notes; write nothing
    python3 backend/scripts/release.py --apply --notes-out FILE [--today …]
        write the version, date the changelog section, write the notes,
        and print ``RELEASED <version>`` (nothing when no phase landed since
        the last release)

Standard library only: the workflow runs it with the runner's ``python3``.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
CHANGELOG = REPO / "CHANGELOG.md"
STATUS = REPO / "docs" / "status.md"
CONFIG = "backend/opencheck/config.py"
PLUGINS = "backend/opencheck/plugins.py"
UNRELEASED = "## Unreleased"

TAG_RE = re.compile(r"^v(\d{4})\.(\d{1,2})\.(\d+)$")
ROW_RE = re.compile(r"^\| (\d+) \| \*\*(.+?)\*\*")
ALIAS_RE = re.compile(r'alias="([A-Z][A-Z0-9_]*)"')
API_RE = re.compile(r'^SOURCE_API_VERSION = "([^"]+)"', re.MULTILINE)

# (path, pattern whose group 1 is the version). Each must match exactly once.
VERSION_FILES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("backend/opencheck/__init__.py", re.compile(r'^__version__ = "([^"]+)"', re.MULTILINE)),
    ("backend/pyproject.toml", re.compile(r'^\[project\]\nname = "opencheck"\nversion = "([^"]+)"', re.MULTILINE)),
    ("backend/uv.lock", re.compile(r'^name = "opencheck"\nversion = "([^"]+)"', re.MULTILINE)),
    ("frontend/package.json", re.compile(r'^  "version": "([^"]+)"', re.MULTILINE)),
    (
        "frontend/package-lock.json",
        re.compile(r'^  "version": "([^"]+)"', re.MULTILINE),
    ),
    # The MCP registry entry; tests/test_site_markdown.py pins it to the
    # server's own version, so a release that skipped it broke main.
    ("server.json", re.compile(r'^  "version": "([^"]+)"', re.MULTILINE)),
)


class ReleaseError(RuntimeError):
    pass


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=REPO, check=True, capture_output=True, text=True
    ).stdout


def _show(ref: str, path: str) -> str | None:
    try:
        return _git("show", f"{ref}:{path}")
    except subprocess.CalledProcessError:
        return None


# --- versions ---------------------------------------------------------------


def read_versions(root: Path | None = None) -> dict[str, str]:
    root = root or REPO
    found: dict[str, str] = {}
    for path, pattern in VERSION_FILES:
        text = (root / path).read_text(encoding="utf-8")
        matches = pattern.findall(text)
        if len(matches) != 1:
            raise ReleaseError(f"{path}: expected one version, found {len(matches)}")
        found[path] = matches[0]
    # package-lock.json carries the version twice: the top and packages[""].
    lock = json.loads((root / "frontend/package-lock.json").read_text(encoding="utf-8"))
    found["frontend/package-lock.json (packages[\"\"])"] = lock["packages"][""]["version"]
    return found


def check_versions(root: Path | None = None) -> str:
    found = read_versions(root)
    values = set(found.values())
    if len(values) != 1:
        detail = ", ".join(f"{p} = {v}" for p, v in found.items())
        raise ReleaseError(f"the version files disagree: {detail}")
    return values.pop()


def write_version(version: str, root: Path | None = None) -> None:
    root = root or REPO
    for path, pattern in VERSION_FILES:
        file = root / path
        text = file.read_text(encoding="utf-8")
        m = pattern.search(text)
        assert m is not None
        text = text[: m.start(1)] + version + text[m.end(1) :]
        if path == "frontend/package-lock.json":
            # The second copy, under packages[""], is the next "version" after
            # the "": { line.
            at = text.index('"": {')
            vm = re.compile(r'"version": "([^"]+)"').search(text, at)
            assert vm is not None
            text = text[: vm.start(1)] + version + text[vm.end(1) :]
        file.write_text(text, encoding="utf-8")


def release_tags() -> list[str]:
    tags = [t for t in _git("tag", "--list", "v*").split() if TAG_RE.match(t)]
    return sorted(tags, key=lambda t: tuple(int(x) for x in TAG_RE.match(t).groups()))  # type: ignore[union-attr]


def next_version(tags: list[str], today: date) -> str:
    """``YYYY.MM.N`` with N one past the month's last release, else 0."""
    same_month = [
        int(m.group(3))
        for t in tags
        if (m := TAG_RE.match(t)) and (int(m.group(1)), int(m.group(2))) == (today.year, today.month)
    ]
    n = max(same_month) + 1 if same_month else 0
    return f"{today.year}.{today.month}.{n}"


# --- what changed -----------------------------------------------------------


def phases(status_text: str) -> list[tuple[int, str]]:
    out = []
    for line in status_text.splitlines():
        m = ROW_RE.match(line)
        if m:
            out.append((int(m.group(1)), m.group(2).strip()))
    return out


def settings(config_text: str | None) -> set[str]:
    return set(ALIAS_RE.findall(config_text or ""))


def api_version(plugins_text: str | None) -> str | None:
    m = API_RE.search(plugins_text or "")
    return m.group(1) if m else None


def unreleased_lines(changelog_text: str) -> list[str]:
    lines = changelog_text.splitlines()
    if UNRELEASED not in lines:
        return []
    at = lines.index(UNRELEASED) + 1
    end = next((i for i in range(at, len(lines)) if lines[i].startswith("## ")), len(lines))
    return [line for line in lines[at:end]]


#: ``opencheck.ui_dates.MONTHS``, copied: the release job runs this file on a
#: bare ``python3`` with no package installed. ``tests/test_one_date_style.py``
#: pins the two lists equal.
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "June", "July", "Aug", "Sept", "Oct", "Nov", "Dec"]


def date_changelog(changelog_text: str, version: str, today: date) -> str:
    """Rename "## Unreleased" to the release; add an empty section if none."""
    heading = f"## v{version} ({today.day} {MONTHS[today.month - 1]} {today.year})"
    lines = changelog_text.splitlines()
    if UNRELEASED in lines:
        lines[lines.index(UNRELEASED)] = heading
        return "\n".join(lines) + "\n"
    first = next((i for i, line in enumerate(lines) if line.startswith("## ")), len(lines))
    block = [heading, "", "Nothing in this release asks anything of a reuser.", ""]
    if first and lines[first - 1].strip():
        block.insert(0, "")
    lines[first:first] = block
    return "\n".join(lines).rstrip("\n") + "\n"


def build_notes(
    version: str,
    *,
    previous: str | None,
    new_phases: list[tuple[int, str]],
    reuser_lines: list[str],
    settings_added: list[str],
    settings_removed: list[str],
    api_before: str | None,
    api_now: str | None,
) -> str:
    out = ["## For reusers", ""]
    body = [line for line in reuser_lines if line.strip()]
    if body:
        lines = list(reuser_lines)
        while lines and not lines[0].strip():
            lines.pop(0)
        while lines and not lines[-1].strip():
            lines.pop()
        out += lines
    else:
        out.append("Nothing in this release asks anything of a reuser.")
    out += ["", "### Settings", ""]
    if settings_added or settings_removed:
        if settings_added:
            out.append("Added: " + ", ".join(f"`{s}`" for s in settings_added) + ".")
        if settings_removed:
            out.append("Removed: " + ", ".join(f"`{s}`" for s in settings_removed) + ".")
    elif previous:
        out.append(f"No settings added or removed since {previous}.")
    else:
        out.append("The full list is in docs/configuration.md and docs/api-keys.md.")
    out += ["", "### Source contract", ""]
    if previous and api_before and api_before != api_now:
        out.append(f"`SOURCE_API_VERSION` moved from {api_before} to {api_now}: read the lines above before upgrading a plugin.")
    else:
        out.append(f"`SOURCE_API_VERSION` is {api_now}." + (" Unchanged." if previous else ""))
    out += ["", "## What changed", ""]
    if not previous:
        last = new_phases[-1][0] if new_phases else 0
        out.append(
            f"The first tagged release of OpenCheck, through Phase {last}. "
            "The history of every phase is in docs/status.md."
        )
    else:
        first, last = new_phases[0][0], new_phases[-1][0]
        span = f"Phase {first}" if first == last else f"Phases {first} to {last}"
        out.append(f"{span}, since {previous}:")
        out.append("")
        out += [f"- Phase {n}: {title}" for n, title in new_phases]
    return "\n".join(out).rstrip() + "\n"


def plan(today: date) -> tuple[str, str] | None:
    """``(version, notes)`` for the next release, or ``None`` when nothing
    landed since the last one."""
    tags = release_tags()
    previous = tags[-1] if tags else None
    now_phases = phases(STATUS.read_text(encoding="utf-8"))
    if previous:
        before = {n for n, _ in phases(_show(previous, "docs/status.md") or "")}
        new_phases = [(n, t) for n, t in now_phases if n not in before]
    else:
        new_phases = now_phases
    if not new_phases:
        return None
    config_now = (REPO / CONFIG).read_text(encoding="utf-8")
    plugins_now = (REPO / PLUGINS).read_text(encoding="utf-8")
    if previous:
        old = settings(_show(previous, CONFIG))
        added = sorted(settings(config_now) - old)
        removed = sorted(old - settings(config_now))
        api_before = api_version(_show(previous, PLUGINS))
    else:
        added, removed, api_before = [], [], None
    changelog = CHANGELOG.read_text(encoding="utf-8") if CHANGELOG.exists() else ""
    version = next_version(tags, today)
    notes = build_notes(
        version,
        previous=previous,
        new_phases=new_phases,
        reuser_lines=unreleased_lines(changelog),
        settings_added=added,
        settings_removed=removed,
        api_before=api_before,
        api_now=api_version(plugins_now),
    )
    return version, notes


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--plan", action="store_true")
    mode.add_argument("--apply", action="store_true")
    ap.add_argument("--notes-out", type=Path)
    ap.add_argument("--today", type=date.fromisoformat, default=None)
    args = ap.parse_args(argv)
    today = args.today or date.today()
    try:
        current = check_versions()
        if args.check:
            print(f"version {current}: all six files agree")
            return 0
        planned = plan(today)
        if planned is None:
            print("nothing landed since the last release; no release")
            return 0
        version, notes = planned
        if args.plan:
            print(f"next release: v{version}\n")
            print(notes)
            return 0
        if args.notes_out is None:
            ap.error("--apply needs --notes-out")
        write_version(version)
        if CHANGELOG.exists():
            CHANGELOG.write_text(
                date_changelog(CHANGELOG.read_text(encoding="utf-8"), version, today),
                encoding="utf-8",
            )
        args.notes_out.write_text(notes, encoding="utf-8")
        check_versions()
        print(f"RELEASED {version}")
        return 0
    except (ReleaseError, subprocess.CalledProcessError) as exc:
        print(f"release: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
