"""House style: "beneficial ownership" is two words, never hyphenated.

Not as a noun and not as a compound modifier ("beneficial ownership
register", "beneficial ownership data"). Stephen, 4 Dec 2026, after the
post-deploy tester found "beneficial-ownership register" in source
descriptions served on /sources.md and /llms-full.txt.

Scans the text OpenCheck writes itself. Left alone: URLs and paths
(``eiti.org/beneficial-ownership``), a quoted slug (a Medium tag),
the ``beneficial-ownership-data`` skill name, OKF ``tags:`` lines, and
records of what was written or said elsewhere: the phase history
(``docs/status.md`` and its JSON copy, written by the stamp), imported
blog posts and recorded skill-eval answers.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

from opencheck.sources import REGISTRY

ROOT = Path(__file__).resolve().parents[2]

#: The hyphenated form, except inside a URL, a path, an anchor or a longer
#: slug (``beneficial-ownership-data``).
HYPHENATED = re.compile(r"(?<![/\w#.-])[Bb]eneficial-ownership(?![\w/.-])")

#: Records of text written elsewhere or by another process.
NOT_SCANNED = (
    "docs/status.md",
    "frontend/src/lib/statusMarkdown.json",
    "data/blog/",
    "skills/",
    ".phases/",
    "backend/tests/fixtures/",
    "backend/tests/test_beneficial_ownership_spelling.py",
)


def _offending_lines(path: str, text: str) -> list[str]:
    found = []
    for number, line in enumerate(text.splitlines(), 1):
        if path.startswith("okf/") and line.startswith("tags:"):
            continue
        for match in HYPHENATED.finditer(line):
            before = line[match.start() - 1 : match.start()]
            after = line[match.end() : match.end() + 1]
            if before in "\"'" and before and after == before:
                continue  # a quoted slug, e.g. a Medium tag
            found.append(f"{path}:{number}: {line.strip()[:120]}")
    return found


def test_no_source_description_hyphenates_beneficial_ownership() -> None:
    offending = [
        f"{source_id}.{field}"
        for source_id, adapter in REGISTRY.items()
        for field, value in vars(adapter.info).items()
        if isinstance(value, str) and HYPHENATED.search(value)
    ]
    assert offending == []


def test_no_tracked_text_hyphenates_beneficial_ownership() -> None:
    listed = subprocess.run(
        ["git", "grep", "-lI", "-i", "beneficial-ownership"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.split()
    offending: list[str] = []
    for path in listed:
        if path.startswith(NOT_SCANNED):
            continue
        offending += _offending_lines(path, (ROOT / path).read_text(encoding="utf-8"))
    assert offending == [], "\n".join(offending)
