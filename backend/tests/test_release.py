"""Step 7 of the "OpenCheck Out" ticket: tagged releases
(``backend/scripts/release.py``, ``.github/workflows/release.yml``).

The script is imported by path, as ``test_stamp_phase.py`` does, so the file
that ships is the file under test. The end-to-end cases run it in a throwaway
git repository with the files it reads.
"""

from __future__ import annotations

import importlib.util
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def _load():
    path = REPO / "backend" / "scripts" / "release.py"
    spec = importlib.util.spec_from_file_location("_release", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


rel = _load()
TODAY = date(2026, 12, 12)


def test_the_six_version_files_agree() -> None:
    assert rel.check_versions()


def test_the_workflow_commits_every_file_the_release_writes() -> None:
    """v2026.12.1 wrote server.json but release.yml did not add it, so the
    release commit left it behind and main's version check failed."""
    workflow = (REPO / ".github/workflows/release.yml").read_text(encoding="utf-8")
    start = workflow.index("git add ")
    end = workflow.index("git commit", start)
    added = workflow[start:end].replace("\\", " ").split()[2:]
    written = {path for path, _ in rel.VERSION_FILES} | {"CHANGELOG.md"}
    assert written <= set(added), sorted(written - set(added))


@pytest.mark.parametrize(
    "tags, today, version",
    [
        ([], date(2026, 12, 12), "2026.12.0"),
        (["v2026.12.0"], date(2026, 12, 20), "2026.12.1"),
        (["v2026.12.0", "v2026.12.1"], date(2027, 1, 1), "2027.1.0"),
        (["v2027.1.0", "v2026.12.3"], date(2027, 1, 9), "2027.1.1"),
    ],
)
def test_the_next_version(tags: list[str], today: date, version: str) -> None:
    assert rel.next_version(tags, today) == version


def test_settings_and_the_contract_version_are_read_from_the_source() -> None:
    config = (REPO / rel.CONFIG).read_text()
    assert {"OPENCHECK_ON_DEMAND", "OPENCHECK_INSTANCE_NAME"} <= rel.settings(config)
    from opencheck.plugins import SOURCE_API_VERSION

    assert rel.api_version((REPO / rel.PLUGINS).read_text()) == SOURCE_API_VERSION


def test_the_changelog_section_is_dated_or_added() -> None:
    head = "# Changelog\n\nIntro.\n"
    dated = rel.date_changelog(head + "\n## Unreleased\n\n- Phase 9: X.\n", "2026.12.0", TODAY)
    assert "## v2026.12.0 (12 December 2026)\n\n- Phase 9: X." in dated
    assert "Unreleased" not in dated
    empty = rel.date_changelog(head + "\n## v2026.11.0 (1 November 2026)\n\n- Old.\n", "2026.12.0", TODAY)
    assert empty.index("## v2026.12.0") < empty.index("## v2026.11.0")
    assert "Nothing in this release asks anything of a reuser." in empty


def test_notes_lead_with_what_a_reuser_must_do() -> None:
    notes = rel.build_notes(
        "2027.1.0",
        previous="v2026.12.0",
        new_phases=[(733, "A."), (734, "B.")],
        reuser_lines=["", "- Phase 733: New setting `OPENCHECK_X`.", ""],
        settings_added=["OPENCHECK_X"],
        settings_removed=["OPENCHECK_OLD"],
        api_before="1.0",
        api_now="1.1",
    )
    assert notes.startswith("## For reusers\n\n- Phase 733: New setting `OPENCHECK_X`.\n")
    assert "Added: `OPENCHECK_X`." in notes and "Removed: `OPENCHECK_OLD`." in notes
    assert "moved from 1.0 to 1.1" in notes
    assert "Phases 733 to 734, since v2026.12.0:" in notes
    quiet = rel.build_notes(
        "2027.1.0", previous="v2026.12.0", new_phases=[(733, "A.")], reuser_lines=[],
        settings_added=[], settings_removed=[], api_before="1.0", api_now="1.0",
    )
    assert "Nothing in this release asks anything of a reuser." in quiet
    assert "No settings added or removed since v2026.12.0." in quiet


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True,
                   env={"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                        "GIT_COMMITTER_EMAIL": "t@t", "PATH": "/usr/bin:/bin"})


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "repo"
    for path, _ in rel.VERSION_FILES:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(REPO / path, root / path)
    for path in (rel.CONFIG, rel.PLUGINS):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(REPO / path, root / path)
    (root / "docs").mkdir()
    (root / "docs/status.md").write_text("| 1 | **One.** x |\n| 2 | **Two.** y |\n")
    (root / "CHANGELOG.md").write_text("# Changelog\n\n## Unreleased\n\n- Phase 2: New thing.\n")
    _git(root, "init", "-q", "-b", "main")
    _git(root, "add", ".")
    _git(root, "commit", "-q", "-m", "init")
    monkeypatch.setattr(rel, "REPO", root)
    monkeypatch.setattr(rel, "CHANGELOG", root / "CHANGELOG.md")
    monkeypatch.setattr(rel, "STATUS", root / "docs/status.md")
    return root


def test_a_first_release_writes_every_version_and_dates_the_changelog(repo: Path, tmp_path: Path, capsys) -> None:
    notes = tmp_path / "notes.md"
    assert rel.main(["--apply", "--notes-out", str(notes), "--today", "2026-12-12"]) == 0
    assert "RELEASED 2026.12.0" in capsys.readouterr().out
    assert set(rel.read_versions(repo).values()) == {"2026.12.0"}
    assert "## v2026.12.0 (12 December 2026)" in (repo / "CHANGELOG.md").read_text()
    text = notes.read_text()
    assert "- Phase 2: New thing." in text
    assert "The first tagged release of OpenCheck, through Phase 2." in text


def test_no_release_when_nothing_landed_since_the_last(repo: Path, tmp_path: Path, capsys) -> None:
    _git(repo, "tag", "v2026.12.0")
    assert rel.main(["--apply", "--notes-out", str(tmp_path / "n.md"), "--today", "2026-12-20"]) == 0
    out = capsys.readouterr().out
    assert "RELEASED" not in out and "no release" in out
    # A phase lands: the next release is the month's second, and lists it.
    (repo / "docs/status.md").write_text("| 1 | **One.** x |\n| 2 | **Two.** y |\n| 3 | **Three.** z |\n")
    planned = rel.plan(date(2026, 12, 20))
    assert planned is not None
    version, notes = planned
    assert version == "2026.12.1"
    assert "Phase 3, since v2026.12.0:\n\n- Phase 3: Three." in notes
    assert "No settings added or removed since v2026.12.0." in notes
