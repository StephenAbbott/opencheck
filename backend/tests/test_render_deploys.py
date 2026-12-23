"""What makes Render deploy (the 502-pages ticket, 23 Dec 2026).

The service has a persistent disk, so every deploy is a restart with the site
down. Render does not honour ``[skip ci]``: until this ticket each merge was
deployed twice, once for itself and once for the phase stamp behind it.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml  # type: ignore[import-untyped]
from fastapi.testclient import TestClient

from opencheck.app import app

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"

#: Workflows that commit to main, and whether that commit should go live.
DEPLOYS = {
    "stamp-phase.yml": False,
    "okf-machine-checks.yml": False,
    "import-medium-feed.yml": True,  # the deploy publishes the post
    "release.yml": True,  # /instance and the BODS name the new version
}


def _commit_messages(path: Path) -> list[str]:
    return re.findall(r'git commit -m "([^"]*)"', path.read_text(encoding="utf-8"))


def test_every_workflow_that_commits_to_main_is_listed() -> None:
    pushing = {
        p.name for p in WORKFLOWS.glob("*.yml") if "git push origin HEAD:main" in p.read_text("utf-8")
    }
    assert pushing == set(DEPLOYS)


@pytest.mark.parametrize("name,deploys", sorted(DEPLOYS.items()))
def test_a_commit_that_need_not_go_live_tells_render_so(name: str, deploys: bool) -> None:
    messages = _commit_messages(WORKFLOWS / name)
    assert messages
    for message in messages:
        assert ("[skip render]" in message) is not deploys, message


def test_the_build_filter_covers_everything_the_image_copies() -> None:
    blueprint = yaml.safe_load((ROOT / "render.yaml").read_text(encoding="utf-8"))
    paths = blueprint["services"][0]["buildFilter"]["paths"]
    dockerfile = (ROOT / "backend" / "Dockerfile").read_text(encoding="utf-8")
    sources = [
        src
        for line in re.findall(r"^COPY (?!--from)(.+)$", dockerfile, re.MULTILINE)
        for src in line.split()[:-1]
    ]
    assert sources
    folders = tuple(p.removesuffix("**") for p in paths if p.endswith("/**"))
    missing = [s for s in sources if s not in paths and not s.startswith(folders)]
    assert not missing, f"add to buildFilter.paths in render.yaml: {missing}"


def test_health_names_the_deployed_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    client = TestClient(app)
    monkeypatch.delenv("RENDER_GIT_COMMIT", raising=False)
    assert client.get("/health").json()["commit"] is None
    monkeypatch.setenv("RENDER_GIT_COMMIT", "abc123")
    assert client.get("/health").json()["commit"] == "abc123"
