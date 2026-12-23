"""What makes Render deploy, and when (the 502-pages ticket, 23 Dec 2026).

The service has a persistent disk, so every deploy is a restart with the site
down. Render does not honour ``[skip ci]``: until this ticket each merge was
deployed twice, once for itself and once for the phase stamp behind it.
"""

from __future__ import annotations

import importlib.util
import re
import sys
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml  # type: ignore[import-untyped]
from fastapi.testclient import TestClient

from opencheck.app import app

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"

_spec = importlib.util.spec_from_file_location(
    "_deploy_production", ROOT / "backend" / "scripts" / "deploy_production.py"
)
assert _spec and _spec.loader
deploy = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = deploy
_spec.loader.exec_module(deploy)

#: Workflows that commit to main, and whether that commit would deploy if
#: Render's auto-deploy were on.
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


def test_only_the_deploy_workflow_calls_the_deploy_hook() -> None:
    calling = {p.name for p in WORKFLOWS.glob("*.yml") if "RENDER_DEPLOY_HOOK_URL }}" in p.read_text("utf-8")}
    assert calling == {"deploy.yml"}
    blueprint = yaml.safe_load((ROOT / "render.yaml").read_text(encoding="utf-8"))
    # Quoted in the file: YAML 1.1 reads a bare off as false.
    assert blueprint["services"][0]["autoDeployTrigger"] == "off"


def test_the_deploy_script_and_the_build_filter_agree() -> None:
    build_filter = yaml.safe_load((ROOT / "render.yaml").read_text("utf-8"))["services"][0]["buildFilter"]
    stamped = {"README.md", "docs/status.md"}
    assert {p.removesuffix("**") for p in build_filter["paths"]} - stamped == set(deploy.PATHS)
    assert {p.removesuffix("**") for p in build_filter["ignoredPaths"]} < set(deploy.IGNORED)


@pytest.mark.parametrize(
    "files,expected",
    [
        ([], False),
        (["docs/status.md", "README.md", "frontend/src/lib/statusMarkdown.json"], False),
        (["backend/tests/test_app.py", ".github/workflows/tests.yml"], False),
        (["docs/status.md", "backend/opencheck/app.py"], True),
        (["data/blog/posts/a.md"], True),
        (["docs/x.md"] * deploy.COMPARE_LIMIT, True),  # the list may be cut short
    ],
)
def test_what_on_main_needs_a_deploy(files: list[str], expected: bool) -> None:
    assert deploy.needs_deploy(files) is expected


NOW = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)


def _deploy(id: int, sha: str, state: str = "success", hours: float = 1) -> deploy.Deploy:
    return deploy.Deploy(id, sha, NOW - timedelta(hours=hours), state)


def test_a_day_without_merges_still_loads_the_new_indexes() -> None:
    assert deploy.decide(_deploy(1, "a", hours=3), [], NOW)[0] is False
    assert deploy.decide(_deploy(1, "a", hours=21), [], NOW)[0] is True
    assert deploy.decide(_deploy(1, "a", hours=3), [], NOW, force=True)[0] is True
    assert deploy.decide(None, [], NOW)[0] is True


class _FakeGitHub:
    """Render's deploys as GitHub lists them; *after* appears once triggered."""

    def __init__(self, before: list[deploy.Deploy], after: deploy.Deploy | None, files: list[str]) -> None:
        self.rows, self.after, self.files = before, after, files
        self.compared: list[tuple[str, str]] = []

    def trigger(self, hook: str) -> None:
        if self.after:
            self.rows = [self.after, *self.rows]

    def deploys(self, limit: int = 10) -> list[deploy.Deploy]:
        return self.rows[:limit]

    def main_sha(self) -> str:
        return "new"

    def changed_files(self, base: str, head: str) -> list[str]:
        self.compared.append((base, head))
        return self.files


def _run(monkeypatch: pytest.MonkeyPatch, github: _FakeGitHub, health: str) -> int:
    monkeypatch.setattr(deploy, "trigger", github.trigger)
    monkeypatch.setattr(deploy, "_get", lambda url, token=None: {"commit": health})
    monkeypatch.setattr(deploy, "_poll", lambda check, *_: check())
    return deploy.run(github, "https://hook")  # type: ignore[arg-type]


def test_a_failed_deploy_is_not_taken_for_what_production_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    github = _FakeGitHub(
        [_deploy(2, "broken", "failure"), _deploy(1, "old")], _deploy(3, "new"), ["backend/opencheck/app.py"]
    )
    assert _run(monkeypatch, github, health="new") == 0
    assert github.compared == [("old", "new")]


@pytest.mark.parametrize(
    "after,health",
    [(None, "old"), (_deploy(3, "new", "failure"), "old"), (_deploy(3, "new"), "old")],
)
def test_the_run_is_red_unless_production_names_the_commit(
    monkeypatch: pytest.MonkeyPatch, after: deploy.Deploy | None, health: str
) -> None:
    github = _FakeGitHub([_deploy(1, "old")], after, ["backend/opencheck/app.py"])
    assert _run(monkeypatch, github, health) == 1


def test_a_refused_hook_never_prints_its_address(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(request: object, timeout: float) -> None:
        raise urllib.error.HTTPError("https://api.render.com/deploy/srv-x?key=s3cret", 401, "no", None, None)  # type: ignore[arg-type]

    monkeypatch.setattr(deploy.urllib.request, "urlopen", refuse)
    with pytest.raises(SystemExit) as stopped:
        deploy.trigger("https://api.render.com/deploy/srv-x?key=s3cret")
    assert "s3cret" not in str(stopped.value) and "401" in str(stopped.value)


def test_health_names_the_deployed_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    client = TestClient(app)
    monkeypatch.delenv("RENDER_GIT_COMMIT", raising=False)
    assert client.get("/health").json()["commit"] is None
    monkeypatch.setenv("RENDER_GIT_COMMIT", "abc123")
    assert client.get("/health").json()["commit"] == "abc123"
