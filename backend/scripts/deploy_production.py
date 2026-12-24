#!/usr/bin/env python3
"""Deploy ``main`` to Render, if there is something to deploy (24 Dec 2026).

The service has a persistent disk, so every deploy is a restart with the site
down. Deploying each merge took it down more than twenty times a day (22 on
23 Dec 2026), so Render's own auto-deploy is off (``autoDeployTrigger`` in
``render.yaml``) and ``.github/workflows/deploy.yml`` runs this script: overnight,
after the release steward's two daily merge runs, and when someone presses
"Run workflow".

It asks GitHub which commit Render last deployed (Render records each deploy
as a GitHub deployment), and deploys when

* something the site is built from has changed on ``main`` since then, or
* the last deploy is more than ``STALE_HOURS`` old: the data indexes that are
  rebuilt as release assets are read at boot, so a day without merges still
  needs one restart, or
* ``--force`` was given.

Then it waits for Render to report the deploy and for ``/health`` to name the
commit, and fails if either does not happen. Standard library only.

Environment: ``GITHUB_TOKEN`` (deployments and contents: read),
``GITHUB_REPOSITORY`` and ``RENDER_DEPLOY_HOOK_URL``. The hook URL is a
credential: it is never printed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any, NamedTuple

API = "https://api.github.com"
HEALTH = "https://api.opencheck.world/health"
#: What the running site is built from; ``tests/test_render_deploys.py`` keeps
#: this equal to ``buildFilter`` in ``render.yaml``, less the two files the
#: phase stamp writes. A stamp alone waits for the next deploy.
PATHS = ("backend/", "frontend/", "data/", ".dockerignore", "render.yaml")
IGNORED = ("backend/tests/", "frontend/e2e/", "frontend/src/lib/statusMarkdown.json")
STALE_HOURS = 20
#: GitHub's compare lists at most this many files; a full list may be cut short.
COMPARE_LIMIT = 300
FINISHED = {"success", "failure", "error", "inactive"}


class Deploy(NamedTuple):
    id: int
    sha: str
    created_at: datetime
    state: str


def _get(url: str, token: str | None = None) -> Any:
    headers = {"Accept": "application/json", "User-Agent": "opencheck-deploy"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


class GitHub:
    def __init__(self, repo: str, token: str) -> None:
        self.base, self.token = f"{API}/repos/{repo}", token

    def main_sha(self) -> str:
        return str(_get(f"{self.base}/commits/main", self.token)["sha"])

    def deploys(self, limit: int = 10) -> list[Deploy]:
        """Render's latest deploys, newest first."""
        found = []
        for row in _get(f"{self.base}/deployments?per_page={limit}", self.token):
            if not row["environment"].endswith("opencheck-api"):
                continue
            statuses = _get(f"{self.base}/deployments/{row['id']}/statuses", self.token)
            created = datetime.fromisoformat(row["created_at"].replace("Z", "+00:00"))
            state = statuses[0]["state"] if statuses else "pending"
            found.append(Deploy(row["id"], row["sha"], created, state))
        return found

    def changed_files(self, base: str, head: str) -> list[str]:
        if base == head:
            return []
        compared = _get(f"{self.base}/compare/{base}...{head}", self.token)
        return [f["filename"] for f in compared.get("files", [])]


def needs_deploy(files: list[str]) -> bool:
    """Whether any of *files* changes what the running site is built from."""
    if len(files) >= COMPARE_LIMIT:
        return True
    return any(f.startswith(PATHS) and not f.startswith(IGNORED) for f in files)


def decide(
    last: Deploy | None, files: list[str], now: datetime, *, force: bool = False
) -> tuple[bool, str]:
    if force:
        return True, "asked for with force"
    if last is None:
        return True, "no earlier successful deploy found"
    if needs_deploy(files):
        return True, f"{len(files)} file(s) changed on main since {last.sha[:7]}"
    hours = (now - last.created_at).total_seconds() / 3600
    if hours > STALE_HOURS:
        return True, f"the last deploy was {hours:.0f} hours ago; the data indexes load at boot"
    return False, f"production has everything on main (deployed {hours:.0f} hours ago)"


def trigger(hook: str) -> None:
    """Ask Render to deploy the tip of main. Never lets the URL into an error."""
    request = urllib.request.Request(hook, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            print(f"Render accepted the deploy (HTTP {response.status}).")
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"Render refused the deploy: HTTP {exc.code}.") from None
    except (OSError, ValueError) as exc:
        raise SystemExit(f"Render could not be reached: {type(exc).__name__}.") from None


def _poll(check: Any, timeout_s: float, every_s: float = 15) -> Any:
    """The first truthy answer of *check*; ``None`` after *timeout_s*. An
    unreachable server is the normal state of a deploy, so it is not an error."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            answer = check()
        except (OSError, ValueError):
            answer = None
        if answer:
            return answer
        if time.monotonic() >= deadline:
            return None
        time.sleep(every_s)


def run(github: GitHub, hook: str, *, force: bool = False) -> int:
    # A deploy already running (the button pressed twice, or auto-deploy still
    # on): let it finish, then judge what is left.
    def settled() -> bool:
        rows = github.deploys(1)
        return not rows or rows[0].state in FINISHED

    if not _poll(settled, 15 * 60):
        print("::warning::Render's latest deploy has not finished after 15 minutes; going on.")
    deploys = github.deploys()
    last = next((d for d in deploys if d.state == "success"), None)
    files = github.changed_files(last.sha, github.main_sha()) if last else []
    due, reason = decide(last, files, datetime.now(timezone.utc), force=force)
    print(f"{'Deploying' if due else 'Not deploying'}: {reason}.")
    if not due:
        return 0

    newest = deploys[0].id if deploys else 0
    trigger(hook)

    def finished() -> Deploy | None:
        rows = github.deploys(3)
        return rows[0] if rows and rows[0].id != newest and rows[0].state in FINISHED else None

    deploy = _poll(finished, 20 * 60)
    if deploy is None:
        print("::error::Render did not report a finished deploy within 20 minutes.")
        return 1
    if deploy.state != "success":
        print(f"::error::Render reports the deploy of {deploy.sha[:7]} as {deploy.state}.")
        return 1
    if not _poll(lambda: _get(HEALTH).get("commit") == deploy.sha, 5 * 60):
        print(f"::error::/health does not name {deploy.sha[:7]} five minutes after the deploy.")
        return 1
    print(f"Production is running {deploy.sha[:7]}.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Deploy main to Render if it has changed.")
    parser.add_argument("--force", action="store_true", help="deploy even if nothing changed")
    args = parser.parse_args(argv)
    hook = os.environ.get("RENDER_DEPLOY_HOOK_URL", "")
    if not hook:
        print("::error::The RENDER_DEPLOY_HOOK_URL secret is not set.")
        return 1
    github = GitHub(os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_TOKEN"])
    return run(github, hook, force=args.force)


if __name__ == "__main__":
    sys.exit(main())
