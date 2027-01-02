"""When a live smoke test may skip: the source refused, it did not change.

The live tier exists to catch API-shape drift. A source whose firewall answers
403, or that is down, says nothing about its shape, and while it lasts a red
run hides any real drift in the other sources. So a test may skip, with a
warning on the workflow run, when **every** read was refused or went
unanswered. An answer that cannot be read, an empty one, a 404 or a redirect
loop is not a refusal: the test goes on to fail.

The weekly source-health sweep is what reports a refusal as a degraded source.
"""

from __future__ import annotations

import os

import httpx
import pytest

#: Statuses that say "not you" or "not now", never "the API has changed".
_REFUSAL_STATUSES = frozenset({401, 403, 429})


def is_refusal(failure: str) -> bool:
    """Whether an adapter's short failure label means refused or unanswered.

    Labels are "HTTP 403", an httpx exception's class name, or the adapter's
    own words ("unreadable body"). Anything not recognised is not a refusal.
    """
    if failure.startswith("HTTP "):
        code = failure.removeprefix("HTTP ")
        return code.isdigit() and (int(code) in _REFUSAL_STATUSES or int(code) >= 500)
    exc = getattr(httpx, failure, None)
    return isinstance(exc, type) and issubclass(exc, httpx.TransportError)


def skip_if_refused(
    source: str,
    failures: list[str],
    attempts: int,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Skip the running test if all ``attempts`` reads were refused.

    On GitHub Actions the reason is also an annotation on the run, so a skip
    on an otherwise green run is still seen.
    """
    if not attempts or len(failures) != attempts:
        return
    if not all(is_refusal(f) for f in failures):
        return
    message = (
        f"{source} refused or did not answer all {attempts} requests "
        f"({', '.join(sorted(set(failures)))}), so its API shape was not checked"
    )
    if os.environ.get("GITHUB_ACTIONS") == "true":
        with capsys.disabled():
            # A workflow command has to start its own line.
            print(f"\n::warning title=Live smoke test skipped::{message}", flush=True)
    pytest.skip(message)


def malta_failures(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The failure label of each Malta read, from the adapter's own warning.

    The degradation it records folds "HTTP 503" and "unreadable body" into one
    reason, and that difference is the one that matters here. If the wording
    changes this returns nothing, so the live test fails rather than skips.
    """
    return [
        str(r.args[0])
        for r in caplog.records
        if r.name == "opencheck.sources.malta_mbr"
        and r.msg.startswith("Malta MBR did not answer")
        and isinstance(r.args, tuple)
    ]
