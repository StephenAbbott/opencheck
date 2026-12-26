"""Read an upstream text file over HTTP, retrying a passing failure.

The drift checks (``revendor_psc_enums.py``, ``revendor_ch_constants.py``) read
raw.githubusercontent.com on every pull request and push. One 503 from it used
to fail the build, which reads as drift when nothing has drifted. A definite
answer (404, 403) is still raised at once, and so is the last failure: a check
that could not read its source must not pass.
"""
from __future__ import annotations

import sys
import time
import urllib.error
import urllib.request

RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
#: Seconds to wait before each further attempt.
RETRY_DELAYS = (2, 5, 15, 30)


def fetch_text(url: str, *, timeout: float = 30) -> str:
    for delay in (*RETRY_DELAYS, None):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            if delay is None or exc.code not in RETRY_STATUSES:
                raise
            reason = f"HTTP {exc.code}"
        except OSError as exc:  # URLError, timeouts, resets
            if delay is None:
                raise
            reason = type(exc).__name__
        print(f"{url}: {reason}, retrying in {delay}s", file=sys.stderr)
        time.sleep(delay)
    raise AssertionError("unreachable")
