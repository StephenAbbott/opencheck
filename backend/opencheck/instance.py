"""Who is running this copy of OpenCheck (the instance-settings ticket).

OpenCheck's code is MIT and anyone may run it (``docs/run-your-own.md``).
Stephen's rule for a copy run by someone else (9 Dec 2026, the "OpenCheck
Out" ticket): it must not be called OpenCheck; "<Name>, powered by OpenCheck"
is fine. This module is the one place that knows the instance's name and
what follows from it.

* **The name** is ``OPENCHECK_INSTANCE_NAME``; the default, "OpenCheck", is
  the reference instance at opencheck.world. Set it to your own name, without
  "powered by": the site adds that line itself.
* **Brand places only.** The name replaces OpenCheck where OpenCheck is the
  site's name — the header, page titles, ``og:site_name``, link-preview
  titles, report titles. A sentence about what the software does ("OpenCheck
  reads the register…") is about the software and keeps its word.
* **The reference instance's own things stay with it.** Stephen's blog and
  the opencheck.world GoatCounter site are served only under the name
  OpenCheck, unless a reuser switches them on explicitly
  (``OPENCHECK_BLOG=on``, or their own ``OPENCHECK_GOATCOUNTER_ENDPOINT``).

Server-rendered HTML (the SPA shell, entity pages, share pages, the blog) is
written with OpenCheck's name and rebranded on the way out by
:class:`InstanceBrandMiddleware`, so the titles keep the one spelling the
frontend parity tests pin. The SPA reads ``GET /instance``.
"""

from __future__ import annotations

import html
import re
from typing import Any

from starlette.types import ASGIApp, Message, Receive, Scope, Send

#: The reference instance's name, and the default.
REFERENCE_NAME = "OpenCheck"
#: Where the code lives: the "powered by" line links here.
PROJECT_URL = "https://github.com/StephenAbbott/opencheck"
#: The reference instance's analytics site. Counted only under its name.
REFERENCE_ANALYTICS = "https://opencheck.goatcounter.com/count"

#: ``OPENCHECK_BLOG`` values. ``auto`` = on for the reference instance only.
BLOG_MODES = ("auto", "on", "off")


def _settings() -> Any:
    from .config import get_settings

    return get_settings()


def name() -> str:
    """The instance's name; "OpenCheck" when unset or blank."""
    value = (getattr(_settings(), "instance_name", "") or "").strip()
    return value or REFERENCE_NAME


def is_reference() -> bool:
    """True when this instance is called OpenCheck (opencheck.world, or a
    developer's own copy of it)."""
    return name() == REFERENCE_NAME


def powered_by() -> str | None:
    """The "powered by" line for a reuser's instance; None for OpenCheck."""
    return None if is_reference() else f"{name()}, powered by OpenCheck"


def blog_enabled() -> bool:
    mode = (getattr(_settings(), "blog_mode", "auto") or "auto").strip().lower()
    if mode == "on":
        return True
    if mode == "off":
        return False
    return is_reference()


def analytics_endpoint() -> str:
    """The GoatCounter endpoint for server-rendered pages, or "".

    The default is the reference instance's site: another instance never
    counts there, whatever the setting says, unless it set its own.
    """
    endpoint = (getattr(_settings(), "goatcounter_endpoint", "") or "").strip()
    if endpoint == REFERENCE_ANALYTICS and not is_reference():
        return ""
    return endpoint


def site_host() -> str:
    """The instance's address as a reader would type it ("opencheck.world"),
    read from ``OPENCHECK_FRONTEND_ORIGIN``. Printed on the share cards."""
    from urllib.parse import urlsplit

    origin = (getattr(_settings(), "frontend_origin", "") or "").strip()
    host = urlsplit(origin).netloc if "//" in origin else origin
    return host.rstrip("/") or "opencheck.world"


def describe() -> dict[str, Any]:
    """The body of ``GET /instance``."""
    from .sources import REGISTRY

    return {
        "name": name(),
        "reference": is_reference(),
        "powered_by": powered_by(),
        "project_url": PROJECT_URL,
        "frontend_origin": str(getattr(_settings(), "frontend_origin", "") or ""),
        "features": {"blog": blog_enabled(), "analytics": bool(analytics_endpoint())},
        "source_count": len(REGISTRY),
    }


# --- Rebranding server-rendered HTML ----------------------------------------

# The tags where OpenCheck is the site's name. Descriptions are left alone:
# they say what the software does.
_BRAND_TAG = re.compile(
    r'<title>[^<]*</title>'
    r'|<meta\s+(?:property|name)="(?:og:site_name|og:title|twitter:title|'
    r'application-name|apple-mobile-web-app-title)"\s+content="[^"]*"\s*/?>',
    re.IGNORECASE,
)
# The server pages' header wordmark (entity_pages._header_html).
_HEADER_MARK = re.compile(r'(<header><a href="[^"]*">)OpenCheck(</a>)')
_WORD = re.compile(r"\bOpenCheck\b")


def rebrand_html(page: str) -> str:
    """``page`` with the site's name in its brand places, and a "powered by"
    line under the header. Unchanged on the reference instance."""
    if is_reference():
        return page
    escaped = html.escape(name(), quote=True)
    page = _BRAND_TAG.sub(lambda m: _WORD.sub(escaped, m.group(0)), page)
    line = html.escape(powered_by() or "", quote=True)
    page = _HEADER_MARK.sub(
        lambda m: (
            f"{m.group(1)}{escaped}{m.group(2)}"
            f'<span><a href="{PROJECT_URL}">{line}</a></span>'
        ),
        page,
        count=1,
    )
    return page


class InstanceBrandMiddleware:
    """Rebrand every ``text/html`` response for a reuser's instance.

    Pure ASGI (never ``BaseHTTPMiddleware``, which breaks SSE). On the
    reference instance it passes everything through untouched; otherwise it
    buffers an HTML body — the shell and the server pages are small — and
    rewrites it with :func:`rebrand_html`. Every other content type streams
    through.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or is_reference():
            await self.app(scope, receive, send)
            return

        start: Message | None = None
        chunks: list[bytes] = []

        async def wrapped(message: Message) -> None:
            nonlocal start
            if message["type"] == "http.response.start":
                headers = dict(message.get("headers", []))
                ctype = headers.get(b"content-type", b"").lower()
                if ctype.startswith(b"text/html"):
                    start = message
                    return
                await send(message)
                return
            if message["type"] == "http.response.body" and start is not None:
                chunks.append(message.get("body", b""))
                if message.get("more_body", False):
                    return
                body = b"".join(chunks)
                charset = "utf-8"
                try:
                    text = body.decode(charset)
                except UnicodeDecodeError:
                    out = body
                else:
                    out = rebrand_html(text).encode(charset)
                out_headers = [
                    (k, v) for k, v in start.get("headers", [])
                    if k.lower() != b"content-length"
                ]
                out_headers.append((b"content-length", str(len(out)).encode("latin-1")))
                await send({**start, "headers": out_headers})
                await send({"type": "http.response.body", "body": out})
                return
            await send(message)

        await self.app(scope, receive, wrapped)
