#!/usr/bin/env python3
"""Build the SEAO (Québec public contracts) supplier index from the OCP Data Registry's file.

Run monthly by ``.github/workflows/refresh-seao-quebec-index.yml``, which
uploads the gzipped result as the ``seao-quebec-index`` release asset that
production downloads at boot. Also the way to build one locally:

    # download the registry's full.jsonl.gz (~180 MB) and build
    python3 scripts/build_seao_quebec_index.py --out seao_quebec.sqlite \\
        --req-index req_quebec.sqlite

    # from a copy already on disk
    python3 scripts/build_seao_quebec_index.py --out seao_quebec.sqlite \\
        --req-index req_quebec.sqlite --input ~/Downloads/full.jsonl.gz

``--req-index`` is the ``req_quebec`` index (the ``req-quebec-index`` release
asset, gunzipped). It is required: sole proprietorships are dropped by the
form the REQ records for their NEQ (decision B on the ticket).

Then point ``SEAO_QUEBEC_DB_FILE`` at the output (and set
``SEAO_QUEBEC_DB_URL=`` empty to keep boot from replacing it).
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.seao_quebec import (  # noqa: E402
    FULL_FILE_URL,
    build_index,
    iter_releases,
    sole_proprietorships_from_req,
)

#: Attempts at the download before giving up; each resumes from the bytes
#: already written (the registry's CDN can close a transfer part-way).
DOWNLOAD_ATTEMPTS = 20

def _download(url: str, target: Path) -> dict[str, str]:
    """Download ``url`` to ``target``, resuming with ``Range`` after a drop.

    The file is pinned by its ETag (``If-Range``): if it changes mid-download
    the server answers 200 and the transfer starts again from byte zero. The
    finished file must be exactly the size the server announced.
    """
    import time

    import httpx

    target.write_bytes(b"")
    total: int | None = None
    etag = ""
    final_url = url
    last_modified = ""
    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        have = target.stat().st_size
        headers = {}
        if have and etag:
            headers = {"Range": f"bytes={have}-", "If-Range": etag}
        try:
            with httpx.stream(
                "GET", url, headers=headers, timeout=httpx.Timeout(60.0, read=300.0),
                follow_redirects=True,
            ) as resp:
                resp.raise_for_status()
                final_url = str(resp.url)
                if resp.status_code == 206:
                    mode = "ab"
                else:
                    # A first request, or the file changed (If-Range failed).
                    mode = "wb"
                    total = int(resp.headers.get("content-length") or 0) or None
                    etag = resp.headers.get("etag") or ""
                    last_modified = resp.headers.get("last-modified") or ""
                with open(target, mode) as fh:
                    for chunk in resp.iter_bytes():
                        fh.write(chunk)
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            print(
                f"Download attempt {attempt} stopped at "
                f"{target.stat().st_size:,} of {total or '?'} bytes: {exc}",
                flush=True,
            )
            if not etag:
                # Nothing to resume against: start again.
                target.write_bytes(b"")
            time.sleep(min(60, 5 * attempt))
            continue
        size = target.stat().st_size
        if total is None or size == total:
            return {
                "source_url": final_url,
                "source_last_modified": last_modified,
                "source_bytes": str(size),
            }
        print(f"Download attempt {attempt} ended at {size:,} of {total:,} bytes", flush=True)
    raise SystemExit(f"download incomplete after {DOWNLOAD_ATTEMPTS} attempts: {url}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, type=Path, help="SQLite file to write")
    parser.add_argument("--req-index", required=True, type=Path, help="the req_quebec index (SQLite)")
    parser.add_argument("--input", type=Path, help="a full.jsonl.gz already on disk")
    parser.add_argument("--gzip", action="store_true", help="also write <out>.gz")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    is_sole = sole_proprietorships_from_req(args.req_index)
    with tempfile.TemporaryDirectory() as scratch:
        if args.input:
            path = args.input
            source = {"source_url": str(path), "source_bytes": str(path.stat().st_size)}
        else:
            path = Path(scratch) / "full.jsonl.gz"
            source = _download(FULL_FILE_URL, path)
            print(f"Downloaded {source}")
        meta = build_index(
            iter_releases(path), args.out, is_sole_proprietorship=is_sole, source_meta=source
        )

    if args.gzip:
        with open(args.out, "rb") as src, gzip.open(f"{args.out}.gz", "wb", compresslevel=9) as dst:
            shutil.copyfileobj(src, dst)
    print(json.dumps(meta, indent=2))
    print(f"{args.out}: {args.out.stat().st_size:,} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
