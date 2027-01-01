"""Runtime configuration loaded from environment (.env in dev)."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def _resolved_env_files() -> tuple[str, ...]:
    """Locations we check for a ``.env`` file.

    pydantic-settings interprets relative paths as CWD-relative, which
    breaks when uvicorn is launched from ``backend/`` while the actual
    ``.env`` lives at the repo root. We resolve both candidates to
    absolute paths so the lookup works regardless of CWD.

    Tests set ``OPENCHECK_DISABLE_DOTENV=1`` so monkeypatched env vars
    (and the absence of optional ones) aren't shadowed by whatever the
    developer happens to have in their real ``.env``.
    """
    if os.environ.get("OPENCHECK_DISABLE_DOTENV"):
        return ()
    here = Path(__file__).resolve()
    backend_dir = here.parents[1]   # backend/
    project_root = here.parents[2]  # repo root
    return (
        str(project_root / ".env"),
        str(backend_dir / ".env"),
        ".env",  # final CWD-relative fallback for older setups
    )


class Settings(BaseSettings):
    """OpenCheck environment settings.

    All keys are optional in Phase 0 because every source adapter returns
    stub responses. A key is only required once its adapter graduates to
    live mode AND ``allow_live`` is true.
    """

    model_config = SettingsConfigDict(
        env_file=_resolved_env_files(),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Global toggle. When false, live adapters short-circuit to stubs.
    allow_live: bool = Field(default=False, alias="OPENCHECK_ALLOW_LIVE")
    # Phase 266: ``false`` skips the lifespan's boot-time downloads (the GEM
    # CSVs, the GLEIF GEM↔LEI mapping, the bulk indexes). The test suite sets
    # it — every ``with TestClient(app)`` runs the lifespan, and the warm-up
    # made CI depend on storage.googleapis.com and mapping.gleif.org. Each
    # source keeps its lazy path, so nothing needs the warm-up to answer.
    warm_caches_on_start: bool = Field(default=True, alias="OPENCHECK_WARM_CACHES_ON_START")

    # CORS origin for the frontend dev server.
    cors_origin: str = Field(
        default="http://localhost:5173", alias="OPENCHECK_CORS_ORIGIN"
    )
    # Public origin of THIS API, used to build absolute og:image URLs on the
    # /share/{lei} page (crawlers need absolute URLs; the request's Host
    # header is unreliable behind Render's proxy).
    public_api_base: str = Field(
        default="https://api.opencheck.world", alias="OPENCHECK_PUBLIC_API_BASE"
    )
    # Public origin of the FRONTEND, used as the /share/{lei} redirect target
    # and og:url. Deliberately separate from OPENCHECK_CORS_ORIGIN — that is a
    # CORS *policy* value and is legitimately "*" on Render, which is not a
    # navigable URL (shipping the two conflated broke share redirects with
    # a literal "*/?lei=..." target).
    frontend_origin: str = Field(
        default="https://opencheck.world", alias="OPENCHECK_FRONTEND_ORIGIN"
    )
    # The instance's name (opencheck/instance.py). "OpenCheck" is the
    # reference instance at opencheck.world; a copy run by anyone else must
    # use its own name (docs/run-your-own.md) and is shown as "<name>,
    # powered by OpenCheck". Put the name alone here, without "powered by".
    instance_name: str = Field(default="OpenCheck", alias="OPENCHECK_INSTANCE_NAME")
    # Stephen's blog (/blog): auto = served under the name OpenCheck only;
    # on / off to choose. A reuser's instance does not republish it by default.
    blog_mode: str = Field(default="auto", alias="OPENCHECK_BLOG")
    # Which sources this instance runs (opencheck/sources/__init__.py,
    # ``select_sources``). Comma-separated source ids. ``OPENCHECK_SOURCES_ONLY``
    # names the only sources to run (blank = all); ``OPENCHECK_SOURCES_OFF``
    # switches sources off. GLEIF is the anchor and cannot be switched off; an
    # id no adapter has stops the app at start-up rather than being ignored.
    sources_only: str = Field(default="", alias="OPENCHECK_SOURCES_ONLY")
    sources_off: str = Field(default="", alias="OPENCHECK_SOURCES_OFF")
    # Proprietary sources (an adapter that sets ``proprietary = True``) are
    # kept out of every export, saved report and AI summary
    # (opencheck/proprietary.py). Comma-separated ids of those the provider
    # lets into them, or ``all``. A non-proprietary or unknown id stops the
    # app at start-up.
    share_proprietary: str = Field(default="", alias="OPENCHECK_SHARE_PROPRIETARY")
    # Step 6 of the "OpenCheck Out" ticket (opencheck/paid_sources.py): sources
    # fetched only when a reader asks, and caps on calls to paid APIs.
    on_demand: str = Field(default="", alias="OPENCHECK_ON_DEMAND")
    call_budgets: str = Field(default="", alias="OPENCHECK_CALL_BUDGETS")

    # --- SEO entity pages (see opencheck/entity_pages.py) ---
    # Local path of entity_pages.sqlite (built by scripts/build_entity_pages_db.py).
    # When unset but a URL is set, the DB is downloaded at boot to /tmp — the
    # arrangement for Render, whose disk is ephemeral. When neither is set the
    # /entity, /sitemaps and /browse routes answer 503 (with Retry-After).
    entity_pages_db_file: str | None = Field(
        default=None, alias="OPENCHECK_ENTITY_PAGES_DB_FILE"
    )
    # URL of a prebuilt entity_pages.sqlite (optionally .gz), e.g. a GitHub
    # Release asset published by the monthly refresh job.
    entity_pages_db_url: str | None = Field(
        default=None, alias="OPENCHECK_ENTITY_PAGES_DB_URL"
    )
    # --- Source health (Phase 161) ---
    # Where the weekly sweep's ``source-health.json`` is read from. The sweep
    # (``.github/workflows/source-health.yml``) uploads it, with the rolling
    # ``source-health-history.json`` beside it, to the ``source-health-latest``
    # GitHub release, the same arrangement the entity-pages DB uses: a URL an
    # ephemeral-filesystem host can read without a rebuild. The file wins
    # when both are set (tests, and a developer reading a local sweep).
    # Empty string disables the fetch: ``/source-health`` then answers
    # ``available: false`` and the sources page shows no health at all.
    source_health_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "source-health-latest/source-health.json"
        ),
        alias="OPENCHECK_SOURCE_HEALTH_URL",
    )
    source_health_file: str | None = Field(
        default=None, alias="OPENCHECK_SOURCE_HEALTH_FILE"
    )
    # Directory of a built frontend (frontend/dist). When set, the backend
    # serves the SPA itself — the single-service arrangement that lets
    # opencheck.world serve /entity/* pages from one origin: Render
    # static-site rewrites cannot proxy to another service (verified against
    # Render's docs, 2026-08-03), so the fallback documented on the SEO
    # ticket applies. Unset by default: the existing static-site deploy is
    # untouched until the cutover flips this on.
    frontend_dist_dir: str | None = Field(
        default=None, alias="OPENCHECK_FRONTEND_DIST"
    )
    # GoatCounter endpoint for the server-rendered entity/browse pages
    # (Phase 89 — privacy-respecting analytics). Cookie-less; pages record
    # only fixed path buckets ("/entity", "/browse"), never LEIs or query
    # strings. Set to an empty string to disable analytics on these pages.
    # The SPA's endpoint is baked into frontend/src/lib/analytics.ts.
    goatcounter_endpoint: str = Field(
        default="https://opencheck.goatcounter.com/count",
        alias="OPENCHECK_GOATCOUNTER_ENDPOINT",
    )
    # IndexNow shared key (Phase 91 — SEO Phase D). Served back at
    # /{key}.txt so search engines can verify ownership of the
    # URLs the monthly refresh submits. Same value as the GitHub Actions
    # secret INDEXNOW_KEY. Unset = key route 404s and submission is skipped.
    indexnow_key: str | None = Field(default=None, alias="OPENCHECK_INDEXNOW_KEY")

    # --- Phase 215: the watchlist ---
    # SQLite file holding watched LEIs, their baselines and the change log
    # (opencheck/watchlist.py). On Render it sits on the persistent disk
    # beside the GLEIF mirror. Unset = the feature is off: the /watch routes
    # answer 503 and no background work runs.
    watchlist_db_file: str | None = Field(default=None, alias="OPENCHECK_WATCHLIST_DB_FILE")
    # Caps. Cheap insurance: the re-run cost is proportional to how much of
    # GLEIF changes (0.47 %/day measured), not to how many LEIs are watched.
    watchlist_max_total: int = Field(default=200, alias="OPENCHECK_WATCHLIST_MAX_TOTAL")
    watchlist_max_per_list: int = Field(default=10, alias="OPENCHECK_WATCHLIST_MAX_PER_LIST")
    # Phase 234: a list nobody has opened (page or Atom feed) for this many
    # days is deleted with its watches, so abandoned lists cannot hold the
    # instance cap forever. 0 disables.
    watchlist_stale_days: int = Field(default=90, alias="OPENCHECK_WATCHLIST_STALE_DAYS")
    # pKYC stage C: the notice written at ``stale_days`` is followed by
    # deletion this many days later; and a watch whose last full re-run is
    # this old is "due a review" on the page (0 disables the due chip).
    watchlist_delete_grace_days: int = Field(default=30, alias="OPENCHECK_WATCHLIST_DELETE_GRACE_DAYS")
    watchlist_review_days: int = Field(default=90, alias="OPENCHECK_WATCHLIST_REVIEW_DAYS")
    # The worker: drains queued re-runs (at most this many per tick) and,
    # when due, catches up on OpenSanctions' entity deltas. 0 disables the
    # worker; 0 on the OpenSanctions interval disables Tier 2 only.
    watchlist_interval_s: float = Field(default=300.0, alias="OPENCHECK_WATCHLIST_INTERVAL_S")
    watchlist_reruns_per_tick: int = Field(default=5, alias="OPENCHECK_WATCHLIST_RERUNS_PER_TICK")
    watchlist_opensanctions_interval_s: float = Field(
        default=10800.0, alias="OPENCHECK_WATCHLIST_OPENSANCTIONS_INTERVAL_S"
    )
    # The BODACC tier (France): how often each watched SIREN's new notices are
    # read. BODACC publishes once a day, about 06:15 UTC; 0 disables the tier.
    watchlist_bodacc_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_WATCHLIST_BODACC_INTERVAL_S"
    )
    # The Japan tier: how often the National Tax Agency's diff page is read
    # for new daily files (one a business day). 0 disables the tier.
    watchlist_nta_japan_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_WATCHLIST_NTA_JAPAN_INTERVAL_S"
    )

    # --- The daily changes list (shadow; opencheck/daily_changes.py) ---
    # SQLite file holding each day's graded GLEIF and OpenSanctions changes
    # for every LEI. Unset = the feature is off: nothing is read, nothing is
    # served. The worker reads OpenSanctions' entity deltas every interval
    # (0 disables it; the GLEIF side rides on the mirror refresh) and days
    # older than the retention are deleted.
    daily_changes_db_file: str | None = Field(default=None, alias="OPENCHECK_DAILY_CHANGES_DB_FILE")
    daily_changes_interval_s: float = Field(
        default=10800.0, alias="OPENCHECK_DAILY_CHANGES_INTERVAL_S"
    )
    daily_changes_keep_days: int = Field(default=30, alias="OPENCHECK_DAILY_CHANGES_KEEP_DAYS")

    # --- The OpenSanctions bulk-files ticket (29 Nov 2026) ---
    # Where OpenSanctions and EveryPolitician answers are cached. Unset = the
    # response cache under the data root, which is ephemeral on Render, so
    # every deploy wiped every answer (opencheck/opensanctions_cache.py).
    opensanctions_cache_dir: str | None = Field(
        default=None, alias="OPENCHECK_OPENSANCTIONS_CACHE_DIR"
    )
    # How long a cached /search or /match answer is trusted. Entity reads
    # are expired by the bulk deltas instead (opensanctions_cache).
    opensanctions_search_max_age_hours: float = Field(
        default=24.0, alias="OPENCHECK_OPENSANCTIONS_SEARCH_MAX_AGE_HOURS"
    )
    # SQLite file the OpenSanctions request counter writes through to
    # (opencheck/opensanctionsstats.py), so a month's count spans deploys.
    opensanctions_stats_db_file: str | None = Field(
        default=None, alias="OPENCHECK_OPENSANCTIONS_STATS_DB_FILE"
    )
    # The lookup's LEI subject screen reads the bulk-file table the daily
    # changes worker keeps (daily_changes.os_leis) instead of /search, when
    # that table was brought up to date within this many hours. 0 = always
    # ask the API.
    opensanctions_local_screen_max_lag_hours: float = Field(
        default=24.0, alias="OPENCHECK_OPENSANCTIONS_LOCAL_SCREEN_MAX_LAG_HOURS"
    )
    # Option 3, the local name prefilter (opencheck/opensanctions_prefilter.py):
    # "shadow" builds a word index and a near-name index (~340 MB, from a 2.6 GB
    # download once a day) from OpenSanctions' bulk files on the cache disk and
    # counts, beside every name screen, what each candidate rule would
    # have skipped and missed. It never skips. "off" (the default) builds
    # nothing.
    opensanctions_prefilter_mode: str = Field(
        default="off", alias="OPENCHECK_OPENSANCTIONS_PREFILTER_MODE"
    )

    # --- Phase 268: record-consistency counters ---
    # SQLite file the /consistencystats counters are written through to
    # (opencheck/consistencystats.py) so the shadow-mode measurement window
    # survives deploys. Integer counts under closed-vocabulary keys only. On
    # Render it sits on the persistent disk beside the watchlist. Unset =
    # in-process counters that reset on every deploy.
    consistencystats_db_file: str | None = Field(
        default=None, alias="OPENCHECK_CONSISTENCYSTATS_DB_FILE"
    )

    # --- Phase 216: saved reports ---
    # SQLite file holding saved reports — a completed lookup's event stream,
    # frozen with its narrative, dispositions and licence assessment — and the
    # live analyst disposition sheets (opencheck/saved_reports.py). On Render
    # it sits on the persistent disk beside the mirror and the watchlist.
    # Unset = saved reports are off (/saved-reports answers 503) and
    # dispositions fall back to JSON files under the data root.
    saved_reports_db_file: str | None = Field(
        default=None, alias="OPENCHECK_SAVED_REPORTS_DB_FILE"
    )
    # How long a saved report is kept from its save (or its last extension).
    saved_reports_retention_days: int = Field(
        default=90, alias="OPENCHECK_SAVED_REPORTS_RETENTION_DAYS"
    )
    # Cap on stored reports per instance — insurance for the disk; a report
    # is ~5–20 KB gzipped (measured 16 Sept 2026).
    saved_reports_max_total: int = Field(
        default=5000, alias="OPENCHECK_SAVED_REPORTS_MAX_TOTAL"
    )
    # How often expired reports are deleted. 0 disables the pruning task
    # (reads of an expired report still answer 410 and delete it).
    saved_reports_prune_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_SAVED_REPORTS_PRUNE_INTERVAL_S"
    )

    # --- Phase 260: off-host backups of OpenCheck's own SQLite files ---
    # watchlist.sqlite and saved_reports.sqlite live on one Render disk. Once
    # a day (opencheck/backups.py) each is copied with SQLite's online backup
    # API, integrity-checked, gzipped, encrypted (AES-256-GCM, key from the
    # passphrase by scrypt) and uploaded as an asset of one release on a
    # PRIVATE GitHub repository. All three settings must be set, or nothing
    # runs; the task refuses a repository GitHub reports as public — saved
    # reports are unlisted capabilities and a watchlist names what someone
    # watches. Restore with backend/scripts/restore_backup.py.
    backup_github_repo: str | None = Field(default=None, alias="OPENCHECK_BACKUP_GITHUB_REPO")
    # A fine-grained token with Contents: read and write on that one repo.
    backup_github_token: str | None = Field(default=None, alias="OPENCHECK_BACKUP_GITHUB_TOKEN")
    # Named *_secret so opencheck.secret_scrub redacts it from any message.
    backup_passphrase_secret: str | None = Field(default=None, alias="OPENCHECK_BACKUP_PASSPHRASE")
    backup_release_tag: str = Field(default="sqlite-backups", alias="OPENCHECK_BACKUP_RELEASE_TAG")
    # Seconds between backups of a file, judged from the newest asset already
    # on the release — so a deploy does not reset the clock. The task wakes
    # hourly to ask. 0 disables.
    backup_interval_s: float = Field(default=86400.0, alias="OPENCHECK_BACKUP_INTERVAL_S")
    # How many backups of each file the release keeps; older ones are deleted.
    backup_keep: int = Field(default=14, alias="OPENCHECK_BACKUP_KEEP")

    # --- Rate limiting / abuse protection (see opencheck/ratelimit.py) ---
    # Master switch. The test suite turns it off in conftest.py so unrelated
    # tests never trip budgets; dedicated tests re-enable it per-fixture.
    rate_limit_enabled: bool = Field(default=True, alias="OPENCHECK_RATE_LIMIT_ENABLED")
    # Per-IP budget for the fan-out endpoints (/lookup, /lookup-stream, /search,
    # /stream, /report, /export). Each request dispatches every registered
    # source adapter, so this is the budget that protects key-gated upstream
    # quotas (Companies House, NZBN, CVR, OpenSanctions, …).
    rate_limit_lookup: str = Field(default="10/minute", alias="OPENCHECK_RATE_LIMIT_LOOKUP")
    # Per-IP budget for the expensive synthesis endpoints (/narrative burns
    # Anthropic tokens; /export/pdf and /export-network burn CPU).
    rate_limit_heavy: str = Field(default="3/minute", alias="OPENCHECK_RATE_LIMIT_HEAVY")
    # Per-IP budget for everything else public (per-source retries, history,
    # securities, share pages, …; expansion moved to the lookup tier in Phase 234). Generous: normal UI usage fires
    # several of these per lookup.
    rate_limit_default: str = Field(default="60/minute", alias="OPENCHECK_RATE_LIMIT_DEFAULT")
    # --- Phase 234: full lookups, whoever asks for them (opencheck/lookup_budget.py) ---
    # Every fresh pipeline run a client causes — /lookup, /lookup-stream,
    # /expand, each LEI of /expand-layer, a watch baseline, a batch row, an
    # MCP tool, an export — is charged to ONE per-IP budget, sized by
    # ``rate_limit_lookup`` above. A replayed or joined run costs nothing.
    # Process-wide cap on pipelines running at once (0 = no cap) and how long
    # a fresh run may queue for a slot before it is refused with a 503.
    lookup_max_concurrent: int = Field(default=4, alias="OPENCHECK_LOOKUP_MAX_CONCURRENT")
    lookup_queue_wait_s: float = Field(default=60.0, alias="OPENCHECK_LOOKUP_QUEUE_WAIT_S")
    # Phase 238: a run started from the interactive stream (/lookup-stream)
    # waits this long instead, because the loading grid tells the reader it
    # is waiting and where it is in the queue. Every other caller keeps
    # ``lookup_queue_wait_s``: a JSON client, a batch row or an MCP tool has
    # nothing to show while it waits, and a 503 with Retry-After is clearer.
    lookup_stream_queue_wait_s: float = Field(
        default=300.0, alias="OPENCHECK_LOOKUP_STREAM_QUEUE_WAIT_S"
    )
    # How long a batch row (REST or MCP) waits for the caller's lookup budget
    # to free before the row is reported failed. Interactive callers never
    # wait — they get a 429 with Retry-After.
    batch_budget_wait_s: float = Field(default=90.0, alias="OPENCHECK_BATCH_BUDGET_WAIT_S")
    # GLEIF calls from discretionary routes (share cards, /resolve-national-id,
    # /subsidiaries, /securities) are refused rather than queued once fewer
    # than this many slots of the per-minute GLEIF budget are left, so a
    # crawler on those routes cannot starve a lookup's anchor resolution.
    gleif_lookup_reserve: int = Field(default=10, alias="OPENCHECK_GLEIF_LOOKUP_RESERVE")
    # Per-IP quotas on things that fill a process-wide cap (in-memory; reset
    # on deploy): new watchlists and saved reports.
    watchlist_new_lists_per_ip: str = Field(
        default="5/day", alias="OPENCHECK_WATCHLIST_NEW_LISTS_PER_IP"
    )
    saved_reports_per_ip: str = Field(default="20/day", alias="OPENCHECK_SAVED_REPORTS_PER_IP")
    # --- Outbound GLEIF budget (see opencheck/gleif_throttle.py) ---
    # GLEIF rate-limits by IP at 60 req/min, shared across everything this
    # process sends it (anchor lookups, /securities ISINs, Time Machine,
    # subsidiary reveals). This is OUR ceiling — kept under GLEIF's so bursts
    # queue here instead of burning GLEIF's sliding window with 429s (which
    # still count against it). 0 disables the throttle entirely; the test
    # suite does that in conftest.py, dedicated tests re-enable per-fixture.
    gleif_rate_limit_per_minute: int = Field(
        default=50, alias="OPENCHECK_GLEIF_RATE_LIMIT_PER_MINUTE"
    )
    # How long one GLEIF request may wait for a budget slot before giving up
    # (GleifRateLimitedError → the adapter's stale-cache/snapshot fallback).
    gleif_throttle_max_wait_s: float = Field(
        default=15.0, alias="OPENCHECK_GLEIF_THROTTLE_MAX_WAIT_S"
    )
    # --- Outbound pacing for other per-IP quotas (see opencheck/host_throttle.py) ---
    # KvK open data (opendata.kvk.nl) allows ONE request per minute per IP and
    # answers a spent quota with a bare 429 (no Retry-After). 0 disables the
    # pacing (the test suite does). The wait is how long one KvK request may
    # queue for its slot before the adapter degrades without sending: kept
    # under the lookup's 30 s per-source budget for interactive use; the
    # source-health sweep raises it so a batch job queues through the window.
    kvk_rate_limit_per_minute: int = Field(
        default=1, alias="OPENCHECK_KVK_RATE_LIMIT_PER_MINUTE"
    )
    kvk_throttle_max_wait_s: float = Field(
        default=20.0, alias="OPENCHECK_KVK_THROTTLE_MAX_WAIT_S"
    )
    # Where KvK answers are cached. Unset = the response cache under the data
    # root, which is ephemeral on Render: every deploy wiped every Dutch answer
    # and each card asked KvK's shared 200-per-five-minutes pool again. Render
    # points it at the persistent disk (Stephen, 17 Nov 2026).
    kvk_cache_dir: str | None = Field(default=None, alias="OPENCHECK_KVK_CACHE_DIR")
    # How long a cached KvK answer is used before KvK is asked again. A
    # register status change can show this many days late; a cached absence
    # (404) still expires after cache.ABSENT_TTL_DAYS.
    kvk_cache_max_age_days: float = Field(
        default=30.0, alias="OPENCHECK_KVK_CACHE_MAX_AGE_DAYS"
    )
    # Taiwan GCIS (data.gcis.nat.gov.tw) caps each API user's concurrent
    # connections and daily calls without publishing the numbers. A lookup
    # sends two or three requests; 60 a minute keeps a burst of lookups
    # polite. 0 disables the pacing (the test suite does).
    gcis_rate_limit_per_minute: int = Field(
        default=60, alias="OPENCHECK_GCIS_RATE_LIMIT_PER_MINUTE"
    )
    gcis_throttle_max_wait_s: float = Field(
        default=10.0, alias="OPENCHECK_GCIS_THROTTLE_MAX_WAIT_S"
    )
    # INSEE's API Sirene (api.insee.fr) allows 30 requests a minute per key
    # and answers a spent minute with a 429. A lookup sends two (the unit and
    # its head office). 0 disables the pacing (the test suite does).
    insee_rate_limit_per_minute: int = Field(
        default=30, alias="OPENCHECK_INSEE_RATE_LIMIT_PER_MINUTE"
    )
    insee_throttle_max_wait_s: float = Field(
        default=15.0, alias="OPENCHECK_INSEE_THROTTLE_MAX_WAIT_S"
    )
    # Phase 144: when the anchor LEI exists in the entity-pages Golden Copy,
    # don't make the user sit out the full max-wait — if the live anchor fetch
    # hasn't completed within this many seconds, serve the snapshot instead
    # (honestly badged). Only applies when a snapshot row exists, so
    # deployments without the entity-pages DB keep the full live wait.
    # 0 disables the early fallback. Measured 2026-08-29: under crawler
    # saturation the anchor stalled ~15–21s before falling back; this caps it.
    gleif_snapshot_after_s: float = Field(
        default=5.0, alias="OPENCHECK_GLEIF_SNAPSHOT_AFTER_S"
    )
    # Phase 179: serve the GLEIF anchor, its parents, reporting exceptions
    # and children from the entity-pages mirror FIRST when the mirror holds
    # the LEI (a Phase 178 v2 file), and go live only on a miss. Off, the
    # order is Phase 143's: live, then stale cache, then the snapshot as the
    # last line before a 503. The mirror is refreshed by the monthly rebuild
    # today and by Phase 180's in-process deltas; search, national-ID
    # resolution and /field-modifications stay live regardless. Default off
    # until the measurement gate on the Golden Copy ticket is passed.
    gleif_mirror_first: bool = Field(
        default=False, alias="OPENCHECK_GLEIF_MIRROR_FIRST"
    )
    # Phase 179: after a mirror-served anchor, fetch the live Level 1 record
    # in the background — only when the throttle has headroom, never blocking
    # the lookup — and count whether it agrees with the mirror on the fields
    # the mapper reads (/mirror). Measures the freshness story instead of
    # asserting it. Off by default; costs one GLEIF call per mirror hit.
    gleif_live_confirm: bool = Field(
        default=False, alias="OPENCHECK_GLEIF_LIVE_CONFIRM"
    )
    # Phase 180: how often the in-process refresh polls GLEIF's Golden Copy
    # publish API and applies the smallest delta that covers the gap between
    # the mirror's watermark and the latest publish (three publishes a day;
    # a LastDay delta is under a megabyte). 0 disables it. Does nothing
    # unless a Phase 178 mirror is configured; a gap the deltas cannot cover
    # (over 31 days) is closed by re-downloading the release asset.
    mirror_refresh_interval_s: float = Field(
        default=3600.0, alias="OPENCHECK_MIRROR_REFRESH_INTERVAL_S"
    )
    # --- Phase 208: the OECD-UNSD MEIP register as BODS (opencheck/meip.py) ---
    # Local path of ``meip.sqlite`` (built by scripts/build_meip.py from the
    # OECD's BODS release + the Global Register spreadsheet). Unset = the data
    # root's ``meip.sqlite``; on Render, a path on the persistent disk. When
    # absent it is downloaded from the URL below at boot; without either the
    # ``meip`` source covers nothing and the Subsidiaries tab falls back to
    # the committed LEI-keyed subset.
    meip_db_file: str | None = Field(default=None, alias="OPENCHECK_MEIP_DB_FILE")
    # Release asset the file is downloaded from when absent, and replaced
    # from when the asset is not the one on disk. Empty string disables it.
    meip_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "meip-bods-2024/meip.sqlite.gz"
        ),
        alias="OPENCHECK_MEIP_DB_URL",
    )
    # --- Phase 186: the UK PSC graph (opencheck/psc_graph.py) ---
    # A local ``psc_graph.sqlite`` — every active Companies House PSC record,
    # built daily from the register's own snapshot by refresh-psc-graph.yml
    # and published as the ``psc-graph-latest`` release asset. On Render it
    # is ``/var/data/psc_graph.sqlite`` on the persistent disk. Unset = no
    # graph: the Companies House adapter walks the register live, as before.
    psc_graph_db_file: str | None = Field(default=None, alias="OPENCHECK_PSC_GRAPH_DB_FILE")
    # Where the file is downloaded from when absent, and replaced from when
    # the asset is not the one on disk (the Phase 181 boot rule). Only read
    # when a file path is configured — a 2.2 GB file belongs on the disk,
    # not in /tmp on every boot. Empty string disables the download.
    psc_graph_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "psc-graph-latest/psc_graph.sqlite.gz"
        ),
        alias="OPENCHECK_PSC_GRAPH_DB_URL",
    )
    # How often the asset check re-runs in-process, so the daily seed lands
    # without a deploy (default six hours; 0 disables the loop, boot still
    # checks once).
    psc_graph_refresh_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_PSC_GRAPH_REFRESH_INTERVAL_S"
    )
    # Phase 188 (reserved here so /pscgraph can report it): walk the
    # corporate-PSC chain above a UK subject on the local graph instead of
    # calling the register hop by hop. Default off until a live-versus-local
    # comparison on the curated UK examples.
    ch_graph_first: bool = Field(default=False, alias="OPENCHECK_CH_GRAPH_FIRST")
    # Phase 187: run the PSC stream consumer when a graph file and a
    # streaming key are configured (default on; ``false`` keeps the graph as
    # seeded — a developer with the key who does not want a live connection).
    psc_stream_enabled: bool = Field(default=True, alias="OPENCHECK_PSC_STREAM_ENABLED")
    # The stream endpoint; only tests point it elsewhere.
    psc_stream_url: str = Field(
        default="https://stream.companieshouse.gov.uk/persons-with-significant-control",
        alias="OPENCHECK_PSC_STREAM_URL",
    )
    # Phase 144: refuse declared automated clients (memwatch.is_bot on the
    # User-Agent) on /lookup-stream, the interactive app's SSE endpoint.
    # robots.txt has always disallowed it; a crawler there is ignoring robots
    # and burning the shared upstream budgets (GLEIF's 60 req/min IP cap
    # first among them). Bots get a 403 pointing at the crawlable /entity
    # pages and the plain /lookup JSON API. The gate deliberately does NOT
    # cover /lookup itself — that is the promoted programmatic API, and
    # `python`/`curl`/`httpx` UAs are its legitimate callers.
    bot_gate_lookup_stream: bool = Field(
        default=True, alias="OPENCHECK_BOT_GATE_LOOKUP_STREAM"
    )
    # The bot gate's one door (bot_gate.py): a request carrying this value in
    # the X-OpenCheck-QA header passes the gate. For OpenCheck's own scheduled
    # test agents, which drive the site in headless Chromium. Unset (or under
    # 24 characters) = no door. Secret: set it on Render and in the agents'
    # environment, never in the repo.
    qa_bypass_token: str = Field(default="", alias="OPENCHECK_QA_BYPASS_TOKEN")

    # Phase 164: pipelines in flight per /batch-stream request. Each cold
    # anchor costs 4–6 GLEIF calls against the shared 50/min budget (Phase
    # 143), so one batch must never monopolise what human lookups queue
    # behind. Two is the design number; raise only with the throttle.
    batch_concurrency: int = Field(default=2, alias="OPENCHECK_BATCH_CONCURRENCY")

    # --- Memory + traffic instrumentation (see opencheck/memwatch.py) ---
    # Interval (seconds) between "memwatch" memory-report log lines. 0 disables
    # the reporter (the access log below is controlled separately). Added after
    # the 2026-08-05/06 Render OOM restarts so the next one is diagnosable
    # from the log stream alone.
    memwatch_interval_s: float = Field(default=30.0, alias="OPENCHECK_MEMWATCH_INTERVAL")
    # RSS as a percentage of the container memory limit above which the
    # memwatch line escalates to WARNING (and, when tracemalloc is on, dumps
    # the top Python allocation sites).
    memwatch_warn_pct: float = Field(default=85.0, alias="OPENCHECK_MEMWATCH_WARN_PCT")
    # Opt-in tracemalloc tracing for the high-water dump. Off by default:
    # tracing costs extra memory (it records every allocation's traceback),
    # which is exactly what an OOM-bound instance can't spare. Turn on
    # temporarily when the memwatch lines alone don't name the culprit.
    memwatch_tracemalloc: bool = Field(default=False, alias="OPENCHECK_MEMWATCH_TRACEMALLOC")
    # Per-request access-log lines (method, path, status, duration, UA, bot
    # flag). uvicorn's own access log has no User-Agent, which makes crawler
    # traffic invisible — this replaces it for diagnosis purposes.
    access_log_enabled: bool = Field(default=True, alias="OPENCHECK_ACCESS_LOG")
    # Override for the container memory limit (MB) used in the memwatch pct
    # calculation. Unset = read from cgroups (correct on Render/Docker).
    memory_limit_mb: float | None = Field(default=None, alias="OPENCHECK_MEMORY_LIMIT_MB")

    # --- Identifier checksum enforcement (see opencheck/identifiers.py) ---
    # Master switch for check-digit *enforcement*: LEI mod-97 fast-fail at the
    # API boundaries, checksum-aware LEI classification in the BODS mappers /
    # reconciler / source adapters, and national-ID check-digit warnings on
    # /resolve-national-id. Shape validation always applies regardless. The
    # test suite turns this off in conftest.py (long-standing fixtures use
    # deliberately fake, shape-valid LEIs); dedicated tests re-enable it —
    # the same arrangement as the rate limiter above.
    identifier_checksums_enforced: bool = Field(
        default=True, alias="OPENCHECK_IDENTIFIER_CHECKSUMS_ENFORCED"
    )

    # --- Source credentials ---
    companies_house_api_key: str | None = Field(default=None, alias="COMPANIES_HOUSE_API_KEY")
    # Phase 187: the Companies House *streaming* API key — a different
    # credential from the REST key, one connection per key. Feeds the local
    # PSC graph (opencheck/psc_stream.py) with every change the register
    # publishes; unset = no stream, the graph stays as seeded. bods-stream
    # holds its own key: sharing one drops one of the two connections.
    companies_house_stream_key: str | None = Field(
        default=None, alias="COMPANIES_HOUSE_STREAM_KEY"
    )
    # Dedicated key for the Time Machine /history filing-history fetch, kept
    # separate from the lookup adapter's key. Falls back to the lookup key if
    # unset (see timeline/service.py).
    companies_house_history_api_key: str | None = Field(
        default=None, alias="COMPANIES_HOUSE_HISTORY_API_KEY"
    )
    # Phase 177: how many hops of UK corporate-PSC chain the Companies House
    # adapter follows above the subject (each hop is four register calls:
    # profile, officers, PSCs, PSC statements). The 2025 UK PSC bulk shows
    # six-layer holding stacks are ordinary (Vosper Thornycroft → Babcock
    # International is six), so the old hard-coded 3 truncated real chains.
    # Well within Companies House's 600 requests / 5 min per key.
    ch_psc_max_depth: int = Field(default=6, alias="OPENCHECK_CH_PSC_MAX_DEPTH")
    # New Zealand NZBN API (Companies Office / MBIE) subscription key.
    nzbn_api_key: str | None = Field(default=None, alias="NZBN_API_KEY")
    # New Zealand Companies Entity Role Search API — separate subscription key,
    # used by the lazy /nz-associations enrichment (director/shareholder links
    # across the register).
    nzbn_role_search_api_key: str | None = Field(
        default=None, alias="NZBN_ROLE_SEARCH_API_KEY"
    )
    # MBIE issues *separate* keys for the sandbox environment — the production
    # keys above are rejected against https://api.business.govt.nz/sandbox/.
    # Used only by the opt-in live smoke tier, to check the address shape of the
    # Companies (Address Information) Amendment Act 2025 ahead of 18 Nov 2026;
    # no adapter reads these, so a deploy can never serve sandbox data as real.
    # That tier runs with OPENCHECK_DISABLE_DOTENV=1 (tests/conftest.py), so
    # these must be exported into the environment — a value in .env alone is not
    # picked up. See .env.example for the command.
    nzbn_sandbox_api_key: str | None = Field(
        default=None, alias="NZBN_SANDBOX_API_KEY"
    )
    nzbn_role_search_sandbox_api_key: str | None = Field(
        default=None, alias="NZBN_ROLE_SEARCH_SANDBOX_API_KEY"
    )

    # --- Corporations Canada (ISED) ---
    # Public-plan API key from the ISED API Gateway.
    # Register at: https://api.ised-isde.canada.ca/corporations/api
    # Must be provided via .env (never committed to the repository).
    corporations_canada_api_key: str | None = Field(
        default=None, alias="CORPORATIONS_CANADA_API_KEY"
    )
    # User key for the Federal Corporation API (released November 2026), the
    # one that serves individuals with significant control as BODS 0.4
    # statements. A separate subscription from the key above, sent as the
    # ``user_key`` header. Register at:
    # https://api.ised-isde.canada.ca/en/docs?api=corporation
    corporation_canada_v1_api_key: str | None = Field(
        default=None, alias="CORPORATION_CANADA_V1_API_KEY"
    )
    # The daily index of the Federal Corporations open data (four English
    # CSVs on open.canada.ca, OGL-Canada), built by
    # scripts/build_corporations_canada_index.py in
    # .github/workflows/refresh-corporations-canada-index.yml and shipped as
    # the ``corporations-canada-index`` release asset. ~435 MB on disk
    # (/var/data on Render), ~125 MB gzipped. Unset: the data-root default
    # (``corporations_canada.sqlite``); an empty URL disables the download.
    corporations_canada_db_file: str | None = Field(
        default=None, alias="CORPORATIONS_CANADA_DB_FILE"
    )
    corporations_canada_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "corporations-canada-index/corporations_canada.sqlite.gz"
        ),
        alias="CORPORATIONS_CANADA_DB_URL",
    )
    opensanctions_api_key: str | None = Field(default=None, alias="OPENSANCTIONS_API_KEY")
    openaleph_api_key: str | None = Field(default=None, alias="OPENALEPH_API_KEY")
    # Wikirate REST API (https://wikirate.org/use_the_API) — sent as the
    # X-API-Key header. Effectively required: anonymous server-side requests
    # are blocked by Wikirate's Cloudflare bot protection (verified
    # 2026-07-07), so the adapter skips silently when unset. 60 req/min.
    wikirate_api_key: str | None = Field(default=None, alias="WIKIRATE_API_KEY")
    # Wikirate's new REST API (https://wikirate.org/api, launched 1 Nov 2026):
    # three values from the account's "API access" page, under Wikirate's own
    # .env names. The publishable key is the same for every user; the token
    # (``wr_…``) is personal and secret. With both set the adapter reads the
    # REST API; the legacy API (WIKIRATE_API_KEY) is retired after 31 Dec 2026.
    wikirate_api_url: str = Field(
        default="https://data.wikirate.org", alias="WIKIRATE_API_URL"
    )
    wikirate_publishable_key: str | None = Field(
        default=None, alias="WIKIRATE_PUBLISHABLE_KEY"
    )
    wikirate_api_token: str | None = Field(default=None, alias="WIKIRATE_API_TOKEN")
    # Which Wikirate API the adapter reads: ``auto`` (the REST API when its
    # credentials are set, else the legacy API), ``rest`` or ``legacy``. Set
    # ``legacy`` on Render to roll back without a deploy.
    wikirate_backend: str = Field(default="auto", alias="WIKIRATE_BACKEND")

    # --- OpenFIGI (securities enrichment: ISIN → FIGI / security type) ---
    # Free key from https://www.openfigi.com/api — sent as the X-OPENFIGI-APIKEY
    # header. Optional: the /v3/mapping endpoint works without a key at a lower
    # rate limit (and smaller batch size). Used by the securities service to
    # type the handful of ISINs we actually display.
    openfigi_api_key: str | None = Field(default=None, alias="OPENFIGI_API_KEY")

    # --- LSEG PermID (the primary stock-exchange listing, Phase 236) ---
    # Free key for registered users at https://permid.org — sent as the
    # ``access-token`` query parameter, which is why every PermID error goes
    # through ``secret_scrub``. Unset → no listing line and no request.
    permid_api_key: str | None = Field(default=None, alias="PERMID_API_KEY")
    # Sanctioned-securities overlay: path to the compact LEI→ISIN index built
    # from the free OpenSanctions securities.csv export by
    # scripts/extract_securities.py. When unset, the securities panel runs on
    # GLEIF + OpenFIGI alone (no sanctioned banner). OpenSanctions has no live
    # securities-by-LEI API — that collection is a bulk-export wrapper.
    securities_index_file: str | None = Field(
        default=None, alias="OPENCHECK_SECURITIES_INDEX_FILE"
    )
    # Alternative to the local file: a URL (GitHub raw / release asset / S3) the
    # backend downloads at startup. Preferred on ephemeral-filesystem hosts
    # (Render) so the index can be refreshed without rebuilding the image. The
    # file wins if both are set.
    securities_index_url: str | None = Field(
        default=None, alias="OPENCHECK_SECURITIES_INDEX_URL"
    )
    # --- Phase 258: GLEIF's ISIN-to-LEI file as a local table (isin_index.py) ---
    # Built on the server from GLEIF's daily keyless zip — at boot when absent,
    # then whenever GLEIF publishes a newer file. ``/securities`` reads it
    # before calling GLEIF. Unset = a file in the system temp directory; on
    # Render it lives on the persistent disk (render.yaml).
    isin_index_db_file: str | None = Field(default=None, alias="OPENCHECK_ISIN_INDEX_DB_FILE")
    # ``false`` never downloads: a file already at the path is used as found.
    # Downloads also need OPENCHECK_ALLOW_LIVE.
    isin_index_sync: bool = Field(default=True, alias="OPENCHECK_ISIN_INDEX_SYNC")
    # How often to ask GLEIF whether a newer file exists (one small JSON call;
    # a rebuild only when the file name changed). 0 disables the loop; boot
    # still checks once.
    isin_index_refresh_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_ISIN_INDEX_REFRESH_INTERVAL_S"
    )
    # A table whose file is older than this is not used — /securities falls
    # back to the (cached) live GLEIF call rather than serve an old count.
    isin_index_max_age_days: float = Field(
        default=3.0, alias="OPENCHECK_ISIN_INDEX_MAX_AGE_DAYS"
    )
    # --- GLEIF's official LEI mapping files (gleif_mappings.py) ---
    # One SQLite table per file (PermID, OpenCorporates, QCC, BIC, MIC, GEM),
    # built on the server from mapping.gleif.org at boot when absent and when
    # GLEIF publishes a newer file. Unset = the system temp directory; on
    # Render the persistent disk (render.yaml).
    gleif_mappings_dir: str | None = Field(default=None, alias="OPENCHECK_GLEIF_MAPPINGS_DIR")
    # ``false`` never downloads: tables already in the directory are used as
    # found. Downloads also need OPENCHECK_ALLOW_LIVE.
    gleif_mappings_sync: bool = Field(default=True, alias="OPENCHECK_GLEIF_MAPPINGS_SYNC")
    # How often to ask GLEIF whether newer files exist. 0 disables the loop;
    # boot still checks once.
    gleif_mappings_refresh_interval_s: float = Field(
        default=21600.0, alias="OPENCHECK_GLEIF_MAPPINGS_REFRESH_INTERVAL_S"
    )
    wikidata_sparql_endpoint: str = Field(
        default="https://query-next.wikidata.org/sparql",
        alias="WIKIDATA_SPARQL_ENDPOINT",
    )

    # --- OpenCorporates ---
    opencorporates_api_key: str | None = Field(
        default=None, alias="OPENCORPORATES_API_KEY"
    )
    # Path to the OpenCorporates Relationships bulk CSV file.
    # When set, the OpenCorporates adapter will look up ownership relationships
    # from this file instead of (or in addition to) the live /network API
    # endpoint.  Leave unset (default) to disable bulk-file lookup entirely.
    # The file must match the OC Relationships CSV schema (columns:
    # relationship_type, oc_relationship_identifier, subject_entity_name,
    # subject_entity_company_number, subject_entity_jurisdiction_code,
    # object_entity_name, object_entity_company_number,
    # object_entity_jurisdiction_code, percentage_min_share_ownership, …).
    opencorporates_relationships_file: str | None = Field(
        default=None, alias="OPENCORPORATES_RELATIONSHIPS_FILE"
    )

    # --- Zefix (Swiss Federal Commercial Registry) ---
    # HTTP Basic credentials — request via zefix@bj.admin.ch.
    zefix_username: str | None = Field(default=None, alias="ZEFIX_USERNAME")
    zefix_password: str | None = Field(default=None, alias="ZEFIX_PASSWORD")

    # --- INPI (Institut National de la Propriété Industrielle) ---
    # Bearer token auth: POST /api/sso/login with username + password.
    # Request access at https://registre-national-entreprises.inpi.fr/
    inpi_username: str | None = Field(default=None, alias="INPI_USERNAME")
    inpi_password: str | None = Field(default=None, alias="INPI_PASSWORD")

    # --- Bolagsverket (Swedish Companies Registration Office) ---
    # OAuth2 Client Credentials Grant. The client_id and client_secret are
    # issued via the developer portal. Request access at:
    #   https://portal.api.bolagsverket.se/ (production)
    #   https://portal-accept2.api.bolagsverket.se/ (test/accept2)
    # BOLAGSVERKET_API_KEY is the OAuth2 client_id (Consumer Key).
    # BOLAGSVERKET_CLIENT_SECRET is the OAuth2 client_secret (Consumer Secret).
    bolagsverket_api_key: str | None = Field(default=None, alias="BOLAGSVERKET_API_KEY")
    bolagsverket_client_secret: str | None = Field(default=None, alias="BOLAGSVERKET_CLIENT_SECRET")
    # The index packed by scripts/build_bolagsverket_index.py from the weekly
    # open bulk file. The firewall in front of that file and the API refuses
    # cloud addresses (24 Dec 2026), so it is built on a home connection
    # (scripts/refresh_bolagsverket_index.sh) and shipped in as a release
    # asset. Unset: the data-root default (``bolagsverket.sqlite``).
    bolagsverket_db_file: str | None = Field(default=None, alias="BOLAGSVERKET_DB_FILE")
    # Downloaded at boot when absent, replaced when the asset changed. Empty
    # string disables the download.
    bolagsverket_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "bolagsverket-index/bolagsverket.sqlite.gz"
        ),
        alias="BOLAGSVERKET_DB_URL",
    )

    # --- Slovakia RPO ---
    # The index packed by scripts/build_rpo_slovakia_index.py from the
    # register's bulk export, daily on GitHub Actions
    # (.github/workflows/refresh-rpo-slovakia-index.yml). Unset: the data-root
    # default (``rpo_slovakia.sqlite``).
    rpo_slovakia_db_file: str | None = Field(default=None, alias="RPO_SLOVAKIA_DB_FILE")
    # Downloaded at boot when absent, replaced when the asset changed. Empty
    # string disables the download.
    rpo_slovakia_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "rpo-slovakia-index/rpo_slovakia.sqlite.gz"
        ),
        alias="RPO_SLOVAKIA_DB_URL",
    )

    # --- Singapore ACRA (data.gov.sg datastore_search) ---
    # Optional. The API answers without a key at 4 requests per 10 seconds; a
    # free developer key (data.gov.sg → log in → Create API Key) raises that to
    # 8 and is sent as the ``x-api-key`` header. A wrong key is NOT rejected —
    # it silently gets the keyless limit — so verify a new key by bursting the
    # download endpoint (see sources/acra_singapore.py).
    # License: Singapore Open Data Licence 1.0.
    data_gov_sg_api_key: str | None = Field(default=None, alias="DATA_GOV_SG_API_KEY")

    # --- Socrata (data.ny.gov — New York DOS, Phase 263) ---
    # Optional. Socrata throttles keyless requests from a shared per-IP pool
    # and does not throttle requests carrying an application token. Free: sign
    # in at data.ny.gov → Developer Settings → Create New App Token. Sent as
    # the ``X-App-Token`` header, never in the URL. One token works on any
    # Socrata portal.
    socrata_app_token: str | None = Field(default=None, alias="SOCRATA_APP_TOKEN")

    # --- Cyprus DRCOR (data.gov.cy open data, CC BY 4.0) ---
    # No API key and no query API: the register is three monthly CSV
    # distributions, built into a SQLite index by
    # scripts/build_cyprus_drcor_index.py — monthly on GitHub Actions
    # (.github/workflows/refresh-cyprus-drcor-index.yml; data.gov.cy answers a
    # datacentre address) — and shipped as the ``cyprus-drcor-index`` release
    # asset. Unset: the data-root default (``cyprus_drcor.sqlite``).
    # Source: https://www.data.gov.cy/el/dataset/mitroo-eggegrammenon-etaireion-emporikon-eponymion-kai-synetairismon-stin-kypro
    cyprus_drcor_db_file: str | None = Field(default=None, alias="CYPRUS_DRCOR_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / JAR rule. ~150 MB on disk, ~40 MB gzipped. Empty string
    # disables the download.
    cyprus_drcor_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "cyprus-drcor-index/cyprus_drcor.sqlite.gz"
        ),
        alias="CYPRUS_DRCOR_DB_URL",
    )

    # --- Spain: BORME Section A acts (BOE open-data API) ---
    # No API key. An index of every act published since 1 January 2020,
    # extended each weekday by refresh-borme-index.yml into the
    # ``borme-index`` release asset. Unset: the data-root default
    # (``borme.sqlite``) — deliberately not the persistent disk, which is
    # short of room (Stephen, 30 Nov 2026); the file is re-downloaded at boot.
    borme_db_file: str | None = Field(default=None, alias="BORME_DB_FILE")
    # Empty string disables the download.
    borme_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "borme-index/borme.sqlite.gz"
        ),
        alias="BORME_DB_URL",
    )

    # --- Charity Commission for England and Wales (Register of Charities) ---
    # No API key: the register's daily extract (OGL v3.0) is built into a
    # SQLite index by scripts/build_ccew_index.py — daily on GitHub Actions
    # (.github/workflows/refresh-ccew-index.yml) — and shipped as the
    # ``ccew-index`` release asset. Unset: the data-root default
    # (``ccew.sqlite``). Source: https://register-of-charities.charitycommission.gov.uk/en/register/full-register-download
    ccew_db_file: str | None = Field(default=None, alias="CCEW_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    ccew_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ccew-index/ccew.sqlite.gz"
        ),
        alias="CCEW_DB_URL",
    )

    # --- Charity Commission for Northern Ireland (Register of Charities) ---
    # No API key: the register's CSV export (OGL, per the OpenDataNI listing)
    # is built into a SQLite index by scripts/build_ccni_index.py — daily on
    # GitHub Actions (.github/workflows/refresh-ccni-index.yml) — and shipped
    # as the ``ccni-index`` release asset. Unset: the data-root default
    # (``ccni.sqlite``). Source: https://www.charitycommissionni.org.uk/charity-search/
    ccni_db_file: str | None = Field(default=None, alias="CCNI_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    ccni_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ccni-index/ccni.sqlite.gz"
        ),
        alias="CCNI_DB_URL",
    )

    # --- ASIC company register (Australia; data.gov.au open data) ---
    # No API key: ASIC's weekly company extract and its banned and
    # disqualified organisations register (CC BY 3.0 AU) are built into a
    # SQLite index by scripts/build_asic_companies_index.py — weekly on
    # GitHub Actions (.github/workflows/refresh-asic-companies-index.yml) —
    # and shipped as the ``asic-companies-index`` release asset. Unset: the
    # data-root default (``asic_companies.sqlite``, ~480 MB), re-downloaded
    # at boot; set it under /var/data to keep it on the persistent disk.
    # Source: https://data.gov.au/data/dataset/asic-companies
    asic_companies_db_file: str | None = Field(default=None, alias="ASIC_COMPANIES_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    asic_companies_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "asic-companies-index/asic_companies.sqlite.gz"
        ),
        alias="ASIC_COMPANIES_DB_URL",
    )

    # --- Registre des entreprises du Québec (Données Québec open data) ---
    # No API key: the Registraire des entreprises' open data (CC BY-NC-SA
    # 4.0, twice a month) is built into a SQLite index by
    # scripts/build_req_quebec_index.py — on GitHub Actions
    # (.github/workflows/refresh-req-quebec-index.yml) — and shipped as the
    # ``req-quebec-index`` release asset. Unset: the data-root default
    # (``req_quebec.sqlite``), re-downloaded at boot (Stephen's decision 5,
    # 1 Dec 2026); set it under /var/data to keep it on the persistent disk.
    # Source: https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises
    req_quebec_db_file: str | None = Field(default=None, alias="REQ_QUEBEC_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    req_quebec_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "req-quebec-index/req_quebec.sqlite.gz"
        ),
        alias="REQ_QUEBEC_DB_URL",
    )

    # --- HATVP register of interest representatives (France, lobbying) ---
    # No API key: the HATVP's daily open data file (Licence Ouverte 2.0) is
    # built into a SQLite index by scripts/build_hatvp_lobbying_index.py —
    # daily on GitHub Actions (.github/workflows/refresh-hatvp-lobbying-index.yml)
    # — and shipped as the ``hatvp-lobbying-index`` release asset. Unset: the
    # data-root default (``hatvp_lobbying.sqlite``).
    hatvp_lobbying_db_file: str | None = Field(default=None, alias="HATVP_LOBBYING_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    hatvp_lobbying_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "hatvp-lobbying-index/hatvp_lobbying.sqlite.gz"
        ),
        alias="HATVP_LOBBYING_DB_URL",
    )

    # --- Registro Único de Audiencias de Gestión de Intereses (Argentina) ---
    # No API key: the Ministerio del Interior's yearly CSVs (CC BY 4.0) are
    # built into a SQLite index by scripts/build_audiencias_argentina_index.py
    # — monthly on GitHub Actions (refresh-audiencias-argentina-index.yml) —
    # and shipped as the ``audiencias-argentina-index`` release asset. Unset:
    # the data-root default (``audiencias_argentina.sqlite``).
    audiencias_argentina_db_file: str | None = Field(
        default=None, alias="AUDIENCIAS_ARGENTINA_DB_FILE"
    )
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    audiencias_argentina_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "audiencias-argentina-index/audiencias_argentina.sqlite.gz"
        ),
        alias="AUDIENCIAS_ARGENTINA_DB_URL",
    )

    # --- Slovenian Business Register (AJPES PRS; podatki.gov.si open data) ---
    # No API key. podatki.gov.si answers 407 to every non-browser client, so
    # the CSV is saved from a browser and built by
    # scripts/refresh_si_prs_index.sh (by hand, monthly) into the
    # ``si-prs-index`` release asset. Unset: the data-root default
    # (``si_prs.sqlite``).
    si_prs_db_file: str | None = Field(default=None, alias="SI_PRS_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    si_prs_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "si-prs-index/si_prs.sqlite.gz"
        ),
        alias="SI_PRS_DB_URL",
    )

    # --- National Tax Agency Corporate Number (Japan; 法人番号公表サイト) ---
    # The nationwide file needs no key; .github/workflows/refresh-nta-japan-index.yml
    # builds it monthly into the ``nta-japan-index`` release asset (~1.2 GB
    # unpacked: production keeps it on the persistent disk, render.yaml).
    # Unset: the data-root default (``nta_japan.sqlite``).
    nta_japan_db_file: str | None = Field(default=None, alias="NTA_JAPAN_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    nta_japan_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "nta-japan-index/nta_japan.sqlite.gz"
        ),
        alias="NTA_JAPAN_DB_URL",
    )
    # The Web-API application ID (アプリケーションID), issued by the NTA on
    # application. Optional: with it, a number the index lacks is read live.
    # The field name ends in "key" so secret_scrub redacts it.
    nta_japan_api_key: str | None = Field(default=None, alias="NTA_JAPAN_APP_ID")
    # Web-API calls a process may send in a UTC day (the lookup's fallback
    # and the History tab together). The terms forbid bulk volume; the
    # counter restarts on deploy, so this is a soft cap with headroom.
    nta_japan_daily_budget: int = Field(default=5000, alias="NTA_JAPAN_DAILY_BUDGET")

    # --- Israel Corporations Authority (data.gov.il open data) ---
    # No API key. The registers of companies and partnerships are harvested
    # daily from data.gov.il's CKAN datastore by
    # scripts/build_ica_israel_index.py on GitHub Actions
    # (.github/workflows/refresh-ica-israel-index.yml; the CSV download is
    # refused to datacentres, the datastore API is not) and shipped as the
    # ``ica-israel-index`` release asset. Unset: the data-root default
    # (``ica_israel.sqlite``).
    ica_israel_db_file: str | None = Field(default=None, alias="ICA_ISRAEL_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    ica_israel_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ica-israel-index/ica_israel.sqlite.gz"
        ),
        alias="ICA_ISRAEL_DB_URL",
    )
    # How often the asset check re-runs in-process, so the daily index (and
    # its change log) lands without a restart — the watchlist's register tier
    # needs the server to hold the day it re-runs for. Hourly; 0 disables.
    ica_israel_refresh_interval_s: float = Field(
        default=3600.0, alias="ICA_ISRAEL_REFRESH_INTERVAL_S"
    )
    # The rolling fourteen-day diff the refresh workflow publishes beside the
    # index (scripts/diff_ica_israel_index.py), read by the watchlist worker.
    ica_israel_delta_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ica-israel-index/ica-israel-delta.json"
        ),
        alias="ICA_ISRAEL_DELTA_URL",
    )

    # --- ESTMA payments to governments (Statistics Canada Open Licence) ---
    # No API key: Statistics Canada republishes every ESTMA report weekly as
    # one SDMX-CSV, built into a SQLite index by scripts/build_estma_index.py
    # on GitHub Actions (.github/workflows/refresh-estma-index.yml) and shipped
    # as the ``estma-index`` release asset (~5 MB, ~1.2 MB gzipped). The LEI
    # join is the committed, hand-reviewed crosswalk
    # ``opencheck/data/estma_lei_crosswalk.csv``. Unset: the data-root default
    # (``estma.sqlite``).
    estma_db_file: str | None = Field(default=None, alias="ESTMA_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    estma_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "estma-index/estma.sqlite.gz"
        ),
        alias="ESTMA_DB_URL",
    )

    # --- Argentina: Registro Nacional de Sociedades + IGJ (datos.jus.gob.ar) ---
    # No API key. Both datasets (CC BY 4.0) are downloaded from the Ministry
    # of Justice's CKAN portal and built into a SQLite index by
    # scripts/build_ar_sociedades_index.py on GitHub Actions
    # (.github/workflows/refresh-ar-sociedades-index.yml), shipped as the
    # ``ar-sociedades-index`` release asset. Unset: the data-root default
    # (``ar_sociedades.sqlite``).
    ar_sociedades_db_file: str | None = Field(default=None, alias="AR_SOCIEDADES_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    ar_sociedades_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ar-sociedades-index/ar_sociedades.sqlite.gz"
        ),
        alias="AR_SOCIEDADES_DB_URL",
    )

    # --- Peru: OECE Registro Nacional de Proveedores (conformación jurídica) ---
    # No API key. OECE's monthly open-data file (ODC-By) is built into a
    # SQLite index by scripts/build_oece_rnp_index.py on GitHub Actions
    # (.github/workflows/refresh-oece-rnp-index.yml), shipped as the
    # ``oece-rnp-index`` release asset. Unset: the data-root default
    # (``oece_rnp.sqlite``).
    oece_rnp_db_file: str | None = Field(default=None, alias="OECE_RNP_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    oece_rnp_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "oece-rnp-index/oece_rnp.sqlite.gz"
        ),
        alias="OECE_RNP_DB_URL",
    )

    # --- Chile: SII company lists + Registro de Empresas y Sociedades ---
    # No API key. The SII's names list and company composition and the RES
    # constitutions are built into a SQLite index by
    # scripts/build_sii_chile_index.py on GitHub Actions
    # (.github/workflows/refresh-sii-chile-index.yml), shipped as the
    # ``sii-chile-index`` release asset. Unset: the data-root default
    # (``sii_chile.sqlite``).
    sii_chile_db_file: str | None = Field(default=None, alias="SII_CHILE_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    sii_chile_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "sii-chile-index/sii_chile.sqlite.gz"
        ),
        alias="SII_CHILE_DB_URL",
    )

    # --- Florida Division of Corporations (Sunbiz; Florida public records) ---
    # No API key: the Division's quarterly bulk files (SFTP, published public
    # credentials), built into a SQLite index by
    # scripts/build_sunbiz_florida_index.py — every active record plus every
    # record a GLEIF LEI names (~3.8M, ~1.2 GB) — and shipped as the
    # ``sunbiz-florida-index`` release asset. On Render it lives on the
    # persistent disk (render.yaml). Unset: the data-root default.
    sunbiz_florida_db_file: str | None = Field(default=None, alias="SUNBIZ_FLORIDA_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / JAR rule. ~350 MB gzipped. Empty string disables it.
    sunbiz_florida_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "sunbiz-florida-index/sunbiz_florida.sqlite.gz"
        ),
        alias="SUNBIZ_FLORIDA_DB_URL",
    )

    # --- Ukraine ЄДР (data.gov.ua open data, CC BY 4.0) ---
    # No API key, and no government API of any kind — the weekly XML bulk
    # export is the only official channel. A SQLite index of it, built
    # off-datacentre by scripts/refresh_edr_ukraine_index.sh (data.gov.ua
    # refuses the download from every datacentre address) and shipped as the
    # ``edr-ukraine-index`` release asset. Unset: the data-root default
    # (``edr_ukraine.sqlite``).
    # Source: https://data.gov.ua/dataset/a1799820-195b-4982-8141-6e84f58103e7
    edr_ukraine_db_file: str | None = Field(default=None, alias="EDR_UKRAINE_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / JAR rule — onto the persistent disk, so a cold start pays
    # nothing for it. ~1 GB on disk, ~250 MB gzipped. Empty string disables
    # the download.
    edr_ukraine_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "edr-ukraine-index/edr_ukraine.sqlite.gz"
        ),
        alias="EDR_UKRAINE_DB_URL",
    )

    # --- Bulgaria Commercial Register (data.egov.bg open data, CC0) ---
    # One XML file a day since 1 Jan 2021; data.egov.bg refuses every address
    # outside Bulgaria, so the index is built on a Bulgarian connection by
    # scripts/refresh_bg_tr_index.sh and shipped as the ``bg-tr-index``
    # release asset. Unset: the data-root default (``bg_tr.sqlite``).
    bg_tr_db_file: str | None = Field(default=None, alias="BG_TR_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    bg_tr_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "bg-tr-index/bg_tr.sqlite.gz"
        ),
        alias="BG_TR_DB_URL",
    )

    # --- Moldova ASP State Register of Legal Entities (dataset.gov.md) ---
    # No API and no key. A weekly full XLSX snapshot, indexed into SQLite by
    # the adapter itself: on a live deployment it downloads the newest export
    # at startup and whenever the snapshot it holds is more than a week old
    # (dataset.gov.md does not block datacentre networks). Unset = a file in
    # the system temp directory. Build one by hand with:
    #   python3 scripts/build_asp_moldova_index.py --out asp_moldova.sqlite
    asp_moldova_db_file: str | None = Field(default=None, alias="ASP_MOLDOVA_DB_FILE")
    # ``false`` never downloads: the file at ASP_MOLDOVA_DB_FILE is used as
    # found. Downloads also need OPENCHECK_ALLOW_LIVE.
    asp_moldova_sync: bool = Field(default=True, alias="ASP_MOLDOVA_SYNC")
    # The fallback when dataset.gov.md does not answer (the portal has served
    # its own 404 on every path since late September 2026): the last index
    # refresh-asp-moldova-index.yml published, or one built by hand from an
    # export somebody held. Read only after the portal failed, and only when
    # it is newer than the index already on disk. Empty string disables it.
    asp_moldova_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "asp-moldova-index/asp_moldova.sqlite.gz"
        ),
        alias="ASP_MOLDOVA_DB_URL",
    )

    # --- Serbia APR company register (openapi.apr.gov.rs, SODL 1.0) ---
    # No key and no per-company API: one monthly JSON of the whole register
    # (~58 MB), indexed into SQLite by the adapter itself. On a live
    # deployment it downloads the register at startup and checks for a newer
    # cut once the one it holds is a month old (APR does not block datacentre
    # networks). Unset = a file in the system temp directory. Build one by
    # hand with:
    #   python3 scripts/build_apr_serbia_index.py --out apr_serbia.sqlite
    apr_serbia_db_file: str | None = Field(default=None, alias="APR_SERBIA_DB_FILE")
    # ``false`` never downloads: the file at APR_SERBIA_DB_FILE is used as
    # found. Downloads also need OPENCHECK_ALLOW_LIVE.
    apr_serbia_sync: bool = Field(default=True, alias="APR_SERBIA_SYNC")

    # --- Romania ONRC (data.gov.ro open data, CC BY 4.0) ---
    # No API key and no free ONRC API at all. Pre-built SQLite index over the
    # monthly bulk dump; build with:
    #   python3 scripts/build_onrc_romania_index.py --out onrc_romania.sqlite
    # Source: https://data.gov.ro/dataset?organization=onrc
    #
    # This is not only an enrichment. ANAF — the live Romanian channel — is
    # keyed on the fiscal code (CUI), and about half of Romanian LEI records
    # carry a trade-register number instead. Without this index those lookups
    # cannot reach ANAF at all: 47.8% of RO LEI holders resolve without it,
    # 98.1% with it (measured on 1,800 live records, 2026-09-14).
    onrc_romania_db_file: str | None = Field(default=None, alias="ONRC_ROMANIA_DB_FILE")
    # Release asset the index is downloaded from at boot when absent, and
    # replaced from when the asset is not the one on disk — the MEIP / PSC
    # graph rule. Empty string disables the download and leaves the file
    # entirely to whatever ``ONRC_ROMANIA_DB_FILE`` points at.
    #
    # Shipping the artifact rather than building it on the host is not a
    # preference: data.gov.ro silently drops connections from datacentre
    # ranges (Render and GitHub Actions both time out at TCP connect, on both
    # 443 and 80, after DNS resolves; a consumer connection is fine), so the
    # index is built off-datacentre and uploaded. At 4.3 MB — 1.3 MB gzipped,
    # because the index is scoped to the Romanian LEI population rather than
    # the whole 2.86M-company register — that costs a second or two at boot.
    onrc_romania_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "onrc-romania-index/onrc_romania_scoped.sqlite.gz"
        ),
        alias="ONRC_ROMANIA_DB_URL",
    )
    # --- Lithuania JAR (Register of Legal Entities, CC BY 4.0) — Phase 325 ---
    # The index packed by scripts/build_jar_lithuania_index.py from the
    # register's daily open-data files. They sit behind a Cloudflare challenge
    # every datacentre receives, so the index is built off-datacentre
    # (scripts/refresh_jar_lithuania_index.sh) and shipped in as a release
    # asset. Unset: the data-root default (``jar_lithuania.sqlite``).
    jar_lithuania_db_file: str | None = Field(default=None, alias="JAR_LITHUANIA_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / ChileCompra rule. ~58 MB on disk, ~17.6 MB gzipped. Empty
    # string disables the download.
    jar_lithuania_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "jar-lithuania-index/jar_lithuania.sqlite.gz"
        ),
        alias="JAR_LITHUANIA_DB_URL",
    )
    # --- South Korea Open DART (FSS disclosure filings) — the Open DART ticket ---
    # The personal Open DART key (opendart.fss.or.kr). It travels in the
    # ``crtfc_key`` query parameter, which secret_scrub redacts by name, and
    # must never be shared with a third party (Open DART terms art. 19②).
    opendart_api_key: str | None = Field(default=None, alias="OPENDART_API_KEY")
    # Requests lookups may send per KST day. The FSS caps a key at 20,000; the
    # weekly crosswalk build (same key) uses the rest. Capped at 20,000.
    opendart_daily_budget: int = Field(default=15_000, alias="OPENDART_DAILY_BUDGET")
    # The LEI → corp_code crosswalk built weekly by
    # .github/workflows/refresh-dart-korea-index.yml. Unset: the data-root
    # default (``dart_korea.sqlite``).
    dart_korea_db_file: str | None = Field(default=None, alias="DART_KOREA_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    dart_korea_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "dart-korea-index/dart_korea.sqlite.gz"
        ),
        alias="DART_KOREA_DB_URL",
    )
    # --- France Sirene (INSEE) + RNA (associations) — the France Sirene + RNA ticket ---
    # The API Sirene 3.11 key from portail-api.insee.fr. It travels in the
    # ``X-INSEE-Api-Key-Integration`` header (never the URL); 30 requests a
    # minute per key, which the host throttle keeps to.
    insee_sirene_api_key: str | None = Field(default=None, alias="INSEE_SIRENE_API_KEY")
    # The Répertoire national des associations index built monthly from the
    # Ministry of the Interior's waldec file by
    # .github/workflows/refresh-rna-index.yml. Unset: the data-root default
    # (``rna.sqlite``).
    rna_db_file: str | None = Field(default=None, alias="RNA_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    rna_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "rna-index/rna.sqlite.gz"
        ),
        alias="RNA_DB_URL",
    )
    # --- ChileCompra (Mercado Público procurement, CC0) — Phase 280 ---
    # The supplier index built monthly from ChileCompra's open-data files by
    # .github/workflows/refresh-chilecompra-index.yml. Unset: the data-root
    # default (``chilecompra.sqlite``).
    chilecompra_db_file: str | None = Field(default=None, alias="CHILECOMPRA_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed — the ONRC / MEIP rule. Built off-host rather than on Render:
    # a year of files is ~10 GB of CSV and fifteen-plus minutes of CPU, while
    # the index is ~29 MB (~10.5 MB gzipped). Empty string disables the download.
    chilecompra_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "chilecompra-index/chilecompra.sqlite.gz"
        ),
        alias="CHILECOMPRA_DB_URL",
    )
    # --- Find a Tender (UK procurement notices, OGL v3) ---
    # The supplier index built weekly from the OCP Data Registry's copy of
    # Find a Tender's OCDS feed by .github/workflows/refresh-find-tender-index.yml.
    # Unset: the data-root default (``find_tender_uk.sqlite``).
    find_tender_db_file: str | None = Field(default=None, alias="FIND_TENDER_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the ChileCompra rule): the input is a 227 MB file, the index
    # ~20 MB (~4 MB gzipped). Empty string disables the download.
    find_tender_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "find-tender-index/find_tender_uk.sqlite.gz"
        ),
        alias="FIND_TENDER_DB_URL",
    )

    # --- AusTender (Australian federal contracts, CC BY 3.0 AU) ---
    # The supplier index built monthly from the OCP Data Registry's copy of
    # AusTender's OCDS data by .github/workflows/refresh-austender-index.yml.
    # Unset: the data-root default (``austender.sqlite``).
    austender_db_file: str | None = Field(default=None, alias="AUSTENDER_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the ChileCompra rule). Empty string disables the download.
    austender_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "austender-index/austender.sqlite.gz"
        ),
        alias="AUSTENDER_DB_URL",
    )

    # --- Compras.gov.br (Brazilian public procurement, CC BY 4.0) ---
    # The supplier index built weekly from the OCP Data Registry's copy of
    # Compras.gov.br's OCDS data (publication 157) by
    # .github/workflows/refresh-compras-gov-br-index.yml. Unset: the
    # data-root default (``compras_gov_br.sqlite``).
    compras_gov_br_db_file: str | None = Field(default=None, alias="COMPRAS_GOV_BR_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the ChileCompra rule). Empty string disables the download.
    compras_gov_br_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "compras-gov-br-index/compras_gov_br.sqlite.gz"
        ),
        alias="COMPRAS_GOV_BR_DB_URL",
    )

    # --- CAIS EOP (Bulgarian public contracts, CC0 1.0) ---
    # The supplier index built weekly from the Public Procurement Agency's
    # open data (JSON since 2020, OCDS since 2026) by
    # .github/workflows/refresh-bg-ppa-index.yml. Unset: the data-root
    # default (``bg_ppa.sqlite``).
    bg_ppa_db_file: str | None = Field(default=None, alias="BG_PPA_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the ChileCompra rule). Empty string disables the download.
    bg_ppa_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "bg-ppa-index/bg_ppa.sqlite.gz"
        ),
        alias="BG_PPA_DB_URL",
    )

    # --- SEAO (Québec public contracts, CC BY 4.0) ---
    # The supplier index built monthly from the OCP Data Registry's copy of
    # the SEAO open data (publication 79) by
    # .github/workflows/refresh-seao-quebec-index.yml. Unset: the data-root
    # default (``seao_quebec.sqlite``).
    seao_quebec_db_file: str | None = Field(default=None, alias="SEAO_QUEBEC_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the ChileCompra rule). Empty string disables the download.
    seao_quebec_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "seao-quebec-index/seao_quebec.sqlite.gz"
        ),
        alias="SEAO_QUEBEC_DB_URL",
    )

    # --- Grants and Contributions (Canada, Open Government Licence - Canada) ---
    # The recipient index built monthly from open.canada.ca's proactive
    # disclosure file and the corporations_canada index by
    # .github/workflows/refresh-grants-canada-index.yml. Unset: the data-root
    # default (``grants_canada.sqlite``).
    grants_canada_db_file: str | None = Field(default=None, alias="GRANTS_CANADA_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed. Empty string disables the download.
    grants_canada_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "grants-canada-index/grants_canada.sqlite.gz"
        ),
        alias="GRANTS_CANADA_DB_URL",
    )

    # --- Live companies per registered address (the shared-address ticket) ---
    # Built monthly from bulk register files by
    # .github/workflows/refresh-address-counts.yml. Unset: the data-root
    # default (``address_counts.sqlite``).
    address_counts_db_file: str | None = Field(default=None, alias="ADDRESS_COUNTS_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed.
    # Empty string disables the download.
    address_counts_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "address-counts-index/address_counts.sqlite.gz"
        ),
        alias="ADDRESS_COUNTS_DB_URL",
    )

    # --- FINTRAC Money Services Business registry (Canada, OGL - Canada) ---
    # The registration index built weekly from FINTRAC's XLSX by
    # .github/workflows/refresh-fintrac-msb-index.yml. Unset: the data-root
    # default (``fintrac_msb.sqlite``).
    fintrac_msb_db_file: str | None = Field(default=None, alias="FINTRAC_MSB_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed. Empty string disables the download.
    fintrac_msb_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "fintrac-msb-index/fintrac_msb.sqlite.gz"
        ),
        alias="FINTRAC_MSB_DB_URL",
    )

    # --- DGCP (Dominican public procurement, ODbL 1.0) ---
    # The supplier index (RPE number, RNC, Registro Mercantil number and the
    # supplier register's classified actions; legal persons only) built weekly
    # by .github/workflows/refresh-dgcp-dominican-index.yml. Unset: the
    # data-root default (``dgcp_dominican.sqlite``).
    dgcp_dominican_db_file: str | None = Field(default=None, alias="DGCP_DOMINICAN_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed. Empty string disables the download.
    dgcp_dominican_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "dgcp-dominican-index/dgcp_dominican.sqlite.gz"
        ),
        alias="DGCP_DOMINICAN_DB_URL",
    )

    # --- MTender (Moldovan public procurement awards, licence not named) ---
    # The supplier index built weekly from the OCP Data Registry's copy of
    # MTender's OCDS data by .github/workflows/refresh-mtender-index.yml.
    # Unset: the data-root default (``mtender_moldova.sqlite``).
    mtender_db_file: str | None = Field(default=None, alias="MTENDER_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the AusTender rule). Empty string disables the download.
    mtender_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "mtender-index/mtender_moldova.sqlite.gz"
        ),
        alias="MTENDER_DB_URL",
    )

    # --- Prozorro (Ukrainian public procurement contracts, CC BY 4.0) ---
    # The supplier index built daily from OpenCheck's own harvest of
    # Prozorro's contracts feed by .github/workflows/refresh-prozorro-index.yml.
    # Unset: the data-root default (``prozorro_ukraine.sqlite``).
    prozorro_db_file: str | None = Field(default=None, alias="PROZORRO_DB_FILE")
    # Release asset downloaded at boot when absent and replaced when it
    # changed (the AusTender rule). Empty string disables the download.
    prozorro_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "prozorro-index/prozorro_ukraine.sqlite.gz"
        ),
        alias="PROZORRO_DB_URL",
    )

    # --- Australian Business Register (ABN Lookup, CC BY 3.0 AU) ---
    # Free GUID from https://abr.business.gov.au/Documentation/WebServiceRegistration
    abn_guid: str | None = Field(default=None, alias="ABN_GUID")

    # --- India MCA Company Master Data (data.gov.in, GODL) ---
    # OGD Platform India API key: register at data.gov.in (JanParichay /
    # MeriPehchaan login), then My Account → Generate API key. Also unlocks
    # every other data.gov.in resource, not just MCA.
    data_gov_in_api_key: str | None = Field(default=None, alias="DATA_GOV_IN_API_KEY")

    # --- Belgian Crossroads Bank for Enterprises (BCE / KBO) ---
    # A monthly index of the KBO Open Data full file, built by
    # scripts/build_bce_belgium_index.py (a GitHub workflow,
    # refresh-bce-belgium-index.yml, with the KBO_OPEN_DATA_USERNAME /
    # KBO_OPEN_DATA_PASSWORD secrets — the portal needs a free account) and
    # shipped as the ``bce-belgium-index`` release asset. Unset: the
    # data-root default (``bce_belgium.sqlite``).
    bce_belgium_db_file: str | None = Field(default=None, alias="BCE_BELGIUM_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / JAR rule. Empty string disables the download.
    bce_belgium_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "bce-belgium-index/bce_belgium.sqlite.gz"
        ),
        alias="BCE_BELGIUM_DB_URL",
    )

    # --- SEC Form 13F institutional shareholders (Phases 333–334) ---
    # The index packed weekly-if-new by scripts/build_form13f_index.py
    # (.github/workflows/refresh-form13f-index.yml) and downloaded at boot when
    # absent or replaced — the ariregister arrangement. Never a source, never
    # BODS, never read by a risk signal: positions investment managers report,
    # not beneficial ownership. Unset: the data-root default (``form13f.sqlite``).
    form13f_db_file: str | None = Field(default=None, alias="OPENCHECK_FORM13F_DB_FILE")
    # ~30 MB on disk, ~11 MB gzipped. Empty string disables the download.
    form13f_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "form13f-index/form13f.sqlite.gz"
        ),
        alias="OPENCHECK_FORM13F_DB_URL",
    )
    # Past this many days after the period the index describes, the section
    # says the data is out of date instead of showing it (Stephen, 14 Oct 2026).
    form13f_max_age_days: int = Field(default=200, alias="OPENCHECK_FORM13F_MAX_AGE_DAYS")

    # --- Estonian e-Business Register (ariregister) — the index, Phase 330 ---
    # The index packed daily by scripts/build_ariregister_index.py from RIK's
    # open-data files (.github/workflows/refresh-ariregister-index.yml) and
    # shipped in as a release asset; the printable page is the fallback for a
    # code the index lacks. Unset: the data-root default (``ariregister.sqlite``).
    ariregister_db_file: str | None = Field(default=None, alias="ARIREGISTER_DB_FILE")
    # Downloaded at boot when absent and replaced when the asset changed —
    # the ONRC / ChileCompra rule. ~195 MB on disk, ~85 MB gzipped. Empty
    # string disables the download.
    ariregister_db_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ariregister-index/ariregister.sqlite.gz"
        ),
        alias="ARIREGISTER_DB_URL",
    )
    # How often the asset check re-runs in-process, so the daily index lands
    # without a restart — and the watchlist's register tier re-runs a watched
    # company against the changed record (default hourly; 0 disables the
    # loop, boot still checks once).
    ariregister_refresh_interval_s: float = Field(
        default=3600.0, alias="ARIREGISTER_REFRESH_INTERVAL_S"
    )
    # The rolling fourteen-day diff the refresh workflow publishes beside the
    # index (scripts/diff_ariregister_index.py), read by the watchlist worker.
    ariregister_delta_url: str = Field(
        default=(
            "https://github.com/StephenAbbott/opencheck/releases/download/"
            "ariregister-index/ariregister-delta.json"
        ),
        alias="ARIREGISTER_DELTA_URL",
    )
    # --- Estonian e-Business Register (ariregister) — RIK's credentialed services ---
    # The lookup reads the open-data index and needs none of these. The SOAP
    # open-data contract (ARIREGISTER_USERNAME / ARIREGISTER_PASSWORD) is read
    # for the history (fetch_timeline_data: the Time Machine and the ended
    # holdings); ARIREGISTER_REST_API_KEY is the same contract partner's key
    # for ar-rest.rik.ee. Both go through sources/ariregister_rest.py, which
    # holds the contract's one-query-at-a-time slot and a daily answer
    # budget shared by the two services. No key = the REST client is off.
    ariregister_username: str | None = Field(default=None, alias="ARIREGISTER_USERNAME")
    ariregister_password: str | None = Field(default=None, alias="ARIREGISTER_PASSWORD")
    ariregister_rest_api_key: str | None = Field(default=None, alias="ARIREGISTER_REST_API_KEY")
    # Requests a process may send to either service on one Estonian day. Under
    # the contract's 50,000 because the count is in memory and restarts at
    # zero on a deploy. Capped at 50,000 whatever is set.
    ariregister_daily_budget: int = Field(default=40_000, alias="ARIREGISTER_DAILY_BUDGET")
    # How long a caller waits for the one-query slot before it is refused
    # (a degradation, never "no record").
    ariregister_queue_wait_s: float = Field(default=20.0, alias="ARIREGISTER_QUEUE_WAIT_S")

    # --- Danish Central Business Register (CVR) via Datafordeler GraphQL ---
    # Datafordeler CVR GraphQL API authentication.
    # Auth: ?apiKey=<key> query parameter — raw key, no encoding.
    # Set up at portal.datafordeler.dk:
    #   1. Create an IT-system.
    #   2. Generate an API key under the IT-system (valid 2 years, renewable).
    #   3. Set CVR_DENMARK_API_KEY to the generated API key.
    # GraphQL endpoint: https://graphql.datafordeler.dk/CVR/v2
    cvr_denmark_api_key: str | None = Field(default=None, alias="CVR_DENMARK_API_KEY")

    # --- Croatian Court Register (Sudski registar) ---
    # OAuth2 Client Credentials Grant against the public sudreg_javni v3 API.
    # Register at https://sudreg-data.gov.hr/ to obtain the credentials.
    # NOTE: both the Client ID and Client Secret end in literal dots ("..") —
    # the trailing dots are an integral part of each value and must be kept.
    # Token endpoint: https://sudreg-data.gov.hr/api/oauth/token
    sudreg_client_id: str | None = Field(default=None, alias="SUDREG_CLIENT_ID")
    sudreg_client_secret: str | None = Field(default=None, alias="SUDREG_CLIENT_SECRET")

    # --- Open Ownership BODS bulk data (GLEIF + UK PSC) ---
    # Pre-extracted Parquet files. Build with: python scripts/setup_bods_data.py
    # S3 source URLs are fetched once and extracted locally.
    # BODS_GLEIF_PARQUET_DIR   — directory containing GLEIF Parquet files
    # BODS_GLEIF_FTS_DB        — path to the FTS5 SQLite index for GLEIF
    # BODS_UK_PSC_PARQUET_DIR  — directory containing UK PSC Parquet files
    # BODS_UK_PSC_FTS_DB       — path to the FTS5 SQLite index for UK PSC
    bods_gleif_parquet_dir: str | None = Field(default=None, alias="BODS_GLEIF_PARQUET_DIR")
    bods_gleif_fts_db: str | None = Field(default=None, alias="BODS_GLEIF_FTS_DB")
    # S3 URL for a bundle zip produced by setup_bods_data.py --create-bundle.
    # On ephemeral-filesystem hosts (Render), the adapter downloads and
    # extracts this bundle at first connection if the local paths don't exist.
    bods_gleif_s3_url: str | None = Field(default=None, alias="BODS_GLEIF_S3_URL")
    # Option B: direct S3 URL for just the fts.db file (no zip, no parquet).
    # Preferred over BODS_GLEIF_S3_URL on Render — avoids the 2 GB /tmp limit
    # because only the FTS db (~500 MB) is downloaded, not the full bundle.
    # Upload with: aws s3 cp data/bods/gleif/fts.db s3://BUCKET/... --acl public-read
    bods_gleif_fts_s3_url: str | None = Field(default=None, alias="BODS_GLEIF_FTS_S3_URL")
    # Base HTTPS URL for the individual Parquet files on S3
    # (e.g. https://opencheck.s3.eu-north-1.amazonaws.com/bods/gleif/parquet).
    # DuckDB queries Parquet directly via HTTPFS — no local Parquet download.
    bods_gleif_parquet_s3_base: str | None = Field(default=None, alias="BODS_GLEIF_PARQUET_S3_BASE")
    bods_uk_psc_parquet_dir: str | None = Field(default=None, alias="BODS_UK_PSC_PARQUET_DIR")
    bods_uk_psc_fts_db: str | None = Field(default=None, alias="BODS_UK_PSC_FTS_DB")
    bods_uk_psc_s3_url: str | None = Field(default=None, alias="BODS_UK_PSC_S3_URL")
    # Option B direct fts.db download for UK PSC.
    bods_uk_psc_fts_s3_url: str | None = Field(default=None, alias="BODS_UK_PSC_FTS_S3_URL")
    # Base HTTPS URL for UK PSC Parquet files on S3.
    bods_uk_psc_parquet_s3_base: str | None = Field(default=None, alias="BODS_UK_PSC_PARQUET_S3_BASE")

    # --- Austrian Firmenbuch (commercial register) HVD API ---
    # Register for a key at: https://justizonline.gv.at/jop/web/iwg/register
    # WSDL: https://justizonline.gv.at/jop/api/at.gv.justiz.fbw/ws/fbw.wsdl
    # License: CC BY 4.0 (High Value Dataset, EU Implementing Regulation 2023/138)
    firmenbuch_api_key: str | None = Field(default=None, alias="FIRMENBUCH_API_KEY")

    # --- Greek General Commercial Registry (ΓΕΜΗ) Open Data API ---
    # Request a key at: https://opendata.businessportal.gr/register/
    # Sent as an ``api_key`` request header. Rate limited to 20 requests per
    # minute — raised from the original 8 on request, 2026-09-03; a further
    # increase can be asked of support@uhc.gr.
    # License: ODC-BY-1.0 (attribution only; commercial reuse permitted).
    gemi_api_key: str | None = Field(default=None, alias="GEMI_API_KEY")

    # --- SEC EDGAR fair-use contact ---
    # SEC EDGAR's automated-access policy requires a contact e-mail in the
    # User-Agent string so they can reach you if your tool misbehaves.
    # Without this, requests from cloud-hosting IPs are likely to be silently
    # blocked with a 403.  Set to any working e-mail address.
    # See: https://www.sec.gov/os/webmaster-faq#developers
    edgar_contact_email: str = Field(
        default="opencheck@example.com", alias="OPENCHECK_EDGAR_CONTACT_EMAIL"
    )

    # --- Optional LLM (narrative summaries) ---
    anthropic_api_key: str | None = Field(default=None, alias="ANTHROPIC_API_KEY")
    # Model used for narrative summaries. Overridable so we can A/B Sonnet vs
    # Opus without a code change.
    narrative_model: str = Field(default="claude-sonnet-5-6", alias="OPENCHECK_NARRATIVE_MODEL")
    # Feature flag for the /narrative endpoint. The feature also requires
    # ``anthropic_api_key``; this flag lets us disable it even when a key is set.
    narrative_enabled: bool = Field(default=True, alias="OPENCHECK_NARRATIVE_ENABLED")

    # --- Jurisdiction risk-rule tuning ---
    # The two ``OPENCHECK_AMLA_*`` names predate Phase 272 and are kept so
    # existing deployments keep working. Since Phase 272 they affect ONLY the
    # ``NON_EU_JURISDICTION`` context note — no risk signal keys on EU/EEA
    # membership any more.
    #
    # Codes added to the built-in EU+EEA set. Comma-separated ISO 3166-1
    # alpha-2 codes — e.g. ``GB,CH,US`` to suppress NON_EU_JURISDICTION
    # for those jurisdictions.
    amla_equivalent_jurisdictions: str = Field(
        default="", alias="OPENCHECK_AMLA_EQUIVALENT_JURISDICTIONS"
    )
    # When set, replaces the entire EU+EEA default. Use sparingly — most
    # users will prefer the additive variable above. Useful only when
    # someone wants strict EU-only (no EEA) or a totally custom set.
    amla_eu_eea_override: str | None = Field(
        default=None, alias="OPENCHECK_AMLA_EU_EEA_OVERRIDE"
    )
    # Which lists make a jurisdiction "high-risk" for the complexity element
    # on COMPLEX_OWNERSHIP_LAYERS (Phase 272): comma-separated ids from
    # ``eu`` (Delegated Reg 2016/1675 as amended), ``fatf_black``,
    # ``fatf_grey``, and the opt-in ``eu_tax`` (Annex I of the EU tax list,
    # Phase 319). Empty means the three AML lists — never ``eu_tax``. The
    # standalone list signals ignore this setting.
    high_risk_jurisdiction_lists: str = Field(
        default="", alias="OPENCHECK_HIGH_RISK_JURISDICTION_LISTS"
    )

@lru_cache
def get_settings() -> Settings:
    """Cached settings accessor."""
    return Settings()
