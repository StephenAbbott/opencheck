"""Per-source health probes — one known-good exercise of every adapter.

This table is the input to the weekly source-health sweep
(``scripts/source_health.py`` + ``.github/workflows/source-health.yml``) and to
the offline coverage guard in ``tests/test_source_probes.py``.

Why this exists, and why it asserts what it asserts
---------------------------------------------------

The obvious version of a source-health check asks "did the adapter return
anything?". That check would have gone green every week on the bug that
prompted this module. ``AriregisterAdapter`` was working — it reached
``ariregister.rik.ee``, parsed the response and returned real officers and
beneficial owners. What was wrong was the **provenance**: the adapter builds
its own ``httpx.AsyncClient`` (it needs a bare HTML ``Accept`` header and a
longer timeout), bypassing ``http.build_client()`` and with it the implicit
``provenance.record_live()``. With no observation recorded,
``provenance.resolve()`` falls back to ``stub`` and the UI stamped
"Placeholder data" on genuinely live results (fixed in PR #153).

OpenCheck's output is a claim about provenance as much as about content, so a
source can be entirely functional and still produce misleading output. Every
probe therefore runs inside a ``provenance.recording()`` scope and asserts the
**resolved liveness**, alongside reachability and non-emptiness.

Choosing probe subjects
-----------------------

Most adapters are not name-searchable: they are entered via an identifier
derived from the GLEIF anchor record (``ee_registry_code``, ``cz_ico``,
``dk_cvr`` …), so a probe is a known-good **identifier**, not a query. Pick
large, old, boring subjects — state-owned utilities and listed incumbents — so
a fixture does not rot because a company was struck off.

``known_gap``
-------------

For an adapter whose provenance or coverage is knowingly wrong and not yet
fixed, ``known_gap`` lets the probe assert today's behaviour while the report
prints the defect, so it stays visible instead of being asserted away. It is
report-only — it never changes a status, so a source carrying one still goes
amber every week. The two gaps this table originally recorded — ``eiti_soe``
over-claiming ``live`` for an index-derived answer, and ``bce_belgium``
recording nothing at all — were both closed in Phase 121. Closing a gap means
fixing the adapter and tightening ``expect_liveness`` in the same commit.

The two live gaps are ``eiti`` and ``eiti_soe``, and neither is a defect in
our code: EITI's Cloudflare zone returns HTTP 403 to the GitHub Actions runner
the sweep runs on. That is the same class as the wording the field was
designed around — a limit on *where the check runs* rather than on the source
— and it is written down here precisely because the alternative, widening the
probe until it goes green, is the silent-green failure Phase 121 exists to
prevent. Remove both the day EITI allowlists us, and not before.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from .base import SearchKind

Tier = Literal["live", "curated", "snapshot", "index", "inactive"]

#: Liveness values that mean "a network round-trip actually happened".
LIVE = frozenset({"live"})
#: A cache hit means the upstream was *not* contacted, so a live-tier probe
#: served from cache is reported as degraded rather than ok — see the sweep.
LIVE_OR_CACHED = frozenset({"live", "cached"})


@dataclass(frozen=True)
class SourceProbe:
    """A minimal, known-good exercise of one adapter.

    ``method``/``args`` name the adapter coroutine to call. Most sources use
    the plain ``fetch(hit_id)`` entry point; identifier-bridged sources
    (ClimateTRACE, EITI, TED, Wikirate, OpenAleph, the curated BO sets) expose
    a purpose-built ``fetch_by_*`` that the lookup pipeline uses instead, and
    the probe should exercise the path production actually takes.
    """

    tier: Tier
    subject: str
    """Human label for the probe subject, e.g. 'Equinor ASA'. Report only."""

    method: str = "fetch"
    args: tuple[Any, ...] = ()
    kwargs: Mapping[str, Any] = field(default_factory=dict)
    """Keyword arguments for the call.

    A few adapters need one. ``jar_lithuania.fetch`` is the instructive
    case: JAR CAPTCHA-gates direct code lookups, so the adapter searches by
    name and matches on the code — without ``legal_name`` it returns a stub
    without touching the network, and the probe would test nothing.
    """

    expect_liveness: frozenset[str] = LIVE
    expect_fields: tuple[str, ...] = ()
    """Top-level keys of the returned mapping that must be present and truthy.

    Deliberately sparse: populated only where the shape has been verified
    against a real response. The sweep records the observed top-level keys for
    every source in its JSON artifact, which is how the rest get filled in.

    Choose fields **only the source itself can supply**. Several adapters echo
    the GLEIF ``legal_name`` into their bundle as a display fallback, so
    asserting it proves nothing about the register — that is precisely the
    Lithuania failure mode, where a 403 yields a bundle carrying the GLEIF name
    and null register fields that reads as a successful lookup from outside.
    """

    allow_empty: bool = False
    """Whether an empty answer is a legitimate result for this subject.

    True for screening and procurement sources, where "nothing on file" is a
    real answer: OpenAleph finding no documents, TED finding no award notices,
    RPVS finding that an IČO is not a public-sector partner. For a register
    lookup of a company that exists, an empty answer is a failure.
    """

    requires_env: tuple[str, ...] = ()
    """Settings aliases that must be set for live mode. Missing → skipped."""

    requires_env_files: tuple[str, ...] = ()
    """Settings that name a FILE, which must exist for the source to answer.

    A configured path is not a working source. `BCE_BELGIUM_DB_FILE` pointing
    at a SQLite build that was never made is the case that taught this: the
    setting is present, so the credential check passed, the adapter fell back
    to a stub, and the probe reported a provenance failure — technically true,
    and completely misleading about the cause. Missing file is a skip with the
    path named, not a failure.
    """

    requires_files: tuple[str, ...] = ()
    """Data-root-relative paths the adapter needs. Missing → skipped.

    ``data/gem/`` is gitignored, so ClimateTRACE's ownership artifacts are
    absent from a fresh CI checkout — that is a skip, not a failure.

    Since Phase 230 the sweep's workflow warms the two index-tier stores
    (``onrc_romania.sqlite``, ``meip.sqlite``) from their release assets before
    running, using the adapters' own ``db_path()`` — which is what these paths
    resolve to, so the two mechanisms cannot disagree. The declaration stays as
    the **fallback**: a failed download skips the probe exactly as before,
    rather than reporting a red source because a CDN blipped. The report then
    names the assertion the skip left unevaluated, which is the part that was
    missing while both of these skipped every week.
    """

    timeout_s: float | None = None
    """Per-probe time budget, when the sweep's default (``--timeout``, 60 s)
    is too short for how this source is paced.

    KvK is the case: its open data allows one request a minute per IP, and a
    GitHub runner's IP is shared, so the minute may already be spent when the
    probe starts. The sweep raises ``OPENCHECK_KVK_THROTTLE_MAX_WAIT_S`` so the
    request queues through the window instead of degrading; this budget has to
    outlast that wait or ``asyncio.wait_for`` cuts it off first. Never lower
    than the sweep default — the larger of the two applies.
    """

    snapshot_max_age_days: int | None = None
    """Report `degraded: refresh due` once the snapshot is older than this.

    Snapshot and curated sources don't fail with a 500 — they age out in
    silence, which is how a committed index quietly stops reflecting the
    register. The check uses the retrieval time the adapter records (the
    index's own ``built`` / ``harvested`` / ``source_snapshot`` date, never a
    file mtime), so it asks "how old is this data?" rather than "when did git
    write this file?".

    Deliberately generous: a prompt to re-run the builder, not an SLA.
    """

    freshness_url: str | None = None
    """Optional upstream bulk file to HEAD for a `Last-Modified` newer than
    ours. Only meaningful where the source publishes a stable file URL; the
    committed EITI and CAC indexes are built from portals and APIs, so they
    rely on the age check above instead."""

    anchor_lei: str | None = None
    """GLEIF anchor for this subject, for the dispatch-drift check.

    If GLEIF renames a registration-authority code or a registrar changes its
    number formatting, the adapter stops being dispatched at all while testing
    perfectly green on its own. Consumed by the Phase C check.
    """

    deepen_id: str | None = None
    """The hit id ``/deepen`` takes for this subject, for the BODS quality sweep.

    Set it when ``method`` is a ``fetch_by_*`` with several arguments, which
    ``/deepen`` cannot send: the sweep would otherwise skip the source and read
    clean without having seen a statement of it (ten procurement sources, EITI
    and the grants file, found 22 Dec 2026). The source-health sweep does not use it; it calls ``method``
    with ``args``. Usually the register number in ``args``, but not always:
    AusTender's ``fetch`` takes the ABN, never the ACN GLEIF files.
    """

    bods_mapper: str | None = None
    """Function name in ``opencheck.bods.mapper``, for the statement-count diff."""

    known_gap: str = ""
    """Known provenance/coverage defect this probe documents but tolerates."""

    notes: str = ""


def _p(**kwargs: Any) -> SourceProbe:
    return SourceProbe(**kwargs)


#: One entry per id in ``sources.REGISTRY``. Parity is enforced by
#: ``tests/test_source_probes.py`` so a new adapter cannot ship untested.
PROBES: dict[str, SourceProbe] = {
    # --- live national registers, entered by identifier -------------------
    "abr_australia": _p(
        tier="live",
        subject="Commonwealth Bank of Australia (ACN)",
        args=("123123124",),
        requires_env=("ABN_GUID",),
        anchor_lei="MSFSBD3QN1GSN7Q6C537",
        bods_mapper="map_abr_australia",
        notes=(
            "Phase 163: probed by ACN, not ABN, because that is how the pipeline reaches it — CBA's own "
            "GLEIF record is registered at ASIC (RA000014) as '123 123 124', and the adapter routes a "
            "9-digit identifier to AcnDetails. The earlier note that only aircraft-leasing SPVs matched "
            "was wrong: a fulltext search surfaces the SPVs first, the bank's record is MSFSBD3QN1GSN7Q6C537."
        ),
    ),
    "ares": _p(
        tier="live",
        subject="ČEZ Energy, a. s.",
        args=("29700949",),
        expect_fields=("name", "entity", "directors"),
        anchor_lei="315700JE48EH8QJ95N70",
        bods_mapper="map_ares",
    ),
    "ariregister": _p(
        tier="index",
        subject="Eesti Energia AS",
        args=("10421629",),
        anchor_lei="5493005044RTLQ5RZU70",
        expect_fields=("name", "status", "officers", "beneficial_owners"),
        # Two tiers, one source (Phase 330): the daily index answers as a
        # snapshot when warm_bulk_stores.py has downloaded it; without it the
        # printable page answers live, as before. Either is the adapter
        # working — no requires_files, so neither path is a skip.
        expect_liveness=frozenset({"snapshot", "live"}),
        # Rebuilt daily by refresh-ariregister-index.yml; ten days means the
        # workflow has failed for a week, not that RIK stopped publishing.
        snapshot_max_age_days=10,
        bods_mapper="map_ariregister",
        notes=(
            "The regression fence for PR #153: on the page path this adapter "
            "bypasses build_client() and records provenance explicitly, so a "
            "refactor that drops the record_live() call turns this probe red. "
            "On the index path declare_snapshot() plays the same part."
        ),
    ),
    "bolagsverket": _p(
        tier="index",
        subject="Telefonaktiebolaget LM Ericsson",
        args=("5560160680",),
        anchor_lei="549300W9JLPW15XIFM52",
        expect_fields=("company",),
        # SKIP without an index, never allow_empty: the API behind it refuses
        # the runner's address. warm_bulk_stores.py downloads the asset first.
        requires_files=("bolagsverket.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The register replaces the file every Monday and
        # refresh_bolagsverket_index.sh is run by hand; three weeks means a
        # missed rebuild or two, not a broken source.
        snapshot_max_age_days=21,
        bods_mapper="map_bolagsverket",
        notes=(
            "An index of the open bulk file, built on a home connection "
            "because Bolagsverket's firewall refuses cloud addresses with "
            "HTTP 200 and an HTML page (24 Dec 2026). A refresh-due amber "
            "means refresh_bolagsverket_index.sh has not been run."
        ),
    ),
    "brreg": _p(
        tier="live",
        subject="Equinor ASA",
        args=("923609016",),
        anchor_lei="OW6OFBNCKXC4US5C7523",
        expect_fields=("entity", "roles"),
        bods_mapper="map_brreg",
    ),
    "cnpj_brazil": _p(
        tier="live",
        subject="Petróleo Brasileiro S.A. (Petrobras)",
        args=("33000167000101",),
        anchor_lei="5493000J801JZRCMFE49",
        expect_fields=("company", "partners"),
        bods_mapper="map_cnpj_brazil",
    ),
    "companies_house": _p(
        tier="live",
        subject="BP P.L.C.",
        args=("00102498",),
        requires_env=("COMPANIES_HOUSE_API_KEY",),
        anchor_lei="213800LH1BZH3DI6G760",
        bods_mapper="map_companies_house",
    ),
    "corporations_canada": _p(
        tier="index",
        subject="Canadian National Railway Company",
        # The register's spelling, which is what the GLEIF anchor derives:
        # normalise_corp_id drops leading zeros since the Canada index ticket
        # (9 Nov 2026), and the dispatch-drift check compares the two
        # strings — "0105333" here failed the 9 Nov sweep as drift.
        args=("105333",),
        anchor_lei="3SU7BEP7TH9YEQOZCS77",
        expect_fields=("corp_id", "corporation"),
        # Two tiers, one source (the Canada index ticket, 9 Nov 2026): the
        # daily open-data index answers as a snapshot when
        # warm_bulk_stores.py has downloaded it; without it the record comes
        # from the ISED API live — through the keyless legacy endpoint when
        # CORPORATIONS_CANADA_API_KEY is not set, so no requires_env.
        expect_liveness=frozenset({"snapshot", "live"}),
        # Rebuilt daily by refresh-corporations-canada-index.yml; ten days
        # means the workflow has failed for a week.
        snapshot_max_age_days=10,
        bods_mapper="map_corporations_canada",
    ),
    "acra_singapore": _p(
        tier="live",
        subject="DBS Bank Ltd.",
        args=("196800306E",),
        kwargs={"legal_name": "DBS BANK LTD."},
        expect_fields=("entity", "detail"),
        anchor_lei="ATUEL7OJR5057F2PV266",
        bods_mapper="map_acra_singapore",
        notes=(
            "UEN exactly as GLEIF files it under RA000523. Expects BOTH rows: the "
            "collection-1 'entity' and the collection-2 'detail' from the 'D' file, "
            "so a change in how data.gov.sg names its per-letter datasets shows up "
            "here rather than as quietly thinner records. Works without "
            "DATA_GOV_SG_API_KEY (4 requests per 10 s); a 429 means the runner's IP "
            "shares that keyless budget, not that the data moved."
        ),
    ),
    "dlcp_dc": _p(
        tier="live",
        subject="American Chemical Society (Washington, DC)",
        args=("000347",),
        kwargs={"legal_name": "AMERICAN CHEMICAL SOCIETY"},
        expect_fields=("company", "owners"),
        anchor_lei="8FL3W96L346X3ZZXY355",
        bods_mapper="map_dlcp_dc",
        notes=(
            "A bare six-digit file number, exactly as GLEIF files it under "
            "RA000601, on a company that files a long owner list (16 rows on "
            "2026-09-18). ``expect_fields`` asserts BOTH ``company`` and "
            "``owners``: without the second, DLCP dropping Table 2 or renaming "
            "INITIALFILENUMBER would show up as a quietly thinner record "
            "rather than a failure. Keyless, no documented rate limit; the "
            "FeatureServer answers a file-number query in about 0.35 s. An "
            "ArcGIS error arrives inside an HTTP 200 body, which the adapter "
            "reads as a degradation — a green probe here means the query was "
            "actually accepted."
        ),
    ),
    "ny_dos": _p(
        tier="live",
        subject="Corning Incorporated (New York)",
        args=("49779",),
        kwargs={"legal_name": "CORNING INCORPORATED"},
        expect_fields=("filings", "status_history", "name_history", "addresses"),
        anchor_lei="549300X2937PB0CJ7I56",
        bods_mapper="map_ny_dos",
        notes=(
            "The bare DOS ID exactly as GLEIF files it under RA000628, on a 1936 "
            "consolidation with 91 filings, two names (CORNING GLASS WORKS until "
            "1989) and a chief executive officer on its latest biennial statement "
            "(2026-09-29). ``expect_fields`` asserts all four datasets, so DOS "
            "renaming ``corpid_num`` in one of them, or dropping the Address "
            "dataset, reads as a failure rather than a quietly thinner record. "
            "Keyless; SOCRATA_APP_TOKEN, when set, only lifts the shared per-IP "
            "throttle."
        ),
    ),
    "ct_sots": _p(
        tier="live",
        subject="EURPAC Service Incorporated (Connecticut)",
        args=("0016116",),
        kwargs={"legal_name": "EURPAC SERVICE INCORPORATED"},
        expect_fields=("master", "principals"),
        anchor_lei="984500D8C63E065B8705",
        bods_mapper="map_ct_sots",
        notes=(
            "The seven-digit business ID exactly as GLEIF files it under "
            "RA000600, on a 1961 stock corporation with eleven principals "
            "(directors and officers) on 12 Nov 2026. ``expect_fields`` "
            "asserts the business row and the principals, so the register "
            "renaming ``accountnumber`` or ``business_id`` reads as a failure "
            "rather than a quiet no-record. Keyless; SOCRATA_APP_TOKEN, when "
            "set, only lifts the shared per-IP throttle."
        ),
    ),
    "pa_dos": _p(
        tier="live",
        subject="Comcast Corporation (Pennsylvania)",
        args=("3039985",),
        kwargs={"legal_name": "COMCAST CORPORATION"},
        expect_fields=("rows",),
        anchor_lei="51M0QTTNCGUN7KFCFZ59",
        bods_mapper="map_pa_dos",
        notes=(
            "The bare filing number exactly as GLEIF files it under RA000632; "
            "the dataset pads it to 0003039985. Six rows on 12 Nov 2026 — "
            "governor, president, secretary, director, treasurer. "
            "``expect_fields`` asserts the rows, so the Department renaming "
            "``filing_number`` reads as a failure rather than a quiet "
            "no-record. Keyless; SOCRATA_APP_TOKEN, when set, only lifts the "
            "shared per-IP throttle."
        ),
    ),
    "rues_colombia": _p(
        tier="live",
        subject="Banco de Bogotá (Colombia)",
        args=("860002964-4",),
        kwargs={"legal_name": "BANCO DE BOGOTA"},
        expect_fields=("rows",),
        anchor_lei="549300LYHE7LWSKDZT53",
        bods_mapper="map_rues_colombia",
        notes=(
            "The NIT with its check digit exactly as GLEIF files it under "
            "RA000093 (the RUE), on one ACTIVA matrícula (221830) at the Bogotá "
            "chamber with a legal representative on the row (10 Nov 2026). "
            "``expect_fields`` asserts the rows, so Confecámaras renaming "
            "``nit`` or dropping the legal-person category reads as a failure "
            "rather than a quiet no-record. Keyless; SOCRATA_APP_TOKEN, when "
            "set, only lifts the shared per-IP throttle."
        ),
    ),
    "anaf_romania": _p(
        tier="live",
        subject="Dante International S.A. (eMAG)",
        args=("14399840",),
        kwargs={"legal_name": "DANTE INTERNATIONAL SA"},
        expect_fields=("record",),
        anchor_lei="315700V12MDD9PTKU295",
        bods_mapper="map_anaf_romania",
        notes=(
            "A bare fiscal code, the RA000719 shape and the half of RA000497 "
            "that files a CUI — so this probe needs no ONRC index and tests "
            "the path that works in production today. ``expect_fields`` "
            "asserts ``record``: without it a coverage note or a notFound "
            "would be a quiet miss rather than a degradation, which is the "
            "INPI lesson. Keyless; ANAF's documented ceiling is 100 codes per "
            "request and one request per second, so a 429 here means the "
            "runner is sharing an IP, not that the service moved. A "
            "'Request Rejected' HTML body means the request reached ANAF's "
            "WAF as a GET — the POST path is not challenged."
        ),
    ),
    "apr_serbia": _p(
        tier="snapshot",
        subject="Telekom Srbija a.d. (Serbia)",
        args=("17162543",),
        kwargs={"legal_name": "Preduzeće za telekomunikacije Telekom Srbija akcionarsko društvo, Beograd"},
        expect_fields=("company",),
        expect_liveness=frozenset({"snapshot"}),
        snapshot_max_age_days=70,
        anchor_lei="254900OVY0XI1DFYC092",
        bods_mapper="map_apr_serbia",
        notes=(
            "The index builds itself from openapi.apr.gov.rs: on a cold runner "
            "fetch() waits up to 45 s for the 58 MB download and build (about "
            "15 s and 5 s measured). The download goes through APR's missing "
            "intermediate certificate, pinned in the adapter — a TLS failure "
            "here after 13 Nov 2026 means APR's renewed certificate chains "
            "through a different intermediate, not that the register moved. "
            "APR cuts on the last day of the month and publishes a couple of "
            "weeks later, so a cut is routinely 45 days old; 70 means a missed "
            "month. Since 10 Nov 2026 scripts/warm_bulk_stores.py builds the "
            "index before the sweep (the asp_moldova arrangement): the 9 Nov "
            "amber — stub, 45.2 s, 'still being downloaded and indexed' — was "
            "the 45 s race lost on a GitHub runner while APR served its cut "
            "normally, so an amber of that shape now means the warm step "
            "failed and its log names apr_serbia."
        ),
    ),
    "asp_moldova": _p(
        tier="snapshot",
        subject="Kaufland S.R.L. (Moldova)",
        args=("1016600004811",),
        kwargs={"legal_name": "\"Kaufland\" S.R.L."},
        expect_fields=("company", "officers", "founders"),
        expect_liveness=frozenset({"snapshot"}),
        snapshot_max_age_days=21,
        anchor_lei="529900IQDQ6X3VTMWN63",
        bods_mapper="map_asp_moldova",
        notes=(
            "An SRL, so the probe covers the founders path as well as the "
            "directors: its single founder (KAUFLAND ROMANIA SCS, 100%) and "
            "three administrators. A bank would not — joint-stock companies file "
            "no founders. The index builds itself from dataset.gov.md: on a cold "
            "runner fetch() waits up to 45 s for the download and build (about "
            "5 s and 45 s measured), so a timeout on the first run of a fresh "
            "process means the build outran the sweep's per-source budget, not "
            "that the register moved. The snapshot is weekly; 21 days means two "
            "missed Mondays. "
            "Phase 322: the 12 Oct 2026 fail here — all three fields empty, "
            "every BODS edge gone — was the export's shape, not the register. "
            "ASP began writing the liquidation column on every row, empty for "
            "an active company, and the builder read all 303,482 rows as "
            "liquidated. Read this row with Phase 329 in mind: a collapsed "
            "rebuild is now refused and the previous index keeps answering, so "
            "on a warm instance this failure is amber from the degradation "
            "channel rather than a fail here. The sweep itself starts cold, "
            "with no index to keep and a floor of one company, so it still "
            "reaches the fail — the two readings are different states, not a "
            "disagreement. "
            "The 21 and 28 Sept 2026 ambers (stub liveness, ~45.3 s, 'still "
            "being downloaded and indexed') were that 45 s race lost on a "
            "GitHub runner, not the register: scripts/warm_bulk_stores.py now "
            "builds this index before the sweep, so the probe reads a fresh "
            "snapshot and an amber of that shape means the warm step itself "
            "failed — its log names asp_moldova."
        ),
    ),
    "cr_hongkong": _p(
        tier="live",
        subject="The Hongkong and Shanghai Banking Corporation Limited",
        args=("00173611",),
        kwargs={"legal_name": "HONGKONG AND SHANGHAI BANKING CORPORATION LIMITED -THE-"},
        expect_fields=("company",),
        anchor_lei="2HI3YI5320L3RW6NJ957",
        bods_mapper="map_cr_hongkong",
        notes=(
            "BRN exactly as GLEIF files it under RA000388. The legal name is passed "
            "because fetch() drops a record whose names contradict GLEIF's, so the "
            "probe exercises the name check as the lookup pipeline does. The register "
            "answers a miss with HTTP 400 'No result found.', and refuses an empty "
            "User-Agent with 403 — if this probe starts failing with 403, check the UA "
            "the shared client sends before suspecting the data."
        ),
    ),
    "dart_korea": _p(
        tier="live",
        subject="Samsung Electronics Co., Ltd. (KR-BRN 124-81-00998)",
        args=("1248100998",),
        kwargs={"legal_name": "Samsung Electronics Co., Ltd."},
        expect_fields=("company", "report", "shareholders", "executives"),
        # The crosswalk (LEI → DART corp_code) is a weekly index;
        # warm_bulk_stores.py downloads it first. The filings themselves are
        # read live with the key.
        requires_files=("dart_korea.sqlite",),
        requires_env=("OPENDART_API_KEY",),
        expect_liveness=LIVE_OR_CACHED,
        anchor_lei="9884007ER46L6N7EI764",
        bods_mapper="map_dart_korea",
        notes=(
            "Business registration number exactly as GLEIF files it under "
            "RA000657, without hyphens. Open DART answers every call HTTP 200 "
            "and puts its status in the body: 020 is the key's daily cap, 800 "
            "maintenance, 012 an IP the key does not allow. A degraded probe "
            "naming one of those is the key or the service, not the data."
        ),
    ),
    "gcis_taiwan": _p(
        tier="live",
        subject="Taiwan Semiconductor Manufacturing Company Limited",
        args=("22099131",),
        expect_fields=("company", "directors"),
        anchor_lei="549300KB6NK5SBD14S87",
        bods_mapper="map_gcis_taiwan",
        notes=(
            "UBN exactly as GLEIF files it under RA000551. Two reads: the company "
            "and its directors and supervisors. The platform answers a miss with "
            "HTTP 200 and an empty body, and refuses with a Chinese sentence on a "
            "200 (非授權介接之IP — an IP not on its whitelist; 超出… — a per-user "
            "cap): if this probe degrades with 'refused this server's IP address', "
            "the usage notification (使用告知書, opendata.gcis@gmail.com) has not "
            "covered the runner's IP. The adapter clears Python 3.13's strict "
            "X.509 flag for this host only (TWCA chain); a TLS error here means "
            "that context is not in use."
        ),
    ),
    "cro": _p(
        tier="live",
        subject="Ryanair Finance DAC",
        args=("633425",),
        expect_fields=("company",),
        anchor_lei="635400UKS1476OXEKM35",
        bods_mapper="map_cro",
    ),
    "cvr_denmark": _p(
        tier="live",
        subject="Ørsted Services A/S",
        args=("27446485",),
        requires_env=("CVR_DENMARK_API_KEY",),
        anchor_lei="213800SBT2QLGP2Y4974",
        bods_mapper="map_cvr_denmark",
    ),
    "firmenbuch": _p(
        tier="live",
        subject="OMV Austria Exploration & Production GmbH",
        args=("241929d",),
        requires_env=("FIRMENBUCH_API_KEY",),
        anchor_lei="5493004CC7P3EWMB7033",
        bods_mapper="map_firmenbuch",
    ),
    "gemi_greece": _p(
        tier="live",
        subject="ΓΚΟΛΕΜΗΣ ΕΤΑΙΡΕΙΑ ΑΕΡΟΠΟΡΙΚΩΝ ΕΞΥΠΗΡΕΤΗΣΕΩΝ ΑΝΩΝΥΜΗ ΕΤΑΙΡΕΙΑ",
        args=("003031801000",),
        requires_env=("GEMI_API_KEY",),
        expect_fields=("company",),
        anchor_lei="635400NMLGFBATPGJD19",
        bods_mapper="map_gemi_greece",
        notes=(
            "Zero-padded Αριθμός ΓΕΜΗ, exactly as GLEIF stores registeredAs — "
            "the API accepts the padded and unpadded forms interchangeably, so "
            "the probe uses the padded one the lookup pipeline actually passes. "
            "20 requests/minute (raised from 8 on 2026-09-03): a sweep that "
            "also probes another Greek subject must pace itself."
        ),
    ),
    "kimdis_greece": _p(
        tier="live",
        subject="ΔΟΜΙΚΗ ΚΡΗΤΗΣ Α.Ε. (ΑΦΜ 094121006)",
        # The ΑΦΜ directly: the lookup reaches it through ΓΕΜΗ (key-gated),
        # but ΚΗΜΔΗΣ itself is keyless and is what this probe checks.
        args=("094121006",),
        kwargs={"legal_name": "ΔΟΜΙΚΗ ΚΡΗΤΗΣ ΑΝΩΝΥΜΟΣ-ΤΕΧΝΙΚΗ-ΕΜΠΟΡΙΚΗ-ΞΕΝΟΔΟΧΕΙΑΚΗ- ΒΙΟΜΗΧΑΝΙΚΗ ΕΤΑΙΡΕΙΑ."},
        expect_fields=("supplier", "contracts"),
        anchor_lei="2138003DIAN6FB8TLI23",
        bods_mapper="map_kimdis_greece",
        notes=(
            "A Cretan construction company with about 100 contract records "
            "on ΚΗΜΔΗΣ since 2017, so the whole history is one call per "
            "180-day window (21 on 24 Nov 2026), far inside ``MAX_CALLS``, "
            "and every window answered in under 1.5 s. The ΑΦΜ is the one "
            "ΓΕΜΗ publishes for the anchor LEI's ΓΕΜΗ number 077089627000 "
            "(production lookup, 24 Nov 2026), and ΚΗΜΔΗΣ names the "
            "contractor ΔΟΜΙΚΗ ΚΡΗΤΗΣ Α.Ε. Until 24 Nov 2026 the probe read "
            "094207780 as ΑΚΤΩΡ: that ΑΦΜ is ΙΝΤΡΑΚΟΜ ΚΑΤΑΣΚΕΥΕΣ's, and its "
            "2018-06-25..2018-12-21 window never answers, so the probe read "
            "degraded every week whatever the API did. Choose a replacement "
            "the same way: check every window answers first. "
            "``expect_fields`` asserts the supplier totals and the kept "
            "contracts, so a renamed ``vatNumber`` filter or contractor "
            "field reads as a failure rather than a quiet 404 (which ΚΗΜΔΗΣ "
            "answers for 'no contracts')."
        ),
    ),
    "gleif": _p(
        tier="live",
        subject="BP P.L.C.",
        args=("213800LH1BZH3DI6G760",),
        expect_fields=("lei", "record"),
        anchor_lei="213800LH1BZH3DI6G760",
        bods_mapper="map_gleif",
        notes="The anchor for the whole lookup pipeline — first to check when many sources fail at once.",
    ),
    "inpi": _p(
        tier="live",
        subject="Bolloré Participations SE",
        args=("352730394",),
        anchor_lei="9695009YHLBEVMOOCF13",
        requires_env=("INPI_USERNAME", "INPI_PASSWORD"),
        expect_fields=("company",),
        bods_mapper="map_inpi",
        notes=(
            "expect_fields is load-bearing since Phase 205: a 404 now returns "
            "a not-found bundle (company None) instead of raising, so without "
            "it a register that stopped answering for this SIREN would go "
            "green."
        ),
    ),
    "sirene": _p(
        tier="live",
        subject="Transparency International France (FR-SIREN 425138393, an association)",
        args=("425138393",),
        kwargs={"legal_name": "TRANSPARENCY INTERNATIONAL FRANCE"},
        anchor_lei="969500AEH12X8M5XEO53",
        requires_env=("INSEE_SIRENE_API_KEY",),
        expect_fields=("unit",),
        expect_liveness=LIVE_OR_CACHED,
        bods_mapper="map_sirene",
        notes=(
            "An association: INPI answers 404 for it, Sirene holds it. The RNA "
            "index (rna.sqlite) is not required — without it the bundle carries "
            "rna_status 'no_index' and the card still answers. A 401 or 403 is "
            "the key, a 429 the 30-a-minute allowance."
        ),
    ),
    "jar_lithuania": _p(
        tier="index",
        subject="AB Ignitis grupė (LT-JAR 301844044)",
        args=("301844044",),
        kwargs={"legal_name": "Ignitis grupe"},
        expect_fields=("register_name", "legal_form", "registered_on", "status"),
        # SKIP without an index (the onrc_romania / chilecompra shape), never
        # allow_empty: a tolerated empty would make expect_liveness
        # unreachable. warm_bulk_stores.py downloads the asset first.
        requires_files=("jar_lithuania.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt weekly by hand-run refresh_jar_lithuania_index.sh (the
        # files cannot be fetched from a runner); three weeks means a missed
        # rebuild or two, not a broken source.
        snapshot_max_age_days=21,
        anchor_lei="5493005RZJHJT5PNHY10",
        bods_mapper="map_jar_lithuania",
        notes=(
            "Phase 325: an index of the register's daily open data, built "
            "off-datacentre because the register's site and files are behind "
            "a Cloudflare challenge every datacentre receives (the live "
            "scraper this replaced answered HTTP 403 from production and CI "
            "every week from 3 Sept 2026). A refresh-due amber means "
            "refresh_jar_lithuania_index.sh has not been run, not that "
            "Registrų centras stopped publishing."
        ),
    ),
    "bg_tr": _p(
        tier="index",
        subject="ОБЕДИНЕНА БЪЛГАРСКА БАНКА (BG-EIK 000694959)",
        args=("000694959",),
        kwargs={"legal_name": "ОБЕДИНЕНА БЪЛГАРСКА БАНКА"},
        expect_fields=("eik", "parties"),
        requires_files=("bg_tr.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt by hand on a Bulgarian connection (data.egov.bg is
        # geo-blocked); a month is a missed rebuild, not a broken source.
        snapshot_max_age_days=45,
        anchor_lei="5299000PCY1EP8QJFV48",
        bods_mapper="map_bg_tr",
        notes=(
            "An index of the Registry Agency's daily open-data files since "
            "1 Jan 2021, built on a Bulgarian connection because "
            "data.egov.bg refuses every address outside Bulgaria. A "
            "refresh-due amber means refresh_bg_tr_index.sh has not been run."
        ),
    ),
    "edr_ukraine": _p(
        tier="index",
        subject="ТОВ «КИЇВ-АРТ» (UA-EDR 35265987)",
        args=("35265987",),
        kwargs={"legal_name": 'ТОВАРИСТВО З ОБМЕЖЕНОЮ ВІДПОВІДАЛЬНІСТЮ "КИЇВ-АРТ"'},
        expect_fields=("entity", "beneficiaries", "founders"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("edr_ukraine.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt by hand-run refresh_edr_ukraine_index.sh (data.gov.ua
        # refuses the download from a runner); the register publishes weekly,
        # four weeks means a missed rebuild or two, not a broken source.
        snapshot_max_age_days=28,
        anchor_lei="254900UI956MSQXOL287",
        bods_mapper="map_edr_ukraine",
        notes=(
            "An index of the register's weekly open-data export (Phase 206's "
            "builder), built off-datacentre because data.gov.ua answers HTTP "
            "403 to every datacentre address. A refresh-due amber means "
            "refresh_edr_ukraine_index.sh has not been run, not that the "
            "Ministry of Justice stopped publishing."
        ),
    ),
    "si_prs": _p(
        tier="index",
        subject="KRKA, tovarna zdravil, d.d., Novo mesto (SI 5043611000)",
        args=("5043611000",),
        kwargs={"legal_name": "KRKA, tovarna zdravil, d.d., Novo mesto"},
        expect_fields=("name", "form", "organ"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("si_prs.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt by hand, monthly, from a CSV saved in a browser
        # (podatki.gov.si answers 407 to anything else); the portal updates
        # fortnightly. 45 days means a missed refresh, not a broken source.
        snapshot_max_age_days=45,
        anchor_lei="549300H9RLRTRTLRUZ73",
        bods_mapper="map_si_prs",
        notes=(
            "The Slovenia wiring (12 Nov 2026): an index of AJPES's open "
            "Business Register file, built off-datacentre from a browser "
            "download by refresh_si_prs_index.sh. Entity data only: no "
            "status, dates, officers or owners. A refresh-due amber means "
            "the refresh has not been run, not that AJPES stopped publishing."
        ),
    ),
    "nta_japan": _p(
        tier="index",
        subject="ANRITSU CORPORATION (JP 2021001021865)",
        # As GLEIF files it under RA000412: the 12-digit 会社法人等番号.
        args=("0210-01-021865",),
        kwargs={"legal_name": "アンリツ株式会社"},
        expect_fields=("name", "kind", "number"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("nta_japan.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The NTA publishes the nationwide file at the end of each month and
        # the workflow rebuilds on the 2nd: 45 days means a missed refresh.
        snapshot_max_age_days=45,
        anchor_lei="353800886SENISUY0G83",
        bods_mapper="map_nta_japan",
        notes=(
            "The NTA Japan wiring (16 Nov 2026): an index of the National Tax "
            "Agency's monthly nationwide corporate-number file, signature "
            "checked against the NTA's published key. Entity data only: no "
            "officers or owners. The Web-API tier (NTA_JAPAN_APP_ID) is not "
            "exercised by the probe."
        ),
    ),
    "ica_israel": _p(
        tier="index",
        subject="PAYPAL ISRAEL PAYMENT SERVICES LTD (IL 516478872)",
        args=("516478872",),
        kwargs={"legal_name": "PayPal Israel Payment Services Ltd."},
        expect_fields=("name", "type_words", "status_words", "incorporated"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("ica_israel.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt daily by refresh-ica-israel-index.yml; data.gov.il
        # regenerates both files every night. Ten days means the workflow
        # stopped, not that the register did.
        snapshot_max_age_days=10,
        anchor_lei="25490039WF5R6PKDL402",
        bods_mapper="map_ica_israel",
        notes=(
            "The Israel wiring (10 Nov 2026): an index of the Corporations "
            "Authority's two data.gov.il registers, companies and "
            "partnerships, harvested daily through the CKAN datastore. "
            "Entity data only: no officers, shareholders or partners."
        ),
    ),
    "sii_chile": _p(
        tier="index",
        subject="SOC QUIMICA Y MINERA DE CHILE S A (CL RUT 93.007.000-9)",
        args=("93007000-9",),
        expect_fields=("rut", "name", "partners", "names_cut"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("sii_chile.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The composition is yearly; the names list quarterly. The oldest cut
        # decides the snapshot's age, so the window is a year and a quarter.
        snapshot_max_age_days=480,
        anchor_lei="TJ88LXZZW5PWIN93ZC81",
        bods_mapper="map_sii_chile",
        notes=(
            "The Chile SII + RES wiring (7 Dec 2026): an index of the SII's "
            "names list and company composition (public information, no "
            "licence) and the RES constitutions (CC BY 4.0)."
        ),
    ),
    "oece_rnp": _p(
        tier="index",
        subject="BANCO DE CREDITO DEL PERU (PE RUC 20100047218)",
        args=("20100047218",),
        kwargs={"legal_name": "BANCO DE CREDITO DEL PERU"},
        expect_fields=("ruc", "parties", "counts", "cut"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("oece_rnp.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # OECE replaces the file on the first days of each month and the
        # workflow rebuilds when it changes; seventy days means one of them
        # stopped.
        snapshot_max_age_days=70,
        anchor_lei="549300EQYQ8SCQZ4BY14",
        bods_mapper="map_oece_rnp",
        notes=(
            "The Peru RNP wiring (12 Nov 2026): an index of OECE's "
            "'conformación jurídica' file (ODC-By) — each supplier's declared "
            "partners or shareholders, legal representatives and board, with "
            "no percentages and no document numbers."
        ),
    ),
    "registro_sociedades_argentina": _p(
        tier="index",
        subject="TOYOTA ARGENTINA S A (AR CUIT 33-67913936-9)",
        args=("33-67913936-9",),
        kwargs={"legal_name": "TOYOTA ARGENTINA S A"},
        expect_fields=("cuit", "name", "rns", "igj"),
        # SKIP without an index, never allow_empty. warm_bulk_stores.py
        # downloads the asset first.
        requires_files=("ar_sociedades.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The RNS says "monthly" and was last refreshed on 18 Sept 2026
        # (54 days before the wiring); the workflow rebuilds when either file
        # changes. A hundred days means the publisher or the workflow stopped.
        snapshot_max_age_days=100,
        anchor_lei="9845004CFFA9576DC662",
        bods_mapper="map_registro_sociedades_argentina",
        notes=(
            "The Argentina wiring (11 Nov 2026): an index of the Registro "
            "Nacional de Sociedades and the IGJ's entities from "
            "datos.jus.gob.ar (CC BY 4.0). Entity data only: IGJ people are "
            "counted, never listed; no shareholders are published."
        ),
    ),
    "borme": _p(
        tier="index",
        subject="BANCO SANTANDER, S.A. (RA000535 A39000013)",
        args=("A39000013",),
        kwargs={"legal_name": "BANCO SANTANDER S.A."},
        expect_fields=("sheet", "name", "officers", "acts_count"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("borme.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt on weekdays by refresh-borme-index.yml; BORME publishes
        # every working day. Three weeks means several missed rebuilds.
        snapshot_max_age_days=21,
        anchor_lei="5493006QMFDDMYWIAM13",
        bods_mapper="map_borme",
        notes=(
            "The BORME ticket (30 Nov 2026): an index of BORME Section A acts "
            "since 1 Jan 2020 from the BOE open-data API, joined to GLEIF "
            "by name (BORME prints no number GLEIF files). Officers are "
            "OpenCheck's reading of the acts; the sole shareholder of a "
            "single-member company is declared in them."
        ),
    ),
    "cyprus_drcor": _p(
        tier="index",
        subject="BERN INVESTMENTS LIMITED (CY HE 449149)",
        args=("449149",),
        kwargs={"legal_name": "BERN INVESTMENTS LIMITED"},
        expect_fields=("name", "org_type", "registered_on", "status"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("cyprus_drcor.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt monthly by refresh-cyprus-drcor-index.yml (data.gov.cy
        # answers a datacentre, unlike JAR); the register republishes the
        # three CSVs roughly monthly. Seven weeks means a missed rebuild or
        # two, not a broken source.
        snapshot_max_age_days=49,
        anchor_lei="254900YI1OJO26HFY821",
        bods_mapper="map_cyprus_drcor",
        notes=(
            "The Cyprus wiring (29 Oct 2026): an index of the register's "
            "three CSV distributions (organisations, registered offices, "
            "officials), the whole register — companies, business names, "
            "partnerships and overseas companies. The register publishes no "
            "shareholders and no beneficial owners."
        ),
    ),
    "ccew": _p(
        tier="index",
        subject="THE NATIONAL TRUST FOR PLACES OF HISTORIC INTEREST OR NATURAL BEAUTY (GB-CHC 205846)",
        args=("205846",),
        kwargs={"legal_name": "THE NATIONAL TRUST FOR PLACES OF HISTORIC INTEREST OR NATURAL BEAUTY"},
        expect_fields=("name", "status", "registered_on", "trustees"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("ccew.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt daily by refresh-ccew-index.yml and read at the next
        # restart (no redeploy, the Estonia rule): ten days, as Estonia.
        snapshot_max_age_days=10,
        anchor_lei="5493001547UHQZO6QX67",
        bods_mapper="map_ccew",
        notes=(
            "The CCEW charities wiring (30 Nov 2026): an index of the Charity "
            "Commission's daily register extract — every charity, removed "
            "ones included, linked charities as their own records, and the "
            "current trustees of a registered charity. Charities have no "
            "owners; trustees are board members."
        ),
    ),
    "ccni": _p(
        tier="index",
        subject="The Route Presbytery of the Presbyterian Church in Ireland (GB-NIC 106481)",
        args=("106481",),
        kwargs={"legal_name": "The Route Presbytery of the Presbyterian Church in Ireland"},
        expect_fields=("name", "status", "registered_on", "trustees"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("ccni.sqlite",),
        # The index is the worst clock; the trustee page read adds a live one.
        expect_liveness=frozenset({"snapshot"}),
        snapshot_max_age_days=10,
        anchor_lei="98450061CB1H066ED755",
        bods_mapper="map_ccni",
        notes=(
            "The CCNI charities wiring (1 Dec 2026): an index of the Charity "
            "Commission for Northern Ireland's register export, plus the "
            "looked-up charity's own page for its trustee names and removal "
            "date. Charities have no owners; trustees are board members."
        ),
    ),
    "asic_companies": _p(
        tier="index",
        subject="BHP GROUP LIMITED (AU-ACN 004028077)",
        args=("004028077",),
        kwargs={"legal_name": "BHP GROUP LIMITED"},
        expect_fields=("name", "status", "registered_on", "abn"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("asic_companies.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # ASIC publishes weekly and the workflow rebuilds on Tuesdays; read
        # at the next restart (no redeploy): fourteen days.
        snapshot_max_age_days=14,
        anchor_lei="WZE1WSENV6JSZFK0JC28",
        bods_mapper="map_asic_companies",
        notes=(
            "The ASIC companies wiring (1 Dec 2026): an index of ASIC's weekly "
            "company extract — every registered company and the past year's "
            "deregistrations, with former names and ASIC's banned and "
            "disqualified organisations joined on the ACN. No officers or "
            "owners: the open data carries none."
        ),
    ),
    "req_quebec": _p(
        tier="index",
        subject="ALIMENTATION COUCHE-TARD INC. (CA-QC 1140710543)",
        args=("1140710543",),
        kwargs={"legal_name": "ALIMENTATION COUCHE-TARD INC."},
        expect_fields=("name", "status", "form", "regime"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("req_quebec.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The REQ publishes twice a month and the workflow rebuilds on the
        # 3rd and 18th; read at the next restart (no redeploy): 21 days.
        snapshot_max_age_days=21,
        anchor_lei="549300OSW32RVX8CCZ87",
        bods_mapper="map_req_quebec",
        notes=(
            "The Quebec REQ wiring (1 Dec 2026): an index of the Registre des "
            "entreprises open data — every enterprise, struck-off records "
            "included, with names, regime, status, and merger and "
            "continuation records. No directors or owners: the open data "
            "carries none. CC BY-NC-SA 4.0."
        ),
    ),
    "hatvp_lobbying": _p(
        tier="index",
        subject="TOTALENERGIES SE (SIREN 542051180)",
        args=("542051180",),
        kwargs={"legal_name": "TOTALENERGIES SE"},
        expect_fields=("siren", "registrant", "client_of"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("hatvp_lobbying.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        snapshot_max_age_days=10,
        anchor_lei="529900S21EQ1BO4ESM68",
        bods_mapper="map_hatvp_lobbying",
        notes=(
            "The HATVP lobbying wiring (1 Dec 2026): an index of France's "
            "register of interest representatives — the company as a "
            "registrant and how many registrants name it as a client. "
            "Context only; no people are named."
        ),
    ),
    "fintrac_msb": _p(
        tier="index",
        subject="QUESTRADE, INC. (Ontario corporation 1896173)",
        args=("CA-ON:1896173",),
        kwargs={"legal_name": "QUESTRADE, INC."},
        expect_fields=("registrations", "status", "number_key"),
        # SKIP without an index (the hatvp_lobbying shape), never allow_empty.
        requires_files=("fintrac_msb.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt weekly from a file FINTRAC lists as updated daily.
        snapshot_max_age_days=21,
        anchor_lei="5493006DK8U1EWMPOA81",
        bods_mapper="map_fintrac_msb",
        notes=(
            "The FINTRAC MSB wiring (21 Dec 2026): an index of FINTRAC's "
            "registry of money services businesses, by jurisdiction and "
            "incorporation number. Context; a revocation raises the "
            "Regulatory action context signal."
        ),
    ),
    "grants_canada": _p(
        tier="index",
        subject="DUCKS UNLIMITED CANADA (corporation 407356, BN 118888957)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # the corporation number under Corporations Canada (RA000072).
        method="fetch_by_identifiers",
        args=("549300BPZYXJ0IQG6K48", "407356", "RA000072"),
        kwargs={"legal_name": "DUCKS UNLIMITED CANADA"},
        expect_fields=("recipient", "departments", "agreements"),
        # SKIP without an index (the hatvp_lobbying shape), never allow_empty.
        requires_files=("grants_canada.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt monthly from a file open.canada.ca regenerates daily.
        snapshot_max_age_days=45,
        anchor_lei="549300BPZYXJ0IQG6K48",
        deepen_id="407356",
        bods_mapper="map_grants_canada",
        notes=(
            "The Grants & Contributions wiring (21 Dec 2026): an index of the "
            "federal proactive disclosure of grants and contributions, by "
            "Business Number, for federal corporations and charities. Context "
            "only; individuals' and sole proprietors' rows are left out."
        ),
    ),
    "audiencias_argentina": _p(
        tier="index",
        subject="YPF SOCIEDAD ANONIMA (CUIT 30-54668997-9)",
        args=("30546689979",),
        kwargs={"legal_name": "YPF SOCIEDAD ANONIMA"},
        expect_fields=("cuit", "meetings", "last_day"),
        # SKIP without an index (the hatvp_lobbying shape), never allow_empty.
        requires_files=("audiencias_argentina.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The age is the ministry's own last update (CKAN last_modified),
        # not our monthly rebuild, and the ministry publishes about once a
        # year: 45 days flagged a fresh rebuild of an unchanged upstream as
        # "refresh due" (21 Dec 2026: cut 427 days old, rebuilt that morning).
        # A year plus slack flags only a missed annual file.
        snapshot_max_age_days=450,
        anchor_lei="5493003N7447U18U5U53",
        bods_mapper="map_audiencias_argentina",
        notes=(
            "The Argentina lobbying-meetings wiring (20 Dec 2026): an index of "
            "the Registro Único de Audiencias de Gestión de Intereses — the "
            "meetings a company was represented at, by CUIT. Context only; no "
            "people are named."
        ),
    ),
    "sunbiz_florida": _p(
        tier="index",
        subject="ALTA NEW RIVER LLC (US-FL L22000385605)",
        args=("L22000385605",),
        kwargs={"legal_name": "ALTA NEW RIVER LLC"},
        expect_fields=("name", "status", "filing_type", "file_date"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("sunbiz_florida.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The Division publishes quarterly (Jan / Apr / Jul / Oct): four
        # months means a missed rebuild, not a broken source.
        snapshot_max_age_days=125,
        anchor_lei="254900U0350DLRN7AR49",
        bods_mapper="map_sunbiz_florida",
        notes=(
            "The Florida wiring (30 Oct 2026): an index of the Division of "
            "Corporations' quarterly corporate data and events files — every "
            "active record and every record a GLEIF LEI names. Up to six "
            "officers per record; no shareholders or beneficial owners."
        ),
    ),
    "krs_poland": _p(
        tier="live",
        subject="ORLEN Spółka Akcyjna",
        args=("0000028860",),
        anchor_lei="259400VVMM70CQREJT74",
        expect_fields=("name", "legal_form", "registration_date"),
        bods_mapper="map_krs_poland",
    ),
    "kvk": _p(
        tier="live",
        subject="ASML Holding",
        args=("17085815",),
        # GLEIF's legal name for the LEI below (checked 13 Oct 2026). KvK's
        # open data has no name, so without it the mapper emits nothing and
        # the BODS sweep's /deepen checked no KvK statement (Phase 326).
        kwargs={"legal_name": "ASML Holding N.V."},
        anchor_lei="724500Y6DUVHQD6OXN27",
        expect_fields=("company",),
        # One request a minute per IP: the sweep's KvK wait (130 s, set in
        # source-health.yml) covers two refused minutes, and this outlasts it.
        timeout_s=150.0,
        bods_mapper="map_kvk",
    ),
    "malta_mbr": _p(
        tier="live",
        subject="Bank of Valletta p.l.c. (C 2833)",
        args=("C 2833",),
        expect_fields=("company",),
        anchor_lei="529900RWC8ZYB066JF16",
        bods_mapper="map_malta_mbr",
        notes=(
            "Phase 163: subject changed from an anonymous CRN to Malta's largest bank, incorporated 1974, "
            "whose GLEIF record is registered at RA000443 as 'C 2833'. The earlier note that no GLEIF "
            "record was registered there was wrong — the API's registeredAt filter returns nothing, but "
            "nearly every Maltese company record carries RA000443."
        ),
    ),
    "mca_india": _p(
        # Phase 328: inactive until DATA_GOV_IN_API_KEY is configured on
        # Render. Without the key every read is a stub, so the BODS sweep
        # warned deepen_empty on it every week (Phase 327) and source-health
        # reported it "not configured". Inactive: the BODS sweep skips it and
        # source-health reports "env-gated off". Set tier="live" again in the
        # commit that configures the key.
        tier="inactive",
        subject="Infosys Limited",
        args=("L85110KA1981PLC013115",),
        requires_env=("DATA_GOV_IN_API_KEY",),
        anchor_lei="335800TYLGG93MM7PR89",
        bods_mapper="map_mca_india",
        notes=(
            "Phase 163: Infosys's own GLEIF record is registered at RA000394 with the CIN verbatim as "
            "registeredAs, so the anchor derives the probe subject exactly. The earlier note said no such "
            "record existed. Phase 328: inactive until a data.gov.in API key is obtained."
        ),
    ),
    "nz_companies": _p(
        tier="live",
        subject="Fonterra Co-operative Group",
        args=("1166320",),
        anchor_lei="549300NCQQ9E4O5JX172",
        requires_env=("NZBN_API_KEY",),
        bods_mapper="map_nz_companies",
    ),
    "prh": _p(
        tier="live",
        subject="Neste Oyj",
        args=("1852302-9",),
        expect_fields=("company",),
        anchor_lei="5493009GY1X8GQ66AM14",
        bods_mapper="map_prh",
    ),
    "rpo_slovakia": _p(
        tier="live",
        subject="Slovenský plynárenský priemysel, a.s.",
        args=("35815256",),
        expect_fields=("name", "status", "source_register"),
        anchor_lei="529900BJGD0X650NVB68",
        bods_mapper="map_rpo_slovakia",
        notes=(
            "Two things learned from the first sweep. The original subject "
            "(IČO 31320155) resolves to a *dissolved branch* of VÚB banka "
            "rather than the live parent, which is worth a look on its own. "
            "And `address` is None for every active entity tried — SPP, "
            "Slovenská pošta, Slovnaft, Slovak Telekom — so it is either "
            "absent upstream or unparsed, and cannot be asserted."
        ),
    ),
    "rpvs_slovakia": _p(
        tier="live",
        subject="Slovak public-sector partner by IČO",
        allow_empty=True,
        args=("31320155",),
        bods_mapper="map_rpvs_slovakia",
        notes="Shares sk_ico dispatch with rpo_slovakia; a nil result is legitimate (not every IČO is an RPVS partner).",
    ),
    "ruz_slovakia": _p(
        tier="live",
        subject="SLOVNAFT, a.s.",
        args=("31322832",),
        expect_fields=("unit", "accounts", "filings"),
        anchor_lei="213800SQ8HA3IZPO1G03",
        bods_mapper="map_ruz_slovakia",
        notes="Shares sk_ico dispatch with rpo_slovakia; filing facts only, never a figure.",
    ),
    "sudreg_croatia": _p(
        tier="live",
        subject="INA-Industrija nafte d.d.",
        args=("080000604",),
        anchor_lei="213800RUSOIJPJD19H13",
        requires_env=("SUDREG_CLIENT_ID", "SUDREG_CLIENT_SECRET"),
        bods_mapper="map_sudreg_croatia",
    ),
    "ur_latvia": _p(
        tier="live",
        subject="Akciju sabiedrība \"Latvenergo\"",
        args=("40003032949",),
        expect_fields=("entity", "officers"),
        anchor_lei="213800DJRB539Q1EMW75",
        bods_mapper="map_ur_latvia",
        notes=(
            "The original subject (regcode 40003009556, taken from a test "
            "fixture) is not in the register: it returned a bundle with an "
            "empty entity, no officers and `is_stub: False` — the same "
            "hollow-answer shape as the Lithuania failure, but caused by a "
            "dead fixture rather than a dead source. Beneficial owners are "
            "not asserted: a state-owned utility legitimately has none."
        ),
    ),
    "zefix": _p(
        tier="live",
        subject="Nestlé S.A.",
        args=("CHE105909036",),
        requires_env=("ZEFIX_USERNAME", "ZEFIX_PASSWORD"),
        anchor_lei="KY37LUS27QQX7BB93L28",
        bods_mapper="map_zefix",
    ),
    # --- live cross-border / aggregator sources ---------------------------
    "opencorporates": _p(
        tier="live",
        subject="BP P.L.C. (gb/00102498)",
        args=("gb/00102498",),
        requires_env=("OPENCORPORATES_API_KEY",),
        # `officers` is load-bearing: the adapter fetched them from a child
        # endpoint that 404s, and `_get_optional` turned that into an empty
        # list, so every lookup reported a company with no officers and the
        # sweep saw a healthy source (Phase 195). An empty list here is now a
        # red run rather than a quiet one.
        expect_fields=("company", "officers"),
        bods_mapper="map_opencorporates",
        notes="Licence: derived output only — never echo the raw payload into a report.",
    ),
    "openaleph": _p(
        tier="live",
        subject="Ericsson AB",
        allow_empty=True,
        method="fetch_by_lei",
        args=("549300MLH00Y3BN4HD49",),
        anchor_lei="549300MLH00Y3BN4HD49",
        bods_mapper="map_openaleph",
        notes="Returns a list of hits, and an empty list is a legitimate answer for a clean entity.",
    ),
    "opensanctions": _p(
        tier="live",
        subject="Rosneft (sanctions search)",
        method="search",
        args=("Rosneft", SearchKind.ENTITY),
        requires_env=("OPENSANCTIONS_API_KEY",),
        bods_mapper="map_opensanctions",
        notes=(
            "Searched, not fetched by id. The original probe fetched "
            "`NK-rosneft` and got a 404 — and OpenSanctions 308-redirects a "
            "MERGED id, so a 404 means that id never existed; it came from an "
            "respx-mocked test file. Canonical ids also churn as entities are "
            "deduplicated, so a search for a name that must always match "
            "something is the stable way to exercise this API. An empty result "
            "is a failure: if Rosneft stops matching, screening is broken."
        ),
    ),
    "everypolitician": _p(
        tier="live",
        subject="A head of state (PEP search)",
        method="search",
        args=("Vladimir Putin", SearchKind.PERSON),
        requires_env=("OPENSANCTIONS_API_KEY",),
        bods_mapper="map_everypolitician",
        notes=(
            "Same story as opensanctions: the fetch-by-id probe used "
            "`Q7747-pep`, which 404s. Person-kind search instead — the "
            "adapter returns [] for entity searches. No personal detail "
            "reaches the report, which carries source ids and statuses only."
        ),
    ),
    "sec_edgar": _p(
        tier="live",
        subject="Moody's Corporation (CIK 1059556)",
        expect_fields=("issuer_cik", "filings"),
        args=("1059556",),
        bods_mapper="map_sec_edgar",
        notes=(
            "Phase 252: the probe used to accept an empty answer with a coverage note — which is exactly "
            "what the adapter returned for EVERY issuer while it asked EDGAR for the legacy 'SC 13G' forms "
            "instead of the structured 'SCHEDULE 13G' ones, so the sweep stayed green on a source that never "
            "found anything. Moody's has structured 13G filings (TCI Fund Management / Christopher Hohn, "
            "Vanguard Capital Management, and The Vanguard Group's exit filing) as of 28 Sept 2026, so an "
            "empty result here now fails. If Moody's ever stops having any, repoint rather than re-allow empty."
        ),
    ),
    "wikidata": _p(
        tier="live",
        subject="BP (Q152057)",
        args=("Q152057",),
        expect_fields=("qid", "bindings"),
        bods_mapper="map_wikidata",
    ),
    "wikirate": _p(
        tier="live",
        subject="BP plc. on Wikirate (card ~637)",
        method="fetch",
        args=("637",),
        expect_fields=("name", "headquarters", "website", "identifiers", "total_answers"),
        requires_env=("WIKIRATE_API_KEY",),
        anchor_lei="213800LH1BZH3DI6G760",
        bods_mapper="map_wikirate",
        notes=(
            "Phase 321: probes the card path (``/~637.json``), not ``fetch_by_lei``. Every lookup's "
            "deepen pass and every retry read the card, which nests each field as ``{content: …}``; "
            "the LEI resolution reads the flat ``/Companies.json`` item, which never broke and is "
            "pinned offline by real fixtures in tests/fixtures/wikirate/. The old probe allowed an "
            "empty answer on the list path, so the card shape failed in production (Eli Lilly, "
            "Rosneft, 10 Oct 2026) with the sweep green. BP's card is a company that exists: an "
            "empty or stub answer is a failure, and expect_fields asserts the two fields that broke. "
            "Since 2 Nov 2026 the adapter reads legacy.wikirate.org (Wikirate 2.0 took over "
            "wikirate.org on 1 Nov and answers the old API paths with HTML); the legacy API is "
            "retired after 31 Dec 2026. With WIKIRATE_PUBLISHABLE_KEY and WIKIRATE_API_TOKEN also set "
            "(GitHub secrets of the same names) the adapter reads the REST API, so this probe does: "
            "the same card, the same fields. Before the legacy key is removed, requires_env must name "
            "the two REST values instead."
        ),
    ),
    "ted_eu": _p(
        tier="live",
        subject="Equinor ASA award notices",
        allow_empty=True,
        method="fetch_by_identifiers",
        # Equinor, not Orange (the subject until 22 Dec 2026): its notice
        # 28982-2024 is dated "2024-01-16Z", the form that reached
        # statementDate uncut while the sweep never read a TED statement.
        args=("OW6OFBNCKXC4US5C7523", "923 609 016", "NO"),
        kwargs={"legal_name": "EQUINOR ASA"},
        anchor_lei="OW6OFBNCKXC4US5C7523",
        deepen_id="OW6OFBNCKXC4US5C7523|923 609 016|923609016|no/923609016",
        bods_mapper="map_ted_eu",
        notes="A zero notice count is a legitimate answer; the probe asserts the search itself still works.",
    ),
    "climatetrace": _p(
        tier="live",
        subject="Fingrid Oyj asset-level emissions and GEM ownership",
        allow_empty=True,
        method="fetch_by_lei",
        args=("7437006ZZI1F7CUA5518",),
        requires_files=("gem/ownership.zip",),
        anchor_lei="7437006ZZI1F7CUA5518",
        bods_mapper="map_climatetrace",
        # Phase 313: the GEM CSVs every statement is mapped from are declared
        # as a snapshot dated by GEM's release, so the bundle resolves to
        # `snapshot` (worst wins) even though the emissions call is live.
        # Before it the live emissions timestamp stood in for months-old CSVs.
        expect_liveness=frozenset({"snapshot"}),
        notes=(
            "data/gem/ is gitignored, so this skips on a fresh CI checkout until the artifacts are "
            "fetched. Subject moved off BP P.L.C. after the first sweep to run against Phase 169: GEM "
            "lists a group's top entity as its own parent (5,132 rows), BP is one of them, and Phase "
            "169 rightly guards that self-loop — so BP can now produce no ownership edge at all. The "
            "probe was covering the mapper's parent path with the one kind of subject that cannot "
            "exercise it, and the statement count going 1 → 0 read to the sweep as a source collapse. "
            "Fingrid's row names four distinct parents, two of them typed by GEM as `state` / `state "
            "body` (Government of Finland, National Emergency Supply Agency), so the probe now also "
            "covers the typed-parent path Phase 169 added — the structure that makes an SOE "
            "recognisable as one in BODS. Phase 199: the same four owners are Fingrid's rows "
            "in GEM's relationships CSV, which now supplies them as direct `shareholding` edges "
            "and replaces the parent-column edge for each pair — so this probe covers the owner "
            "path too, and its `interest:otherInfluenceOrControl` 4 → `interest:shareholding` 4 "
            "is reported as a reclassification, not a collapse."
        ),
    ),
    # --- index-matched sources -------------------------------------------
    "eiti": _p(
        tier="index",
        subject="Equinor UK Ltd (GB 01285743)",
        expect_fields=("entity_name", "organisations"),
        allow_empty=True,
        method="fetch_by_registration",
        args=("GB", "01285743"),
        deepen_id="GB:01285743",
        # The organisation match is the committed index (Phase 314), so the
        # bundle resolves snapshot whatever the revenue calls did.
        expect_liveness=frozenset({"snapshot"}),
        bods_mapper="map_eiti",
        known_gap=(
            "eiti.org sits behind Cloudflare, which returns HTTP 403 to the CI runner this "
            "sweep runs on, so the live revenue calls are never exercised here. Verified "
            "2026-09-07: the same calls answer 200 from a laptop and from OpenCheck's own "
            "production host, so lookups are unaffected. The degradation is still reported "
            "rather than suppressed — the sweep is saying it could not ask, not that EITI "
            "reported nothing."
        ),
        notes="Committed organisation index resolves the company; payment rows are then fetched live.",
    ),
    "onrc_romania": _p(
        tier="index",
        subject="IMAFLUX DESIGN SRL (RO J40/15812/2017)",
        args=("J40/15812/2017",),
        kwargs={"legal_name": "IMAFLUX DESIGN SRL"},
        expect_fields=("company", "representatives"),
        # SKIP without an index, the ``meip`` shape — do not ``allow_empty``.
        #
        # This probe shipped with ``allow_empty=True`` and a ``known_gap``
        # saying the runner has no index, which sounds like the same thing and
        # is not. ``allow_empty`` makes the coverage-note path a PASS, so the
        # probe went green every week having exercised nothing, and
        # ``expect_liveness`` below — the one assertion that would have caught
        # the provenance bug this module exists for — could never fire. A skip
        # reports "not tested", which is what was true.
        #
        # Assert-something-weaker and skip are not interchangeable: a skip is
        # visibly absent from the report, a tolerated empty is indistinguishable
        # from a healthy source.
        requires_files=("onrc_romania.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        anchor_lei="98450054847FA90C9U68",
        bods_mapper="map_onrc_romania",
        notes=(
            "The subject is deliberately an OLD-format registration number whose "
            "ONRC row is filed under the NEW format. That is the pairing the "
            "13-character prefix join exists for, and the one that silently "
            "failed for 38.6% of J-number-keyed Romanian LEIs until the prefix "
            "was stored on the new-format side (Phase 211). A probe on a number "
            "that matches exactly would pass either way and prove nothing. "
            "Phase 230: the index is a release asset the workflow now downloads "
            "before the sweep, so the snapshot assertion above is evaluated "
            "weekly rather than skipped weekly."
        ),
    ),
    "chilecompra": _p(
        tier="index",
        subject="Siemens Healthcare Equipos Médicos SpA (CL-RUT 76.481.921-7)",
        # The lookup's own entry point (Phase 281), with the anchor's real
        # (registeredAs, registeredAt) pair: GLEIF files this RUT under
        # RA000090, the code that also carries commercial-register entries.
        method="fetch_by_identifiers",
        args=("549300TNI6TCPI0P8860", "76481921-7", "RA000090"),
        kwargs={"legal_name": "Siemens Healthcare Equipos Medicos SPA"},
        expect_fields=("supplier", "buyers", "records"),
        # SKIP without an index (the onrc_romania shape), never allow_empty:
        # a tolerated empty would make expect_liveness unreachable.
        requires_files=("chilecompra.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The window ends at the last complete month and is rebuilt monthly,
        # so a healthy index is 30–62 days "old"; 75 means a missed rebuild.
        snapshot_max_age_days=75,
        anchor_lei="549300TNI6TCPI0P8860",
        deepen_id="76481921-7",
        bods_mapper="map_chilecompra",
        notes=(
            "A steady hospital-equipment supplier — about 1,400 purchase orders "
            "and dozens of tender wins a year — so the probe exercises orders, "
            "awards and buyers together. The index is the chilecompra-index "
            "release asset, rebuilt monthly by refresh-chilecompra-index.yml; "
            "warm_bulk_stores.py downloads it before the sweep. A refresh-due "
            "amber here means that workflow has not run, not that ChileCompra "
            "stopped publishing."
        ),
    ),
    "find_tender_uk": _p(
        tier="index",
        subject="Softcat plc (GB-COH 02174990)",
        # The lookup's own entry point, with the anchor's real
        # (registeredAs, registeredAt) pair from GLEIF.
        method="fetch_by_identifiers",
        args=("213800N42YZLR9GLVC42", "02174990", "RA000585"),
        kwargs={"legal_name": "SOFTCAT PLC"},
        expect_fields=("supplier", "records", "buyers"),
        # SKIP without an index (the chilecompra shape), never allow_empty.
        requires_files=("find_tender_uk.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # The registry collects the feed every Saturday and the workflow
        # rebuilds on Sunday; three weeks means two missed rebuilds.
        snapshot_max_age_days=21,
        anchor_lei="213800N42YZLR9GLVC42",
        deepen_id="02174990",
        bods_mapper="map_find_tender_uk",
        notes=(
            "One of the most frequent suppliers on Find a Tender — about 300 "
            "awards from 170 buyers since 2021, most under the Procurement Act "
            "— so the probe reads awards, notices and buyers together. The "
            "index is the find-tender-index release asset, rebuilt weekly by "
            "refresh-find-tender-index.yml from the OCP Data Registry; "
            "warm_bulk_stores.py downloads it before the sweep."
        ),
    ),
    "austender": _p(
        tier="index",
        subject="Telstra Limited (ACN 086 174 781, ABN 64 086 174 781)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Telstra's ACN under ASIC (RA000014), so the probe exercises the
        # derived-ABN route most matches take.
        method="fetch_by_identifiers",
        args=("894500U4L7JONMULJE04", "086174781", "RA000014"),
        kwargs={"legal_name": "TELSTRA LIMITED"},
        expect_fields=("supplier", "buyers", "contracts"),
        requires_files=("austender.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt monthly from a monthly retrieval: 75 days means a missed run.
        snapshot_max_age_days=75,
        anchor_lei="894500U4L7JONMULJE04",
        deepen_id="64086174781",
        bods_mapper="map_austender",
        notes=(
            "A long-standing Commonwealth supplier (about 1,700 contract "
            "notices since 2013), reached through the ABN its ACN implies. "
            "The index is the austender-index release asset, rebuilt monthly "
            "by refresh-austender-index.yml; warm_bulk_stores.py downloads it "
            "before the sweep."
        ),
    ),
    "dgcp_dominican": _p(
        tier="live",
        subject="Compañía Dominicana de Teléfonos S.A. (RNC 1-01-00157-7)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Claro's RNC under the Registro Mercantil (RA000175).
        method="fetch_by_identifiers",
        args=("984500C7FC95CH9C6696", "1-01-00157-7", "RA000175"),
        kwargs={"legal_name": "COMPANIA DOMINICANA DE TELEFONOS SA"},
        expect_fields=("supplier", "contracts"),
        anchor_lei="984500C7FC95CH9C6696",
        deepen_id="1-01-00157-7",
        bods_mapper="map_dgcp_dominican",
        notes=(
            "Claro Dominicana, a supplier with about 124 contracts since 2016 "
            "from dozens of buying units: one supplier read and one contracts "
            "page. The supplier register's actions come from the "
            "dgcp-dominican-index release asset; without it the card says "
            "they were not read."
        ),
    ),
    "compras_gov_br": _p(
        tier="index",
        subject="Banco do Brasil S.A. (CNPJ 00.000.000/0001-91)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Banco do Brasil's CNPJ under the Receita Federal (RA000681).
        method="fetch_by_identifiers",
        args=("QE0Q0253K88YAGNPE356", "00.000.000/0001-91", "RA000681"),
        kwargs={"legal_name": "BANCO DO BRASIL SA"},
        expect_fields=("supplier", "buyers", "awards"),
        requires_files=("compras_gov_br.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt weekly from a monthly retrieval: 75 days means a missed run.
        snapshot_max_age_days=75,
        anchor_lei="QE0Q0253K88YAGNPE356",
        deepen_id="00.000.000/0001-91",
        bods_mapper="map_compras_gov_br",
        notes=(
            "A supplier to hundreds of public bodies (about 845 awards since "
            "2021 across its establishments). The index is the "
            "compras-gov-br-index release asset, rebuilt weekly by "
            "refresh-compras-gov-br-index.yml; warm_bulk_stores.py downloads "
            "it before the sweep."
        ),
    ),
    "bg_ppa": _p(
        tier="index",
        subject="Sopharma Trading AD (BG-EIK 103267194)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Sopharma Trading's ЕИК under the Registry Agency (RA000065).
        method="fetch_by_identifiers",
        args=("549300TWQWLJIPYNG883", "103267194", "RA000065"),
        kwargs={"legal_name": "СОФАРМА ТРЕЙДИНГ АД"},
        expect_fields=("supplier", "buyers", "contracts"),
        requires_files=("bg_ppa.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt weekly from daily files: 21 days means missed runs.
        snapshot_max_age_days=21,
        anchor_lei="549300TWQWLJIPYNG883",
        deepen_id="103267194",
        bods_mapper="map_bg_ppa",
        notes=(
            "A pharmaceutical wholesaler supplying hospitals: 3,322 contracts "
            "with 173 public bodies since 2020 on the 14 Dec 2026 build. The "
            "index is the bg-ppa-index release asset, rebuilt weekly by "
            "refresh-bg-ppa-index.yml; warm_bulk_stores.py downloads it "
            "before the sweep."
        ),
    ),
    "seao_quebec": _p(
        tier="index",
        subject="Hydro-Québec (NEQ 8811141181)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Hydro-Québec's NEQ under the REQ (RA000081).
        method="fetch_by_identifiers",
        args=("6THEVG93PYJH84S4D167", "8811141181", "RA000081"),
        kwargs={"legal_name": "HYDRO-QUÉBEC"},
        expect_fields=("supplier", "buyers", "awards"),
        requires_files=("seao_quebec.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt monthly from a monthly retrieval: 75 days means a missed run.
        snapshot_max_age_days=75,
        anchor_lei="6THEVG93PYJH84S4D167",
        deepen_id="8811141181",
        bods_mapper="map_seao_quebec",
        notes=(
            "A supplier to about 70 Québec public bodies, mostly "
            "municipalities (about 300 awards since 2017). The index is the "
            "seao-quebec-index release asset, rebuilt monthly by "
            "refresh-seao-quebec-index.yml; warm_bulk_stores.py downloads it "
            "before the sweep."
        ),
    ),
    "mtender_moldova": _p(
        tier="index",
        subject="Kaufland S.R.L. (Moldova, IDNO 1016600004811)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Kaufland Moldova's IDNO under the State Register (RA000451).
        method="fetch_by_identifiers",
        args=("529900IQDQ6X3VTMWN63", "1016600004811", "RA000451"),
        kwargs={"legal_name": "\"Kaufland\" S.R.L."},
        expect_fields=("supplier", "buyers", "awards"),
        requires_files=("mtender_moldova.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt weekly from a monthly retrieval: 75 days means missed runs.
        snapshot_max_age_days=75,
        anchor_lei="529900IQDQ6X3VTMWN63",
        deepen_id="1016600004811",
        bods_mapper="map_mtender_moldova",
        notes=(
            "A supplier with a few reported low-value purchases in January "
            "2026, reached through the IDNO GLEIF files. The index is the "
            "mtender-index release asset, rebuilt weekly by "
            "refresh-mtender-index.yml; warm_bulk_stores.py downloads it "
            "before the sweep."
        ),
    ),
    "prozorro_ukraine": _p(
        tier="index",
        subject="Epicentr K LLC (Ukraine, EDRPOU 32490244)",
        # The lookup's entry point with the anchor's real pair: GLEIF files
        # Epicentr K's EDRPOU under the ЄДР (RA000567).
        method="fetch_by_identifiers",
        args=("254900DZQ8GYA8D33K19", "32490244", "RA000567"),
        kwargs={"legal_name": "ТОВ \"ЕПІЦЕНТР К\""},
        expect_fields=("supplier", "buyers", "contracts"),
        requires_files=("prozorro_ukraine.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt daily: ten days means missed runs.
        snapshot_max_age_days=10,
        anchor_lei="254900DZQ8GYA8D33K19",
        deepen_id="32490244",
        bods_mapper="map_prozorro_ukraine",
        notes=(
            "The LEI holder that signed most Prozorro contracts in a 3,000-"
            "contract sample (23 Nov 2026), reached through the EDRPOU GLEIF "
            "files. The index is the prozorro-index release asset, rebuilt "
            "daily by refresh-prozorro-index.yml; warm_bulk_stores.py "
            "downloads it before the sweep."
        ),
    ),
    "eiti_soe": _p(
        tier="index",
        subject="Equinor Energy AS",
        allow_empty=True,
        method="fetch_by_lei",
        args=("98450073EGD581D89F03",),
        expect_liveness=frozenset({"snapshot"}),
        expect_fields=("entity_name", "is_state_owned", "country"),
        snapshot_max_age_days=180,
        bods_mapper="map_eiti_soe",
        known_gap=(
            "eiti-database.eiti.org resolves to the same Cloudflare IPs as eiti.org and "
            "returns the same HTTP 403 to the CI runner, so the payment query is never "
            "exercised here (26 rows for this subject when the query is run from anywhere "
            "else, verified 2026-09-07). The state-ownership classification comes from the "
            "committed index and is unaffected."
        ),
        notes=(
            "Snapshot, not live: the payment rows are fetched live but the "
            "bundle's central assertion — that this company is an SOE — comes "
            "from the committed index, and provenance takes the worst liveness "
            "across a fetch. Before this was recorded the adapter over-claimed "
            "'live' on the strength of the payments alone."
        ),
    ),
    "meip": _p(
        tier="snapshot",
        subject="A/S Norske Shell — a member of the Shell PLC group",
        method="fetch_by_lei",
        args=("213800F4ETX85XLF5K47",),
        requires_files=("meip.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        expect_fields=("lei", "records", "bods_statements"),
        anchor_lei="213800F4ETX85XLF5K47",
        # Dated by the reference date (31 Dec 2024). The 2025 edition was
        # not out by 21 Dec 2026 (720 days), so 480 flagged a refresh nobody
        # could run; a check for the next edition fires in March 2027.
        snapshot_max_age_days=820,
        freshness_url=(
            "https://www.oecd.org/content/dam/oecd/en/data/dashboards/"
            "oecd-unsd-multinational-enterprise-information-platform/oecd-unsd-meip-bods.zip"
        ),
        bods_mapper="map_meip",
        notes=(
            "Phase 208. The OECD's own BODS v0.4 release of the Global Register, packed into "
            "data/meip.sqlite (the meip-bods-2024 release asset, gitignored — the sweep's "
            "workflow warms it from that asset before running, Phase 230). Snapshot dated by the register's "
            "reference date (31 Dec 2024), so the age check fires when the next annual edition "
            "is due; the freshness URL is the OECD's zip, which sits behind a Cloudflare "
            "bot check and may answer 403 to a runner — a HEAD failure is not a source failure. "
            "Expect two statements for the subject entity and its Shell PLC head plus one "
            "relationship: the register flattens every membership to one edge."
        ),
    ),
    # --- curated fixtures -------------------------------------------------
    "eiti_assessment": _p(
        tier="curated",
        subject="Shell Plc (EITI Company Assessment)",
        method="fetch_by_lei",
        args=("21380068P1DRHMJ8KU70",),
        expect_fields=("lei", "name", "assessments"),
        expect_liveness=frozenset({"curated"}),
        anchor_lei="21380068P1DRHMJ8KU70",
        snapshot_max_age_days=400,
        bods_mapper="map_eiti_assessment",
        notes=(
            "Offline by design: the EITI global database is queried once at "
            "index-build time and the supporting companies are resolved to "
            "LEIs by hand, so there is no live path to probe. The generous "
            "age budget matches EITI's own cadence — the Company Assessment "
            "runs roughly every two years (2023, then 2025)."
        ),
    ),
    "cac_nigeria": _p(
        tier="curated",
        subject="Dangote Cement PLC",
        method="fetch_by_lei",
        args=("029200697A0R1BH0A835",),
        expect_fields=("lei", "record"),
        expect_liveness=frozenset({"curated"}),
        anchor_lei="029200697A0R1BH0A835",
        snapshot_max_age_days=240,
        bods_mapper="map_cac_nigeria",
        notes="Offline by design — the CAC's API is restricted to Nigerian government agencies.",
    ),
    "eiti_bo": _p(
        tier="curated",
        subject="Dangote Cement PLC (EITI pooled BO)",
        method="fetch_by_lei",
        args=("029200697A0R1BH0A835",),
        expect_fields=("lei", "record", "register_name"),
        expect_liveness=frozenset({"curated"}),
        anchor_lei="029200697A0R1BH0A835",
        snapshot_max_age_days=240,
        bods_mapper="map_eiti_bo",
    ),
    "eiti_zambia": _p(
        tier="curated",
        subject="Kansanshi Mining PLC (Zambia EITI portal)",
        method="fetch_by_lei",
        args=("2549008ZVFBSUO8W2L37",),
        expect_fields=("lei", "tpins", "zra_tax", "match"),
        expect_liveness=frozenset({"curated"}),
        anchor_lei="2549008ZVFBSUO8W2L37",
        # The portal's payment tables end in 2024 and ZEITI refreshes them
        # about yearly; a harvest older than this is due a re-run.
        snapshot_max_age_days=400,
        bods_mapper="map_eiti_zambia",
    ),
    "estma": _p(
        tier="index",
        subject="Suncor Energy Inc. (ESTMA E405435)",
        method="fetch_by_lei",
        args=("894500XO86FKXQGPYV71",),
        expect_fields=("lei", "entities", "latest_year", "identifiers"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("estma.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        anchor_lei="894500XO86FKXQGPYV71",
        # Statistics Canada rebuilds the file weekly and
        # refresh-estma-index.yml rebuilds the index on Tuesdays; three weeks
        # means a missed rebuild or two, not a broken source.
        snapshot_max_age_days=21,
        bods_mapper="map_estma",
        notes=(
            "ESTMA payments to governments, from Statistics Canada's weekly "
            "SDMX-CSV of every report. LEI-keyed through the reviewed "
            "crosswalk opencheck/data/estma_lei_crosswalk.csv."
        ),
    ),
    "nrgi_noc": _p(
        # Committed to the repository, like eiti_zambia: no download, no live path.
        tier="curated",
        subject="Equinor ASA (NRGI: Equinor)",
        method="fetch_by_lei",
        args=("OW6OFBNCKXC4US5C7523",),
        expect_fields=("lei", "companies", "latest_year", "edition"),
        expect_liveness=frozenset({"snapshot"}),
        anchor_lei="OW6OFBNCKXC4US5C7523",
        # NRGI publishes about once a year and the extract is committed;
        # past fifteen months a rebuild is due.
        snapshot_max_age_days=460,
        bods_mapper="map_nrgi_noc",
        notes=(
            "NRGI National Oil Company Database, from the committed extract "
            "opencheck/data/nrgi_noc.json.gz. LEI-keyed through the reviewed "
            "crosswalk opencheck/data/nrgi_noc_lei_crosswalk.csv."
        ),
    ),
    "bce_belgium": _p(
        tier="index",
        subject="Proximus (BE 0202.239.951)",
        args=("0202239951",),
        kwargs={"legal_name": "Proximus"},
        expect_fields=("name", "enterprise_number", "status", "juridical_form"),
        # SKIP without an index (the jar_lithuania shape), never allow_empty.
        # warm_bulk_stores.py downloads the asset first.
        requires_files=("bce_belgium.sqlite",),
        expect_liveness=frozenset({"snapshot"}),
        # Rebuilt monthly by refresh-bce-belgium-index.yml from KBO's monthly
        # full file; seven weeks means a missed run or a missing secret, not
        # a broken source.
        snapshot_max_age_days=49,
        anchor_lei="549300CWRXC5EP004533",
        bods_mapper="map_bce_belgium",
        notes=(
            "The Belgium wiring (29 Oct 2026): a monthly index of the KBO "
            "Open Data full file (active entities only; no owners, officers "
            "or beneficial owners). It recorded nothing at all until Phase "
            "121 — an Ariregister-class defect that would have badged the "
            "data 'Placeholder' the day the source was switched on."
        ),
    ),
    "burtgel_mongolia": _p(
        tier="live",
        subject="Golomt Bank (Mongolia)",
        args=("2075377",),
        anchor_lei="549300QLH7BRA4EIZO16",
        expect_fields=("entity", "relationships"),
        bods_mapper="map_burtgel_mongolia",
        notes=(
            "Golomt Bank's 7-digit register number, which GLEIF files under "
            "RA000454 for its ISSUED LEI: an active company with beneficial "
            "owners, officers and shareholders on file (10 Dec 2026). "
            "``expect_fields`` asserts the relationships, so the register "
            "dropping them from the anonymous tier turns the probe red."
        ),
    ),
}


def configured_credentials() -> dict[str, str]:
    """Every credential the app can see, however it was supplied.

    Resolved through ``Settings`` rather than ``os.environ``, because OpenCheck
    loads ``.env`` from the project root: a key present only there is real as
    far as every adapter is concerned, and reading the raw environment would
    report it "not configured" and skip the source. That is the difference
    between a local run testing nothing and testing everything — CI never sees
    it, since Actions supplies the same names as real environment variables.
    """
    from ..config import get_settings

    settings = get_settings()
    out: dict[str, str] = {}
    for field_name, field in type(settings).model_fields.items():
        alias = field.alias or field_name
        value = getattr(settings, field_name, None)
        if isinstance(value, str) and value.strip():
            out[alias] = value
    return out


def missing_env(probe: SourceProbe, environ: dict[str, str] | None = None) -> tuple[str, ...]:
    """Which of the probe's required settings are absent or blank."""
    available = dict(configured_credentials())
    if environ:
        available.update({k: v for k, v in environ.items() if v and v.strip()})
    return tuple(name for name in probe.requires_env if not available.get(name, "").strip())


#: Why a probe was not exercised. ``credential`` is a missing secret;
#: ``artifact`` is a bulk store or index the adapter reads from disk.
SKIP_CREDENTIAL = "credential"
SKIP_ARTIFACT = "artifact"


def skip_reason(
    probe: SourceProbe,
    root: "Path | None" = None,
    environ: dict[str, str] | None = None,
) -> tuple[str, str] | None:
    """``(kind, reason)`` when this probe cannot be exercised here, else None.

    One implementation, because the weekly sweep and the offline audit have to
    agree about what "not exercised" means: a source the audit silently graded
    as a defect because its index was absent would be a false red, and a source
    the sweep silently graded as healthy because its index was absent is the
    reason this function separates the two kinds — a credential skip and an
    artifact skip are both untested, and the report has to say which.
    """
    from pathlib import Path as _Path

    from ..cache import data_root

    root = root if root is not None else data_root()
    absent_env = missing_env(probe, environ)
    if absent_env:
        label = "not configured" if probe.tier != "inactive" else "env-gated off"
        return SKIP_CREDENTIAL, f"{label}: {', '.join(absent_env)}"

    # A configured path is not a working source.
    credentials = configured_credentials()
    if environ:
        credentials.update({k: v for k, v in environ.items() if v and v.strip()})
    for name in probe.requires_env_files:
        path = (credentials.get(name) or "").strip()
        if path and not _Path(path).expanduser().exists():
            return SKIP_ARTIFACT, f"{name} points at a file that does not exist: {path}"

    absent_files = [p for p in probe.requires_files if not (root / p).exists()]
    if absent_files:
        return SKIP_ARTIFACT, f"required local artifact absent: {', '.join(absent_files)}"
    return None


def key_gated_ids() -> frozenset[str]:
    """Registry ids whose probe needs at least one credential to run."""
    return frozenset(sid for sid, probe in PROBES.items() if probe.requires_env)


#: Guard against a secret quietly disappearing. If more sources skip for want
#: of a credential than this, the sweep fails rather than reporting green over
#: reduced coverage. Lower it deliberately, in the commit that adds the secret.
#:
#: 2026-08-22: every credential is now a repository secret except
#: ``DATA_GOV_IN_API_KEY`` (India MCA, blocked on JanParichay registration), so
#: exactly one source may legitimately skip. Any more means a secret expired or
#: was deleted.
MAX_SKIPPED_FOR_CREDENTIALS = 1

__all__ = [
    "LIVE",
    "LIVE_OR_CACHED",
    "MAX_SKIPPED_FOR_CREDENTIALS",
    "PROBES",
    "SKIP_ARTIFACT",
    "SKIP_CREDENTIAL",
    "SourceProbe",
    "Tier",
    "configured_credentials",
    "key_gated_ids",
    "missing_env",
    "skip_reason",
]
