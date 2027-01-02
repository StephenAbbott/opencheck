# Running your own instance

OpenCheck's code is [MIT-licensed](../LICENSE): anyone may run it, change it
and build on it. This page is for a team that wants to run its own copy — a
company data provider showing its data beside the open registers, a newsroom,
a researcher — and says what to set up, in what order.

Three things to know before you start:

- **It runs with no keys at all.** Every source without its key answers from
  its keyless path or shows a stub card that says so. Add keys one at a time.
- **Call it your own name.** Your instance must not be called OpenCheck.
  "&lt;Your name&gt;, powered by OpenCheck" is fine, with a link back to
  <https://github.com/StephenAbbott/opencheck>. See [Naming](#naming).
- **The data keeps its own licences.** The code is MIT; what the sources
  publish is not. A few sources are non-commercial. See
  [Licences](#licences-when-you-mix-sources).

## 1. Run it on your machine

Docker (needs Docker Compose 2.24 or later):

```bash
git clone https://github.com/StephenAbbott/opencheck.git
cd opencheck
cp .env.example .env          # optional: the stack starts without it
docker compose up --build
```

The site is at <http://localhost:5173> and the API at
<http://localhost:8000/docs>.

Without Docker (Python 3.11+ with [uv](https://docs.astral.sh/uv/), Node 20+):

```bash
cd backend && uv sync && uv run uvicorn opencheck.app:app --reload --port 8000
cd frontend && npm install && npm run dev     # in a second terminal
```

The backend reads `.env` from the repository root itself.

## 2. Choose a profile

Set `OPENCHECK_ALLOW_LIVE=true` in `.env` for any of these: without it every
adapter answers from its stub, whatever keys you have.

| Profile | Keys | What you get |
|---|---|---|
| **Minimal** | none | GLEIF, Wikidata and the keyless registers and bulk indexes (Norway, Estonia, Latvia, Belgium, Japan, New York, Colombia and many more). Enough to see a real lookup end to end. |
| **Open** | the free, self-service keys | Adds UK Companies House, New Zealand, Australia, France (Sirene), Korea, India, Denmark, Croatia, Austria and the rest of the first table in [API keys](api-keys.md). Each takes minutes to get. |
| **Full** | everything in [API keys](api-keys.md) | Adds the sources that need an approval or an agreement (INPI, Zefix, Bolagsverket, Estonia's Riigi Digikeskus), and the paid or restricted ones: OpenSanctions, OpenCorporates and the AI summary. |

[API keys](api-keys.md) lists every key: what it unlocks, whether the source
still answers without it, and where to sign up. It is generated from the code,
so it is complete. Every other setting is in [Configuration](configuration.md).

`/sources` on your instance (and the Sources page) shows which sources are
live and which are answering from stubs.

## 3. The bulk files

Many sources read a local index (a SQLite file) rather than a live API:
the GLEIF mirror, Estonia, Belgium, Japan, Ukraine, Florida and others. Your
instance downloads each one at boot from the published
[GitHub releases](https://github.com/StephenAbbott/opencheck/releases) — the
`*_DB_URL` defaults in `backend/opencheck/config.py`. You may use them. They
are rebuilt on their own schedules, so a fresh instance gets the current copy.

To build your own instead (to control when they change, or to stop depending
on those releases), each index has a builder in `backend/scripts/` and,
mostly, a workflow in `.github/workflows/refresh-*.yml`; point the matching
`*_DB_URL` at your own release. Set `OPENCHECK_WARM_CACHES_ON_START=false` to
skip the boot downloads altogether: each source then falls back to its lazy
path or its note card.

Disk: the GLEIF mirror alone is about 2 GB and several indexes are over
1 GB each; opencheck.world keeps them on a 20 GB persistent disk. Point
`OPENCHECK_DATA_ROOT` and the `*_DB_FILE` settings at a disk that survives a
restart, or every boot downloads them again.

## 4. Deploy it

`render.yaml` is the Blueprint the public site runs on: one Docker web
service that serves both the API and the built frontend, with a persistent
disk. To reuse it:

1. Change the service names and the custom domains.
2. Set `OPENCHECK_INSTANCE_NAME` to your instance's name (see Naming below).
3. Set `OPENCHECK_FRONTEND_ORIGIN`, `OPENCHECK_PUBLIC_API_BASE` and
   `OPENCHECK_CORS_ORIGIN` to your own addresses. Their defaults name
   opencheck.world, and the share cards print the host of
   `OPENCHECK_FRONTEND_ORIGIN`.
4. Leave `OPENCHECK_INDEXNOW_KEY` unset unless you run your own search-engine
   submission.
5. Enter your keys as the dashboard's secret variables.
6. Choose how it deploys. The Blueprint turns Render's auto-deploy off,
   because a service with a disk is down while it restarts; opencheck.world
   deploys from `.github/workflows/deploy.yml` instead. To deploy on every
   commit, set `autoDeployTrigger: commit`. To use the workflow, add your
   service's deploy hook as the repository secret `RENDER_DEPLOY_HOOK_URL` and
   change the service name and health address in
   `backend/scripts/deploy_production.py`.

Two things stay with opencheck.world unless you switch them on:

- **The blog.** `/blog` is OpenCheck's own writing. On a named instance it
  answers 404 and is left out of the header, footer, sitemap, robots.txt and
  llms.txt. Set `OPENCHECK_BLOG=on` to serve it anyway (`off` turns it off on
  any instance; `auto`, the default, keeps it on opencheck.world only).
- **Analytics.** The server-rendered pages count visits only when
  `OPENCHECK_GOATCOUNTER_ENDPOINT` names a GoatCounter site other than
  opencheck.world's. On a named instance the default counts nothing; set
  your own site's endpoint to count. The single-page app's own counter only
  ever runs on opencheck.world.

Any host that runs a Docker image works; `backend/Dockerfile` builds the
image with the frontend inside it.

## Naming

Your instance must not be called OpenCheck, and must not look like
opencheck.world in a way that would let a reader take it for the original:
its findings are yours, from your sources and your configuration.

Do say what it is built on. "&lt;Your name&gt;, powered by OpenCheck", with a
link to the repository, is the form to use.

Set `OPENCHECK_INSTANCE_NAME` and the instance uses it wherever the name
is a brand: the page header and footer, the page titles and the titles in
the link previews, the share cards, and the PDF and Markdown report titles.
The footer adds "&lt;Your name&gt;, powered by OpenCheck" with a link to the
repository, and `llms.txt` is headed the same way. Prose that describes the
software (the about page, the API docs) still says OpenCheck, because it is
about OpenCheck. `GET /instance` returns what the instance says about
itself: its name, the powered-by line, which features are on and how many
sources are registered. The homepage reads its source count from there, so
adding or removing an adapter changes the figure without editing the page.

Your instance's name is also the publisher of the BODS it writes:
`publicationDetails.publisher.name` is your name, and the annotations your
instance adds are created by your name, with your `OPENCHECK_FRONTEND_ORIGIN`
as the address (none while that still says opencheck.world). The software
version is still named in saved reports' `generator` field, because that is
about the code.

## Switching sources off

Every source runs unless you say otherwise. Two settings, each a
comma-separated list of source ids (the `id` of each entry on `GET /sources`
of a default instance):

- `OPENCHECK_SOURCES_OFF` switches the named sources off.
- `OPENCHECK_SOURCES_ONLY` runs only the named sources. Leave it blank to run
  them all.

GLEIF anchors every lookup and cannot be switched off; `OPENCHECK_SOURCES_ONLY`
always keeps it. An id no source has, or `gleif` in `OPENCHECK_SOURCES_OFF`,
stops the instance at start-up rather than being ignored.

A switched-off source is never asked: not in a lookup, a search, a register
hop, the History tab or a person check. It is not listed on the Sources page
or counted on the homepage, and `GET /instance` lists it under
`sources_switched_off`. The Sources page names the sources you switched off,
so a reader can tell "this instance does not ask that source" from "the
source had nothing". Switching off a screen (OpenSanctions, for example)
means your reports raise nothing from it: say so to your readers.

## Licences when you mix sources

- **The code** is MIT. Keep the licence notice.
- **Each source's data** carries its own licence, recorded in the code and
  shown on the Sources page, in every export's `LICENSES.md` and in
  [Licensing](../okf/licensing/matrix.md). Most are open government licences
  or CC BY.
- **Non-commercial sources**: OpenSanctions and EveryPolitician are CC BY-NC
  for anyone without an OpenSanctions commercial licence. A commercial
  instance needs that licence, or should leave `OPENSANCTIONS_API_KEY` unset.
- **Your own data**: if you add a source of your own (see below), its licence
  is yours to state. Mark it proprietary and it stays on your instance
  (next section).

## Your own data in exports

An adapter that sets `proprietary = True` (the scaffold and the example
plugin do) is a proprietary source. Your users see its data everywhere on
your instance: the pages, `/lookup` and the other JSON answers, and the MCP
server's answers. What is left out is every **copy** that leaves the
instance:

- `/export` in every format, and `/export-network` (the FullCheck canvas);
- the PDF, Markdown and discrepancy-note reports, and the ownership worksheet;
- `/batch-export`;
- a saved report, which is a link anyone holding it can read: the source
  is removed before the report is frozen and hashed, so its page, its JSON
  and its exports are all without it;
- the AI summary (`/narrative`), whose evidence goes to an outside model.

MCP's `opencheck_export_bods` and `opencheck_save_report` reach the same
export and save paths, so they leave it out too.

Leaving a source out means its cards, its BODS statements, the
relationships that name a party only it supplied, every risk signal that
comes from it or points at one of its statements, its cross-source links
and its licence notices. The subject profile, the verdict sentence, the
integrated ownership figures and the graph counts are worked out again
from what is left, so none of them repeats what the source said. The copy
says what was left out: `withheld_sources` in the JSON, a `withheld_sources`
entry in a zip's `manifest.json` and a line in its `LICENSES.md`, and an
`X-OpenCheck-Withheld-Sources` header on a single-file download.

To let a proprietary source into these copies, name it:

- `OPENCHECK_SHARE_PROPRIETARY=acme_registry` (comma-separated ids), or
  `all` for every proprietary source.

An id that is not a proprietary source on your instance stops it at
start-up. `GET /instance` lists your proprietary sources under
`proprietary_sources`, each with `in_exports` true or false. The licence
matrix shows each as "Proprietary".

Nothing on opencheck.world is proprietary, so none of this changes it.

## Paid sources

When each request to a source costs you or your customer, three settings
keep the bill in hand. None of them changes anything on opencheck.world.

**Fetched on request.** An adapter that sets `on_demand = True`, or a
source named in `OPENCHECK_ON_DEMAND=acme_registry` (comma-separated
ids), is not asked during a check. The page shows its card with a
**Fetch from …** button, which asks that one source for that one company
(`GET /lookup-source`). Until someone presses it the source is neither
"answered with no record" nor "did not answer": the JSON names it under
`on_demand_sources`, and the MCP summary says it was not asked.

**A call budget.** An adapter's `call_budget = "500/day"` (or
`"10000/month"`, both in UTC), or `OPENCHECK_CALL_BUDGETS=acme_registry=500/day`
(comma-separated, `id=none` lifts an adapter's own cap), limits the
requests your instance makes. The adapter counts each request it actually
sends with `paid_sources.charge()`; a cached answer is free. Past the cap
the source's card says the allowance is used up and the date it starts
again, and the check records a `budget_spent` degradation, so the verdict
never reads as complete. The counts are kept in `call_budgets.sqlite`
under the data root and survive a restart; `GET /instance` shows each
source's `used`, `limit` and `resets_at` under `call_budgets`.

**Reports that take time.** A source that orders a report and collects it
later raises `OrderPending` while it waits. The card shows **Ordered** and
the page asks again when the wait the source gave is over (at most 20
times, then it offers Check again). The order is kept in `orders.sqlite`
under the data root, so it is collected, not placed twice, even after a
restart. [adding-a-source.md](adding-a-source.md#a-paid-api) shows the
adapter side.

An id that the instance does not run, or a budget that does not read as
`<number>/day` or `<number>/month`, stops the app at start-up.

## Adding your own source

Every source is an adapter in `backend/opencheck/sources/` with a mapper to
BODS v0.4 in `backend/opencheck/bods/mappers/`. `scripts/new_source.py`
writes a working adapter, schema, mapper and tests for your API and
registers it; [adding-a-source.md](adding-a-source.md) walks through what
it writes, the three parts you replace and the rules the rest of OpenCheck
relies on, with a worked example in [examples/acme_data/](examples/acme_data/).

Or keep your sources out of OpenCheck's code: publish them as a Python
package with an `opencheck.sources` entry point, install it beside OpenCheck,
and they run with the rest. [source-plugins.md](source-plugins.md) explains
the entry point, the country + number lookup and the contract tests your
package runs, with an example package in
[examples/opencheck-acme-plugin/](examples/opencheck-acme-plugin/).

[provider-showcase.md](provider-showcase.md) shows what the comparison looks
like on three companies, with OpenCorporates standing in for a provider.

## Keeping up with changes

OpenCheck is released once a month, on the 1st, and sometimes in between.
Each release is a git tag named for its date, `vYYYY.MM.N` (`v2026.12.0` is
the first release of December 2026), with a GitHub release beside it. The
tags that start with `v` are code; the other tags (`borme-index`,
`estonia-dataset` and so on) hold data files and are not releases.

1. **Run a tag, not `main`.** `git checkout v2026.12.0`. `main` changes most
   days; a tag does not. `GET /instance` answers with the `version` you are
   running.
2. **Read "For reusers" before you upgrade.** The top of each release's notes,
   and [CHANGELOG.md](../CHANGELOG.md), list what a release asks of you: new
   settings, changed defaults, changes to the source contract. Below that,
   "Settings" lists the environment settings added or removed since the last
   release, and "Source contract" gives the contract's version.
3. **Upgrade one release at a time** if you are several behind, so each
   release's notes still apply.
4. **Run the tests.** `uv run pytest -q` in `backend/`, and your own source
   package's tests with `--opencheck-contract` (see
   [source-plugins.md](source-plugins.md)).

The source contract (what an adapter and a source package may rely on) has
its own version, `SOURCE_API_VERSION`, shown by `GET /instance` as
`source_api_version`. Its minor number goes up when something is added and
its major number when something is removed or changed. A package that
declares `opencheck_api` is refused, with a message saying why, by an
OpenCheck whose contract it does not fit.

For everything that changed, not only what affects you, read
[the development history](status.md).
