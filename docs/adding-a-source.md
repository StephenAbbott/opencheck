# Adding your own source

This guide is for a data provider running its own instance of OpenCheck
([run-your-own.md](run-your-own.md)) that wants its own API to sit beside the
open sources. It covers what one command writes for you, which three parts
you replace with your own API, and the rules the rest of OpenCheck relies on.

A worked example is committed at [examples/acme_data/](examples/acme_data/):
the files the command writes for a fictional "Acme Company Data" API, exactly
as written. `backend/tests/test_new_source_scaffold.py` checks the example
still matches what the command writes, and that a source written by it passes
the whole registry's tests.

To keep your source out of OpenCheck's code altogether, ship it as its own
Python package instead: [source-plugins.md](source-plugins.md).

## 1. Run the scaffold

From `backend/`:

```
python3 scripts/new_source.py acme_data --name "Acme Company Data"
```

That writes five files and registers the source where OpenCheck looks for it. Nothing is
written unless every step succeeds, and `--dry-run` lists the changes
without making them.

| Option | What it sets | Default |
|---|---|---|
| `source_id` | the id used everywhere (letters, digits, underscores) | required |
| `--name` | the name readers see | required |
| `--key-env` | the environment variable holding your API key | `<ID>_API_KEY` |
| `--lookup` | the key a lookup hands you (below) | `lei` |
| `--country` | the country your numbers belong to (with a number key) | none |
| `--ra-codes` | GLEIF registration authority codes that file your numbers | none |
| `--official-register` | mark statements as from an official register | off |
| `--api-base`, `--homepage`, `--license` | written into the adapter | placeholders |

Then:

```
uv run pytest -q tests/test_acme_data.py
uv run python scripts/generate_setup_docs.py     # docs/api-keys.md
uv run python scripts/gen_lineage.py             # frontend/src/lib/lineage.json
uv run python scripts/generate_field_sources_doc.py  # docs/sources-by-country.md
uv run python scripts/generate_okf.py && uv run python scripts/generate_okf_viz.py
uv run python scripts/generate_data_dictionary.py
uv run pytest -q                                 # the whole suite
```

The new source's tests pass against a fixture before you change anything.
The whole suite passes too.

### The files it writes

| File | What it is |
|---|---|
| `opencheck/sources/<id>.py` | the adapter: reads your API, says what it found |
| `opencheck/sources/schemas/<id>.py` | the shape of one bundle, checked on every fetch |
| `opencheck/bods/mappers/<id>.py` | your record → BODS v0.4 statements |
| `tests/test_<id>.py` | nine tests: the three outcomes, the key, the mapper, the hit |
| `tests/fixtures/<id>/company.json` | one fictional company with two shareholders |

### The places it registers the source

`sources/__init__.py` (the registry), `bods/__init__.py` and `bods/mapper.py`
(the mapper's exports), `bods/statements.py` (the name on every statement),
`routers/hit_builders.py` (the result row), `config.py` (the key setting),
`credentials.py` (the row in [api-keys.md](api-keys.md)), `.env.example`,
`sources/probes.py` (the weekly health check), `field_sources.py` (a source
placed in no country) and the homepage's first-paint source count in
`frontend/src/lib/instance.ts`.

## 2. How a lookup reaches your source

Every lookup starts from an LEI and derives other keys from GLEIF's record:
the company's number on its national register, its OpenCorporates id, and
so on. A source names the key it wants, and the lookup calls its `fetch`
with that key's value whenever the key was derived.

**Keyed on the LEI** (`--lookup lei`, the default). Every lookup has an
LEI, so your source is asked every time. Use this when your API takes an
LEI.

**Keyed on a national register number.** Pass the key another source
already derives, with `--country`:

```
python3 scripts/new_source.py acme_gb --name "Acme UK" --lookup gb_coh --country GB
```

`gb_coh` is the UK Companies House number. The scaffold refuses a key no
source derives. Each registration authority code gives one key, so reusing a
register's key means that register's source has to stay switched on: if it
is in `OPENCHECK_SOURCES_OFF`, the key is not derived and your source is
not asked.

**A new key from GLEIF's registration authority codes.** When no source
derives your country's number yet, name the codes GLEIF files it under:

```
python3 scripts/new_source.py acme_xx --name "Acme XX" --lookup xx_number \
    --country XX --ra-codes RA000123
```

Check the codes against real GLEIF records first (`registeredAt.id` on
`lei-records` filtered by `entity.legalAddress.country`), never against the
registration authority list alone.

**One source for many countries' numbers.** A provider that takes
"country + number" for every country it covers ships its source as a package
and sets `lookup_by_registration`: the lookup then hands it the country, the
number as GLEIF files it and every register number OpenCheck derived. See
[source-plugins.md](source-plugins.md) § 2.

## 3. The three parts you replace

The adapter marks them `# --- 1.`, `# --- 2.`, `# --- 3.`.

1. **Your API.** `API_BASE`, the lookup parameter, the URL and the
   headers in `_get`. Keep the key in a header. If your API only accepts it
   in the URL, OpenCheck still scrubs it from errors, but a header is safer.
2. **How a lookup reaches you.** The wiring above. The scaffold writes it.
3. **Reading your API.** `search`, `fetch` and the helpers under them:
   turn your answer into the bundle the mapper reads. Change
   `schemas/<id>.py` to match, then the mapper.

Change the fixture to a real answer from your API (with personal data
replaced), and the tests follow.

## 4. Rules the rest of OpenCheck relies on

**Three outcomes, never two.** `fetch` returns one of:

- a record: `company` set, `is_stub` false;
- no record: `not_found` true, no degradation. The reader sees "answered
  with no record";
- not read: `is_stub` true **and** a `degradation.record(...)` saying why.
  The reader sees "did not answer", and the verdict says the screen is
  incomplete.

A source that cannot reach its API and returns an empty answer with no
degradation tells every reader the company has no record. That is the one
mistake this guide exists to prevent.

**A failure is never cached.** Cache an answer, including "no record" when
your API says so definitively. Never cache a timeout, a 5xx, a 429 or an
unreadable body.

**No key is "not configured".** Without the key the adapter records
`REASON_NOT_CONFIGURED`, so the page says the source is not set up rather
than that it found nothing.

**Never put an exception's text in an answer.** It can carry the request
URL and with it a key. Use `secret_scrub.describe_exception(exc)`, or a
fixed label as the template does.

**Identifiers you publish, nothing else.** `identifiers_of` names what your
record itself states. An identifier there is read as an independent
confirmation by the cross-source reconciler, so never copy the LEI the
lookup started from onto a record that does not carry it.

**Statements from the factories.** Build every statement with
`make_entity_statement`, `make_person_statement` and
`make_relationship_statement`. Reference a party by the `recordId` its
factory returned. Keep `@content_addressed` on the mapper. A country is an
ISO 3166 code or a name alone, never a stand-in, and every identifier has a
scheme. The test suite checks all of this on every statement your mapper
yields.

**Owners are what you say they are.** A shareholder is a `shareholding`.
Set `beneficialOwnershipOrControl` only when your source states that a
party is a beneficial owner. An officer is `seniorManagingOfficial` or
`boardMember`, never ownership.

**The sentence on the row.** `finding_of` is one sentence about what the
record holds. It asserts nothing about risk, and says absence in the same
voice as presence ("no shareholders on file"). The rules are at the top of
`backend/opencheck/findings.py`.

**Provenance.** The template reads your API through `build_client()`,
which records the answer as live. A source that reads a file or an index
records a snapshot with its own date: see "Provenance is checked
behaviourally" in [CLAUDE.md](../CLAUDE.md).

## 5. Your licence, and what leaves your instance

`republish_raw = False` in the template: your raw answers are never shown
in the Data drawer, the JSON API or an export, only the BODS statements and
a notice. Set it to true only if your licence allows that.

Set `license` and `attribution` in `info` to your own terms. A licence
OpenCheck does not recognise reads as "verify before re-use" in every
export's `LICENSES.md`.

`proprietary = True` in the template, too: your data is shown on your
instance's pages, its API and its MCP answers, and left out of every
export, saved report and AI summary, unless you name the source in
`OPENCHECK_SHARE_PROPRIETARY`. The licence matrix reads the source as
"Proprietary". Set it to false only for data anyone may redistribute.
[Running your own instance](run-your-own.md#your-own-data-in-exports)
says exactly what is left out.

### A paid API

Three class attributes and two calls, all in `opencheck.paid_sources`
([run-your-own.md](run-your-own.md#paid-sources) has the settings):

- `on_demand = True`: a check leaves your source out and its card offers
  **Fetch**. Leave it false to ask your source on every check.
- `call_budget = "500/day"` (or `"10000/month"`): the template's `_get`
  already calls `paid_sources.charge(self.id)` after the cache misses and
  before the request. Past the cap it raises `CallBudgetSpent`; let it
  propagate and the card says the allowance is used up and when it starts
  again. Never call `charge()` for a cached answer.
- An API that answers later: keep the order, poll it, and raise
  `OrderPending` while it is not ready.

```python
from .. import paid_sources

async def fetch(self, local_id: str, **_: Any) -> dict[str, Any]:
    cached = self._cache.get_payload(f"{_CACHE_NS}/report/{local_id}", max_age_days=30)
    if cached is not None:
        return cached[0]
    order = paid_sources.open_order(self.id, local_id)
    if order is None:
        paid_sources.charge(self.id)                # placing an order is the billed call
        order_id = await self._place_order(local_id)
        order = paid_sources.place_order(self.id, local_id, order_id)
    report = await self._collect(order.order_id)    # None while it is being prepared
    if report is None:
        raise paid_sources.OrderPending(
            retry_after_s=120, detail="the ownership report has been ordered and is not ready yet"
        )
    paid_sources.close_order(self.id, local_id)
    bundle = self._bundle(local_id, report)
    self._cache.put(f"{_CACHE_NS}/report/{local_id}", bundle)
    return bundle
```

`OrderPending`'s `detail` is shown on the card: say what was ordered, never
the company's name. An order nobody collects within seven days is
forgotten and placed again.

## 6. Keys, health checks and switching sources off

- The key goes in `.env` locally and in your host's environment in
  production, never in the repository. [api-keys.md](api-keys.md) lists it
  once you regenerate it.
- The weekly source-health sweep runs your probe (`sources/probes.py`).
  Replace its subject with a company your API is sure to hold. For the sweep
  to read it in GitHub Actions, add the key as a repository secret **and** a
  `KEY: ${{ secrets.KEY }}` line in the sweep step of
  `.github/workflows/source-health.yml`.
- `OPENCHECK_SOURCES_OFF=opencorporates,…` switches sources off without a
  code change, and `OPENCHECK_SOURCES_ONLY` keeps only those named
  ([run-your-own.md](run-your-own.md)).

## 7. Before you deploy

- `uv run pytest -q` and `uv run python scripts/mypy_ratchet.py` in
  `backend/`.
- Regenerate and commit the OKF bundle, `docs/api-keys.md`,
  `docs/sources-by-country.md`, `frontend/src/lib/lineage.json` and the data
  dictionary (section 1). The new source's OKF concept starts unreviewed:
  [okf-review.md](okf-review.md) says how a person's review is recorded.
- Add a row for the source to [sources.md](sources.md), and name it in
  `README.md` and `ATTRIBUTIONS.md` if your instance publishes those.
