# Shipping a source as its own package

This guide is for a data provider running its own instance of OpenCheck
([run-your-own.md](run-your-own.md)) that wants its API to sit beside the
open sources **without editing OpenCheck**. You publish a Python package that
declares one entry point. Install it next to OpenCheck and the source is
there: the lookup calls it, its records become BODS statements, its card shows
on the page, and the Sources page and `GET /instance` name it.

When you would rather change OpenCheck itself, [adding-a-source.md](adding-a-source.md)
covers the scaffold that writes a source into the repository. The two produce
the same kind of source; a package keeps your code, and your merges from
`main`, separate.

A worked example is committed at
[examples/opencheck-acme-plugin/](examples/opencheck-acme-plugin/): a
fictional "Acme Registry Data" API that answers on a country and a register
number for five countries. Copy the folder to start your own.

## 1. The entry point

In your package's `pyproject.toml`:

```toml
[project.entry-points."opencheck.sources"]
acme_registry = "opencheck_acme:plugin"
```

The name on the left is the source id. The value names a `SourcePlugin`, or a
function that returns one:

```python
from opencheck.plugins import SourcePlugin

plugin = SourcePlugin(
    adapter=AcmeRegistryAdapter(),
    mapper=map_acme_registry,
    hit_builder=build_hit,
    display_name="Acme Registry Data",
    official_register=False,
    probe=SourceProbe(...),          # for the weekly source-health sweep
    sample_bundle=sample_bundle,     # one fetch result, for the contract tests
    sample_local_id="GB:00102498",   # the id that fetched it
    opencheck_api="1.0",             # the source contract you were built for
)
```

| Field | What it is |
|---|---|
| `adapter` | a `SourceAdapter` subclass: `id`, `info`, `search`, `fetch` |
| `mapper` | turns one `fetch` result into BODS v0.4 statements |
| `hit_builder` | `(fetch result, local id, lookup context) -> SourceHit`, the card |
| `display_name` | the name readers see, and every statement's `source.description` |
| `official_register` | `True` only if you are the official register; statements then carry `officialRegister` |
| `probe` | optional; how the source-health sweep exercises you |
| `sample_bundle`, `sample_local_id` | what the contract tests run your mapper and card on |
| `opencheck_api` | the source contract version you were built for, such as `"1.0"` |

The adapter's `id` must equal the entry-point name. Build statements with
OpenCheck's factories (`make_entity_statement`, `make_person_statement`,
`make_relationship_statement`) and `_source_block`; OpenCheck makes your
statement ids name their content whether or not you add the decorator.

`opencheck_api` is the version of the source contract (everything named in
this guide that your package relies on) you built and tested against.
`GET /instance` gives the running one as `source_api_version`, and
`opencheck.plugins.SOURCE_API_VERSION` holds it. OpenCheck refuses to load a
package built for another major version, or for a later minor version than it
runs, and says which in the log and the contract tests. A package that leaves
`opencheck_api` blank still loads, with a warning. When a release changes the
contract, its notes say so under "Source contract" (see
[run-your-own.md](run-your-own.md#keeping-up-with-changes)).

## 2. How a lookup reaches you

You choose one of two ways, both declared on the adapter class.

**By country and register number, for any country you cover.** Most
commercial providers answer on "country + company number". Set:

```python
class AcmeRegistryAdapter(SourceAdapter):
    lookup_by_registration = True
    registration_countries = frozenset({"DE", "FR", "GB", "IE", "NL"})
    lookup_pass_legal_name = True   # optional: GLEIF's legal name too
```

When the company's LEI record names a register number in a country you
cover, the lookup calls:

```python
await adapter.fetch(
    "GB:102498",                 # key.local_id
    registration=key,            # a RegistrationKey
    legal_name="BP P.L.C.",      # only with lookup_pass_legal_name
)
```

`RegistrationKey` carries `country`, `number` (as GLEIF files it),
`subdivision` (`US-DE`), `ra_code`, `lei`, `legal_name`, and `derived`:
every register number OpenCheck has worked out for the company, under its
usual keys (`gb_coh` for Companies House, `fr_siren`, …).
`key.derived_value("gb_coh")` reads one. Use the derived number where your
API wants a tidied form; use `number` otherwise.

`fetch` must also work **without** `registration=`, from the local id alone,
because the source's Data drawer and per-source retry call it that way.
`parse_registration_local_id("GB:102498")` gives back `("GB", "102498")`.

**By LEI or one country's number.** The same `lookup_derivers` the built-in
adapters use (see [adding-a-source.md](adding-a-source.md) § 2). Your hit
builder is then the plugin's `hit_builder`, not a `_bh_<id>` function.

A source that is neither is still searchable by name; the lookup does not call
it.

## 3. Three answers, said three ways

`fetch` returns one of:

- **a record**, `is_stub: False`;
- **no record** (your API said so, for example a 404): `is_stub: False`,
  `not_found: True`, and nothing mapped. Remember it with the
  cache's `put_absent` so the next lookup does not ask again;
- **no answer** (an outage, a rate limit, no key): record a degradation
  (`degradation.record(...)`, reason from its vocabulary) and return a stub.
  Never cache a failure; never describe it as "no record".

**Set `is_stub=False` on every real `SourceHit`**, the card and the search
results alike: the field defaults to `True`, and a card left as a stub reads
"Placeholder data".

## 4. Keys and settings

Read your API key with `opencheck.plugins.plugin_setting("ACME_REGISTRY_API_KEY")`.
It reads the environment and the instance's `.env` files, as OpenCheck's own
settings do. Name it in `info.requires_api_key` / the probe's `requires_env`.
Send it in a header; if your API wants it in the URL, OpenCheck scrubs it from
errors, but a header is safer. Never put `str(exc)` in a bundle or a response;
use `opencheck.secret_scrub.describe_exception(exc)`.

## 5. The contract tests

OpenCheck installs a pytest plugin. In your package's tests:

```python
from opencheck.testing import SourceContract
from opencheck_acme import plugin

class TestAcmeContract(SourceContract):
    plugin = plugin
```

That runs six checks, offline (any network call fails the check):

| Check | What it asks |
|---|---|
| `well_formed` | the plugin's fields, ids and licence are filled in |
| `offline_search` | search with live calls off returns without the network |
| `offline_fetch` | fetch with live calls off returns a stub that maps to nothing |
| `mapper` | the sample maps to valid BODS v0.4, with your name and id on every statement, ISO jurisdictions, valid address types and annotation pointers, and current statement ids |
| `hit_builder` | the sample makes a card with your id, the sample id, a finding sentence, and not a stub |
| `registration` | with `lookup_by_registration`, `fetch` takes `registration=` and the sample id parses |

Or, against whatever plugins are installed, from any directory:

```
pytest --opencheck-contract                         # every installed plugin
pytest --opencheck-contract --opencheck-source acme_registry
```

Run your own tests too: the example's `tests/test_acme.py` mocks the API with
respx for a record, a 404 and a 503.

## 6. Installing and running it

From OpenCheck's `backend/`:

```
uv pip install -e ../path/to/your-package     # or from your package index
uv run uvicorn opencheck.app:app --port 8000
```

`GET /instance` lists it under `source_plugins` with the package and version.
Things to know:

- **A plugin that cannot load stops the app**, with the reason. So does an id
  OpenCheck already uses, or two packages declaring one id.
- `OPENCHECK_LOAD_PLUGINS=0` turns discovery off. OpenCheck's own test suite
  sets it, so an installed plugin never changes OpenCheck's test results.
- `OPENCHECK_SOURCES_OFF=acme_registry` switches it off like any source.
- **Set `proprietary = True` on the adapter** if your data is not for passing
  on. It is then left out of every export, saved report and AI summary
  unless `OPENCHECK_SHARE_PROPRIETARY` names it
  ([run-your-own.md](run-your-own.md#your-own-data-in-exports)). The contract's
  first check fails a plugin whose licence is "Proprietary" without it.
- For the weekly source-health sweep, add your key as a repository secret
  **and** pass it in the sweep step's `env` in `.github/workflows/source-health.yml`.

## Paid APIs

A plugin's adapter uses the same `on_demand`, `call_budget` and
`opencheck.paid_sources` calls as a source in OpenCheck's own tree: see
[adding-a-source.md](adding-a-source.md#a-paid-api). The example package
sets `call_budget = "500/day"` and counts each request in `_get`.

## What is not covered yet

- **Lookups anchored on a register number with no LEI** (`/lookup-register`)
  do not call a plugin.
- The generated docs (`docs/api-keys.md`, the OKF bundle) describe
  OpenCheck's own sources only.
