# opencheck-acme-plugin

An example OpenCheck source plugin. "Acme Registry Data" is fictional: a
company-records API that answers on a country and a register number for
Germany, France, the United Kingdom, Ireland and the Netherlands. Copy this
folder to start your own package; the guide is
[docs/source-plugins.md](../../source-plugins.md).

| File | What it holds |
|---|---|
| `pyproject.toml` | the `opencheck.sources` entry point |
| `opencheck_acme/__init__.py` | the `SourcePlugin` |
| `opencheck_acme/adapter.py` | search and fetch against the API (replace with yours) |
| `opencheck_acme/mapper.py` | the API's record as BODS v0.4 statements |
| `opencheck_acme/hits.py` | the card on the results page |
| `opencheck_acme/fixtures/company.json` | one record, for the tests |
| `tests/` | the contract tests and the adapter's own tests |

Install it beside OpenCheck and run its tests, from OpenCheck's `backend/`:

```
uv pip install -e ../docs/examples/opencheck-acme-plugin
cd ../docs/examples/opencheck-acme-plugin && ../../../backend/.venv/bin/python -m pytest -q
```

It needs `ACME_REGISTRY_API_KEY` to call the (imaginary) API; without it the
source answers "not configured" and the lookup carries on. OpenCheck's own
tests check this package passes its tests (`backend/tests/test_source_plugins.py`).
