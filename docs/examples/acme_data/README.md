# Worked example: Acme Company Data

The files `backend/scripts/new_source.py` writes for a fictional provider:

```
python3 scripts/new_source.py acme_data --name "Acme Company Data"
```

Read them beside [adding-a-source.md](../../adding-a-source.md). Paths
below are relative to `backend/`:

| File here | Where the scaffold puts it |
|---|---|
| `opencheck/sources/acme_data.py` | the adapter |
| `opencheck/sources/schemas/acme_data.py` | the bundle schema |
| `opencheck/bods/mappers/acme_data.py` | the BODS mapper |
| `opencheck/routers/hit_builders_excerpt.py` | inserted into `opencheck/routers/hit_builders.py` |
| `tests/test_acme_data.py` | the tests |
| `tests/fixtures/acme_data/company.json` | the fixture: one fictional company, two shareholders |

Acme Company Data, its API at `api.example.com`, the company and its
shareholders are invented. The example is not a registered source: nothing
here is imported by OpenCheck. `backend/tests/test_new_source_scaffold.py`
fails if these files stop matching what the scaffold writes; regenerate them
with `python3 scripts/new_source.py --write-example` from `backend/`.
