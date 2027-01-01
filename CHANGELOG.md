# Changelog for reusers

What a provider running its own OpenCheck instance must know or do when it
upgrades: new and renamed settings, changes to the source contract
(`SourceAdapter`, the `opencheck.sources` entry point, `opencheck.testing`),
new or changed data assets. Written by the stamp from each change's `reuser:`
line, and given a version by the monthly release (`scripts/release.py`).
Everything else that changed is in [docs/status.md](docs/status.md).

## v2027.1.0 (1 Jan 2027)

- Phase 741: The default WIKIDATA_SPARQL_ENDPOINT is now https://query-next.wikidata.org/sparql; an instance that sets the old query.wikidata.org endpoint should change it before Blazegraph is switched off on 30 June 2027.
- Phase 768: Statements gain four optional extension keys (`source.opencheckReadAs`, `source.opencheckSourceAsOf`, `publicationDetails.opencheckVersion` and `publicationDetails.opencheckCommit`); a reader that ignores unknown keys needs no change.
- Phase 770: An instance that moves the AI summary to another model provider must change the data-handling sentences in frontend/src/lib/aiDataNote.ts, which name Anthropic.
- Phase 776: Set `CORPORATION_CANADA_V1_API_KEY` (a free user key for Corporations Canada's Federal Corporation API, separate from `CORPORATIONS_CANADA_API_KEY`) to show individuals with significant control on Canadian federal corporations.
- Phase 797: A new index source, audiencias_argentina, downloads the audiencias-argentina-index release asset at boot (AUDIENCIAS_ARGENTINA_DB_URL; AUDIENCIAS_ARGENTINA_DB_FILE to place it); run refresh-audiencias-argentina-index.yml once to publish it.
- Phase 802: A new index source, grants_canada, downloads the grants-canada-index release asset at boot (GRANTS_CANADA_DB_URL; GRANTS_CANADA_DB_FILE to place it); run refresh-grants-canada-index.yml once to publish it.
- Phase 806: A new index source, fintrac_msb, downloads the fintrac-msb-index release asset at boot (FINTRAC_MSB_DB_URL; FINTRAC_MSB_DB_FILE to place it); run refresh-fintrac-msb-index.yml once to publish it.
- Phase 832: The statementId of an OpenSanctions, EveryPolitician or OpenAleph statement changes once where its name changes; its recordId does not.
- Phase 851: The Render Blueprint turns auto-deploy off (`autoDeployTrigger`) and has a `buildFilter`; set the trigger to `commit` to deploy on every commit, and add any path your own Dockerfile copies.
- Phase 854: On /person-check, birth_year_compatible can now be null, strong is true only when a birth year agrees too, and match_level says what each match rests on; the MCP person check lists the rest under name_only_matches.
- Phase 864: The `STATE_CONTROLLED` signal now needs 50% or a stated control right; smaller and unstated state holdings arrive as the context codes `STATE_SHAREHOLDER` and `STATE_OWNERSHIP_UNSTATED`.
- Phase 868: An instance with OPENCHECK_OPENSANCTIONS_PREFILTER_MODE=shadow now downloads OpenSanctions' 2.6 GB entities file once a day and keeps a further 340 MB (twice that during a rebuild) under OPENCHECK_OPENSANCTIONS_CACHE_DIR.
- Phase 886: The default summary model is now `claude-sonnet-5-6`; set `OPENCHECK_NARRATIVE_MODEL` to keep another one.
- Phase 887: The licence id for UK Companies House data is now `Crown-Copyright` instead of `OGL-3.0`, so update anything that matches on the old id.
- Phase 897: The shared-address counts are a new release asset, address-counts-index, downloaded at boot (ADDRESS_COUNTS_DB_URL; ADDRESS_COUNTS_DB_FILE to place it); run refresh-address-counts.yml once to publish it.
- Phase 902: Set `RPO_SLOVAKIA_DB_FILE` to a path on a persistent disk if you use one; without it the 164 MB index is downloaded to the data folder at start.

## v2026.12.1 (12 December 2026)

Nothing in this release asks anything of a reuser.

## v2026.12.0 (12 December 2026)

The first tagged release. Earlier phases have no reuser lines; these are the
ones that made OpenCheck reusable (the "OpenCheck Out" work), written up by
hand.

- Phase 715: `docs/run-your-own.md` is the setup guide, and `docs/api-keys.md` lists every key, generated from `backend/opencheck/credentials.py`; `.env.example` and `docker-compose.yml` read the same list.
- Phase 717: New settings `OPENCHECK_INSTANCE_NAME` (your instance's name, shown as "<name>, powered by OpenCheck"; never call it OpenCheck) and `OPENCHECK_BLOG`; `GET /instance` describes the instance, and the homepage source count reads it.
- Phase 718: New settings `OPENCHECK_SOURCES_OFF` and `OPENCHECK_SOURCES_ONLY`; the instance's own name is the BODS publisher on the statements it writes.
- Phase 720: `backend/scripts/new_source.py` scaffolds a source; `docs/adding-a-source.md` is the guide and `docs/examples/acme_data/` the worked example.
- Phase 724: A source can be its own package through the `opencheck.sources` entry point (`OPENCHECK_LOAD_PLUGINS`), checked by `opencheck.testing` and `pytest --opencheck-contract`; see `docs/source-plugins.md`.
- Phase 727: `SourceAdapter.proprietary` and `OPENCHECK_SHARE_PROPRIETARY`: a proprietary source stays out of exports, saved reports and AI summaries unless named.
- Phase 732: `SourceAdapter.on_demand` / `call_budget`, `OPENCHECK_ON_DEMAND`, `OPENCHECK_CALL_BUDGETS` and `opencheck.paid_sources` (`charge`, `OrderPending`, the order book); two new degradation reasons, `budget_spent` and `pending`.
- Phase 733: Run a vYYYY.MM.N tag rather than main, read the "For reusers" notes and CHANGELOG.md before upgrading, and declare opencheck_api="1.0" on your SourcePlugin; GET /instance now reports version and source_api_version.
