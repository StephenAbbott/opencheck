# Development notes: opencorporates

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## OpenCorporates is name-gated (the AFPC wrong-company ticket, 17 Nov 2026)

GLEIF's LEI-to-OpenCorporates mapping (`ctx.ocid`) can name another company:
American Foreign Policy Council's `us_dc/L21249` is CONNIE-19 STREET LLC on
OpenCorporates (the collision `dlcp_dc` gates). `OpenCorporatesAdapter` is
`lookup_pass_legal_name`; `fetch(ocid, legal_name=)` refuses a record whose
current, previous and alternative names all disagree with GLEIF's
(`names_agree`; a CJK name on either side never refuses) and returns
`name_mismatch` + `registered_name`, which `_bh_opencorporates_mismatch`
turns into a note card with no identifier. Every re-fetch passes the name
(`_legal_name_kwargs`). The card's summary drops `· <status>` when
OpenCorporates sends `current_status: null`.

## Officers' kind and casing (the companies-as-people ticket, 23 Dec 2026)

`officer.type` is normally empty, so a company officer (a corporate secretary,
an auditor) used to be published as a `person`. With no `type` and no
`date_of_birth`, `names_a_company` now decides; a stated `type` or a birth
date is believed. See `docs/dev-notes/bods-identity.md`, "A company named as
an officer is an entity". `_oc_position` undoes OpenCorporates' ASCII-only
lower-casing of a position ("bÆredygtighedsrevision").
