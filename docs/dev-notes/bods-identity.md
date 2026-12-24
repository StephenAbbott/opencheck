# Development notes: bods identity

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## A relationship names its parties by recordId — resolve, never compare (Phase 210)

BODS v0.4: `subject` / `interestedParty` hold the party's **recordId**. Every
OpenCheck mapper sets `statementId == recordId` for entities and people, so for
207 phases every consumer keyed its lookups on `statementId` and happened to
work. The OECD's MEIP statements (Phase 208) are the first with a hash
`statementId`, a `meip-entity-N` `recordId` and — on **every** statement — a
`declarationSubject` naming the group *head*. First production lookup: A/S
Norske Shell and SHELL PLC drew as two unlinked nodes.

- **One resolver each side:** `backend/opencheck/bods/refs.py`
  (`party_ref`, `statement_index`, `resolver`) and `frontend/src/lib/bodsRefs.ts`
  (`partyRef`, `refIndex`, `resolveRef`). They map any spelling — statementId,
  recordId, bare string or legacy `describedBy*` wrapper — to the
  **statementId** every index in the codebase is keyed on. Unknown references
  come back unchanged so a dangling edge still reads as dangling. **Never
  compare a relationship reference against a statementId set directly** —
  resolve it first.
- **Tier order is strict and matters:** statementId > recordId, and nothing
  else. Until the declaration-subject phase `declarationSubject` was a third
  tier — it names *another* statement (the network's subject), so in a bundle
  without the subject's own statement it pointed the subject's id at whichever
  party came first. See "declarationSubject names the network's subject" below.
- Wired into: `risk.py` (`_relationship_endpoints(stmt, resolve)` — all four
  loops build `_resolve = _refs_resolver(bods)`), the PDF/Markdown report
  `by_id`, `narrative/packet.py`, the Senzing / Neo4j / FtM exports, and on the
  frontend `bodsGraph.ts` (graph + tree), `reconcile.ts`, `backgroundCheck.ts`
  and `SourceBucketCard`'s statement lookup. `bods/rdf.py` was already right
  (it links on recordId, as the standard does) and `bods/validator.py` already
  accepted both. Regression: `tests/test_bods_refs.py` and
  `src/lib/bodsRefs.test.ts`, both on a bundle in the OECD's exact shape.

---

## `declarationSubject` names the network's subject (the declaration-subject phase)

BODS v0.4: `declarationSubject` is "a recordId value for the subject of a
beneficial ownership network", and every statement about a declared network
"MUST contain the subject's recordId as its declarationSubject". Until this
phase every OpenCheck entity and person statement carried **its own**
recordId there and a relationship its *immediate* subject's — the Ørsted
lookup of 22 Oct 2026 showed a Wikidata party with `statementId == recordId
== declarationSubject`. Stephen's decision (23 Oct 2026): **per source** —
each source bundle's statements name *that source's own* subject record, so a
bundle read alone is a declared network in its own right. Things that will be
re-derived otherwise:

- **The factories still default to self.** `make_entity_statement` /
  `make_person_statement` write the party's own recordId, a relationship its
  immediate subject's; the value is stamped *after* mapping by
  `bods/declaration.py`, never by a mapper. A new mapper needs nothing.
- **Two passes, one rule.** `stamp_bundle` runs where one source's bundle is
  mapped — `/deepen`, `_safe_deepen`, the FullCheck register hop
  (`routers/expand.py`), the subsidiary network — and finds the subject by
  `find_subject`: the lookup's subject reference (`_safe_deepen(subject=…)`,
  an LEI or Phase 290's `SCHEME:id`) → an entity statement carrying the
  adapter's `hit_id` as an identifier (a register bundle carries no LEI, and
  `/deepen` knows only the hit id) → the only entity in the bundle → the one
  entity every relationship names as its subject, itself no interested party
  (`relationships` — an LEI-keyed bundle that asserts no LEI: `cac_nigeria`,
  `eiti_bo`, `eiti_soe` on `/deepen`) → nothing.
  `stamp_merged` then runs over the merged lookup bundle, where
  `subject_statements`' referent group names every source's subject at once,
  and restamps each source's statements to its own member. Both work on
  copies and leave another publisher's statements alone (`VERBATIM_SOURCES`,
  Open Ownership's stored bundles).
- **A miss is loud, never invented.** An unresolved bundle keeps the factory
  default and is counted on `/signalstats` → `declaration_subject` by
  `source_id|outcome` (`bods.declaration.OUTCOMES`: `ref`, `hit_id`,
  `single`, `relationships`, `unresolved`). The weekly BODS quality sweep fails
  `declaration_subject_not_subject` on a value naming no party, a source whose
  statements name more than one subject, or a subject that does not name
  itself.
- **The merged pass reaches the response through an event** (26 Oct 2026,
  the BODS quality sweep). `/lookup`, the exports and saved reports are folded
  from `deepen_result` payloads, which carry the first pass only; until this
  fix `stamp_merged`'s output stayed inside the pipeline. The pipeline yields
  `declaration_subjects` (`network_subjects`: source key → subject
  `recordId`) and `fold_lookup_events` applies it with
  `apply_network_subjects`; a run recorded before the event folds as it did.
  Anything new that changes statements after the deepen pass needs its own
  event, the listing / integrated-ownership pattern.
- **The resolver has no `declarationSubject` tier.** Nothing references a
  party by it (v0.4 references by recordId; OpenCheck's own by statementId,
  equal for now). `test_frontend_parity.py` pins two tiers.
- **The frontend's `reconcileBods`** carries the members' declaration onto a
  merged statement and remaps every party's to the subject's canonical id.
- **The resolver keeps two tiers and no `declarationSubject` alias**
  (Stephen, 23 Oct 2026, after a challenge): the BODS MUST is about what a
  statement *contains*, which the stamp satisfies; a lookup path by
  `declarationSubject` would point a chain's middle company at the subject.
- **A source's several records of the subject fold onto one** (the
  one-subject-per-source follow-up, 24 Oct 2026). OpenAleph returned three
  PSC-derived records of Ørsted, each its own bundle; `stamp_merged` only
  folds members of the subject's referent group, and `REG-DK 36213728`
  never joined GLEIF's `DK-CVR 36213728`. `reconcile._identifier_keys` /
  `identKeys` now give a `REG-<country>` identifier the `JUR:<country>:`
  key (the statement's own jurisdiction, where present, must agree) — the
  reading `subject_keys` has had since Phase 290. A source naming more than
  one subject in a merged bundle is a referent-join gap, not a sweep rule to
  relax.

## A `statementId` names its content; a `recordId` names the record (the content-addressed phase)

Phase B of the record-id ticket. BODS v0.4: a `statementId` is unique per
statement, a `recordId` stable across a record's versions. Until this phase
every OpenCheck entity and person had the two equal, so a changed record kept
its id. Stephen's decisions (23 Oct 2026): hash `recordDetails` +
`recordStatus`; exclude annotations, `statementDate` and `retrievedAt`;
relationships-by-recordId first as its own PR; the minimal FullCheck remap
(the structured one is its own ticket); one curated-narrative regeneration
after deploy. Things that will be re-derived otherwise:

- **`recordId` is unchanged** — `_stable_id(source, kind, local_id)` — so
  every key in the codebase still works. **`statementId` =
  `content_statement_id(recordId, recordDetails, recordStatus)`** =
  `_stable_id(recordId, "content", sha256[:16])`; `publicListing` is left
  out of the digest because the listing is stamped after the sources settle
  and the node must keep its id. A relationship's id follows the same rule
  (the old closed-variant salt is gone). `refresh_statement_id(stmt)`
  recomputes it in place; `stale_statement_id(stmt)` says whether it needs
  to. Another publisher's statements (no `opencheck-` recordId: MEIP, Open
  Ownership's bundles, `_oo_republish`) are never touched.
- **Every `map_*` is `@content_addressed`** (`bods/statements.py`). A mapper
  that edits a statement after the factory — `apply_register_status`, a
  legal-form label, an industry code, the Estonian prefix strip — would
  leave a stale id, so the decorator recomputes it as each statement leaves
  the mapper; generators stay generators (the Phase 314 scope rule holds).
  A new mapper takes the decorator on its `def map_<source>` line;
  `test_content_addressed_statement_id.py` fails on a registered one without
  it. `apply_register_status` and `classify_government_entities` refresh in
  place too, for callers outside a mapper.
- **Three guards**: the conftest mapper guard (`_entity_subtype_guard`)
  fails a yielded statement whose id is stale; the weekly BODS quality sweep
  has `stale_statement_id`; `unique_statements` dedupes entities and people
  on `recordId` (the later reading of one record wins) and relationships on
  `statementId` (a closed version beside an open one is two statements).
- **References are recordIds, everywhere.** Every mapper passes
  `x["recordId"]` to `make_relationship_statement`; the risk engine's
  predicted ids (`risk.py`'s FtM subject-level signals via `_ftm_record_id`,
  the GLEIF exception bridges, `expand.py`'s GLEIF subject) are recordIds.
  **`bods/refs.py::resolve_signal_references`** maps every evidence reference
  (`SIGNAL_REFERENCE_FIELDS`: `statement_id`, `subject_statement_id(s)`,
  `matches[]`, `jurisdictions[]`, `longest_path`,
  `ended_relationship_statement_ids`, and since 25 Oct 2026
  `RECORD_CONSISTENCY`'s `subject_statements` and the GLEIF exception
  signals' `exceptions[]` — both found by a production sweep of every
  id-bearing evidence key; name a new one here) to statementIds through the Phase 210
  resolver. It runs inside `_merge_signals(..., bods=)` — both lookup
  pipelines, `/report`, the FullCheck hop — and on `/deepen`. A signal
  built elsewhere must go through it before a consumer keys on it. Before
  this phase the FtM path predicted `_stable_id(source, hit_id)`, a two-part
  id no mapper wrote, so SANCTIONED/PEP evidence never found its node.
- **A test that compares two mappings of one record compares minus
  `statementId`** when their content differs (the GLEIF mirror-vs-live test:
  trimmed identifiers move the id). A test that keys the engine's output —
  `former_party_ids`, `officer_only_entity_ids`, `check_unreferenced_entities`
  — reads statementIds; a test that builds a reference passes a recordId.
- **FullCheck's `_anchor_replacements` rewrites both ids** of each subject
  statement onto the anchor (a statementId on the canvas); the hop's edges
  carry recordIds, the node is keyed on the statementId. The table is applied
  **field by field** since the structured-remap phase (24 Oct 2026):
  `refs.remap_statement_references` (`STATEMENT_REFERENCE_FIELDS` —
  `statementId`, `recordId`, `declarationSubject`, the party references in
  either spelling, `componentRecords`) and `refs.remap_signal_references`
  (the `SIGNAL_REFERENCE_FIELDS` **plus** any `statement_id` /
  `…statement_ids` key at any depth of `evidence` — the risk engine nests
  ids in `state_holdings[].parties[]` and `elements[].statement_ids`). Free
  text — an annotation sentence, `details`, a signal `summary` — is never
  read; the `json.dumps().replace()` it replaced rewrote every occurrence. A
  new evidence shape that holds ids under some other key name needs a name
  in `SIGNAL_REFERENCE_FIELDS`; `test_expand_structured_remap.py` pins both
  lists. The collapsed statement's `recordId` is rewritten to the anchor's
  *statementId* on purpose (Stephen): the resolver takes it at tier 1 and
  the canvas drops the statement as a duplicate of the anchor's.
- **After deploy**: Ørsted's QuickCheck shows `statementId ≠ recordId` on
  every OpenCheck statement and badges on OpenSanctions subject nodes;
  regenerate the six curated narratives once.

## ISO 5009 role codes go on the interest, never the person (the ISO 5009 roles ticket, 13 Nov 2026)

`bods/oor.py`, `data/oor_codes.json` (GLEIF list 1.0.0, rebuilt by
`scripts/build_oor_codes.py`), `tests/test_oor_codes.py`. Things that will be
re-derived otherwise:

- **A code is a role in one legal form**, not in a country: "Director" is
  `UDU176` under ELF `H0PO` (UK Ltd), `VXSNEB` under `B6ES` (PLC). Coding a
  role needs the company's ELF, so each source maps the register's own type
  to ELF (`CH_TYPE_ELF`, `EE_FORM_ELF`, `NZ_TYPE_ELF`, …) rather than relying
  on GLEIF.
- **On the interest, as `officialOrganizationalRole`** (`scheme`, `code`,
  `name`, `legalForm`), registered in `data_dictionary.EXTENSIONS`. Never in
  a person's `identifiers` (Stephen): a shared code would merge every holder
  as one person, `make_person_statement` moves it to an annotation anyway,
  and one person holds different roles at different companies.
- **Only from a reviewed table** `{(ELF, register role): code}` beside the
  mapper (`CH_OOR`, `EE_OOR`, `NZ_OOR`, …); `role_object` raises on a code the
  list lacks or files under another ELF, and the test checks every entry's
  country. No match is no code, never a guess. A corporate PSC (a relevant
  legal entity) and an Estonian AS chair (the list does not say which board)
  are left uncoded on purpose.
- **Eight sources** (the second round, 14 Nov 2026): Companies House,
  Estonia, New Zealand, then Norway AS (`NO_OOR`), France SAS 5710 and SARL
  5499 (`FR_OOR`, read from the RNE's `formeJuridique`), Austria GmbH / KG /
  Privatstiftung (`AT_OOR` — the extract carries no legal form, so
  `at_company_elf` reads the name's form words, KG first), Canada's federal
  Acts (`CA_OOR`, keyed on the governing Act) and New York domestic business
  corporations' CEO (`NY_OOR`, the list's one subdivision-scoped table:
  `TABLES` carries the subdivision). Left uncoded on purpose: SASU and EURL
  (no ELF of their own), the French SA (ISO 5009 files its roles under QVPB,
  INSEE's SA categories have other ELFs), Austrian chairs and Prokuristen, a
  CAC suppléant, a brreg nestleder, a foreign NY corporation's CEO. The INPI
  BO skip is untouched — a code is only added to a row already output.
- Adding a source: a table, the ELF map, a `mark_role(interest, TABLE, elf,
  role)` where the interest is built, and a row in `TABLES` in the test. The
  survey with per-source match-rate estimates is on the Notion ticket.

## The subsidiary network's BODS, and person identifiers (Phase 255)

`opencheck/subsidiaries.py` + `bods/mapper.py::map_gleif_subsidiaries`, from a
five-network check on 28 Sept 2026 (Shell, Unilever, Quantexa, Moody's, Novo
Nordisk — the Notion ticket *Improve quality of OpenCheck subsidiaries data*).
Things that will be re-derived otherwise:

- **One relationship per parent–child pair.** A child that is both a direct
  and an ultimate child gets one `direct` statement whose details end
  `; also its ultimate consolidating parent` — `ALSO_ULTIMATE` in
  `frontend/src/lib/bodsGraph.ts`, which the graph reads to label the edge
  "Consolidates (accounting), direct and ultimate parent"; `test_subsidiaries_phase255.py` fails if the
  two drift. It used to be two statements (221 of 541 were that duplicate).
- **Ultimate-only children get their path.** Their direct parent comes from
  the Golden Copy store first (`_store_direct_parents`, free), then from live
  `/direct-parent-relationship` — at most `_PARENT_LOOKUP_CAP` (25) calls,
  stopping at the first refusal. A parent in the network gets a `child →
  parent` direct edge (local id `{parent}:direct-child:{child}`, the id the
  parent's own network gives it) beside the indirect edge to the head, which
  the graph's rule C hides. A parent outside the network (often a lapsed LEI
  of a merged holding company — Unilever N.V., BG Group) is named in a
  `commenting` annotation on the indirect edge, never drawn.
- **Dates come from GLEIF's relationship records** (`/{kind}-child-relationships`,
  paged like the children): `statementDate` = the RR registration's
  `lastUpdateDate`, interest `startDate`/`endDate` = `RELATIONSHIP_PERIOD`.
- **Children first, enrichment after.** The children calls run alone, then the
  RR calls, then the parent lookups — a Phase 234 discretionary budget spent on
  dates must never cost the network. Enrichment that is refused leaves the
  network whole: it is cached (`complete`) but flagged `enriched: false` and
  trusted for an hour, not a week. A childless network asks for no RR records.
  The cache `shape` is 2; older entries are rebuilt.
- `/subsidiaries` gains `countries` (the jurisdictions rolled up to ISO
  3166-1). The lookup's GLEIF direct children are paged (10 × 100): Shell's
  export lost 5 of 105 to the old single page.
- **Every GLEIF entity statement** with a non-ISSUED LEI carries the Phase 242
  sentence as a `commenting` annotation ("…the status of the LEI record, not
  of the company"); the legal-form label falls back to `legalForm.other` for
  ELF `9999`; nine RA codes with org-id codes and no adapter (MY-SSM, PH-SEC,
  IT-RI, IL-ROC, PA-PRP, LK-DRC, PK-SEC, JP-JCN, MX-RFC) joined
  `_GLEIF_RA_TO_ORG_ID` — no adapter claims them, so no register hop follows.
  The adapter schemes that are not org-id codes (CA-CORP, BR-RFB, SK-RPO,
  RO-ONRC, HK-BRN, US-DE) were left alone: each is a both-sides decision.
  Phase 257 renamed the first three (see below); the other three stay, because
  no org-id code fits the number OpenCheck holds.
- **A person's non-document identifiers are annotations.** BODS keeps
  `personStatement.identifiers` for `{ISO3}-{PASSPORT|TAXID|IDCARD}`;
  `make_person_statement` moves anything else (Wikidata Q-ids, OpenSanctions /
  OpenAleph record ids, SEC CIKs, register person keys) into an `identifying`
  annotation written by `annotations.person_identifier_note` in one fixed
  sentence shape, read back by `person_identifiers_from_annotations` (the FtM
  and Senzing exports) and `personIdentifierNotes` in `lib/annotations.ts`
  (BackgroundCheck grouping, on the same `scheme:id` key). **Read person
  identifiers through those helpers, never `rd.identifiers` alone.**
  Phase 256: the sentence is `Identifier <id> (scheme <SCHEME>; <schemeName>).
  BODS keeps …` (the Phase 255 `<schemeName> identifier <id> (scheme …)` shape
  read "Wikidata Q identifier identifier Q…" and is still parsed, for saved
  reports). A personal tax number filed under an organisation-style scheme is
  rewritten and **kept** in `identifiers` — `annotations.PERSON_TAXID_SCHEMES`,
  today `RU-INN` (12 digits only; 10 is a company's) → `RUS-TAXID`.
- A listing's `operatingMarketIdentifierCode` comes from `listing.OPERATING_MIC`
  (the segment MICs in `VENUES`, from ISO 10383; every other venue MIC is its
  own operating MIC). A venue added to `VENUES` that is a segment MIC needs
  its entry there, or BODS gets the wrong operating MIC.
- **A partial `foundingDate`/`dissolutionDate` is left out**, never completed:
  `make_entity_statement` drops a year or year-month and records the source's
  words in a `transformation` annotation; `annotations.dropped_partial_date`
  reads it back (the consistency check compares at the coarser precision, as
  before). A datetime is cut to its date.
- Annotations that describe a whole statement target `/recordDetails`, never
  `/` (libcove: `annotation_statement_pointer_target_invalid`).
- `map_meip` orders the OECD's statements parties-first; ids unchanged.
- **MCP**: `opencheck_subsidiaries(lei, format, include_declared)` serves
  `/subsidiaries` (optionally the MEIP / EITI / GEM lists, apart and not BODS),
  and `opencheck_export_bods(include_subsidiaries=True)` runs the
  `/export?subsidiaries=true` merge. Default tier, like the REST route.

---

## The output data dictionary is generated, and a new output key must be described (the data-dictionary ticket)

`opencheck/data_dictionary.py` renders `docs/data-dictionary.md`;
`scripts/generate_data_dictionary.py --check` runs in the drift-checks
workflow beside the OKF check. Things that will be re-derived otherwise:

- **Do not hand-edit `docs/data-dictionary.md`.** Regenerate it
  (`uv run python scripts/generate_data_dictionary.py` from `backend/`)
  after any change to a response model, `RiskSignal` / `DegradedSource`, a
  degradation reason or check label, an export writer, an MCP tool's return
  dict or the registries below — CI fails on a stale file.
- **A field's words live beside the field.** The API tables are read from
  the source with `ast`: `Field(description=)` first, else the `#:` (or `#`)
  comment block directly above the field. Models in
  `data_dictionary.STRICT_MODELS` must describe every field
  (`test_data_dictionary.py`); a new model in a documented router renders
  with whatever comments it has — add it to `API_MODELS` and, once every
  field is described, to the strict set.
- **Any key the BODS v0.4 schema does not define is an extension, and is
  registered in `EXTENSIONS`** (where it sits, what it means, an example,
  where it came from) before it ships — prefix or no prefix. The conftest
  mapper guard reads every yielded statement against the vendored schema
  (`tests/_bods_schema_keys.py::non_schema_keys`: `$ref` by `$id` URN,
  combinators and `then`/`else` flattened, the union of what BODS allows at
  each place) and fails a key nothing registers; a string literal starting
  `opencheck` anywhere in the package fails the suite too. Until the
  post-deploy check of 4 Nov 2026 the guard read the prefix only, and
  production carried `legalFormLabel`, `primaryIndustryCode`, `formerName`,
  `identityVerification` and `companiesHouseFiling` undocumented, plus the
  Slovak PEP's `politicalExposure.details.type` (not a v0.4 field — now a
  `reason`). **`sample_bundle()` carries every registered extension**
  (`test_the_sample_bundle_carries_every_registered_extension`), built with
  the real helpers that write each one, so a new extension needs a line
  there too. **The motivation table is checked against the code**:
  `motivations_written()` scans the package for the motivations it writes,
  and `MOTIVATION_WORDS` must say `NOT_WRITTEN` for exactly the others.
- **A new export column or row key needs a sentence in
  `COLUMN_DESCRIPTIONS`** — the bods-gql dataclasses, `batch.CSV_COLUMNS`,
  and the Senzing / FtM / AML AI keys the writers produce for
  `sample_bundle()`. An undescribed one is `UndescribedColumnError`, never a
  blank row. A key a writer stops producing is simply no longer rendered.
- **The CSV, BigQuery and AML AI zips carry `DATA-DICTIONARY.md`**
  (`render_zip_dictionary(family)`), and `LICENSES.md` links the page; both
  read the same descriptions, so there is nothing to keep in step.
- MCP keys are harvested from the tool bodies (`_KeyHarvester`: a returned
  dict literal, a name assigned one plus `name["k"] = …` / `.update({…})`,
  and one hop into `mcp.shaping` or `owners`). A tool whose answer is a
  model dump the harvester cannot follow gets a sentence in
  `MCP_RESPONSE_NOTES` instead of a key list.

## A statement names its source by id, and a miss is loud (Phase 267)

`opencheck/bods/source_ids.py`. Every licence decision about a statement —
RDF `bods:license`, Senzing `DATA_LICENSE` / `ATTRIBUTION`, a FullCheck
network's `contributing_source_ids` and `LICENSES.md` — needs the adapter id
behind it. Until Phase 267 it was recovered by matching `source.description`
(a display name) back against the registry, and a miss returned an empty set
with no trace. It missed on every OECD-UNSD MEIP statement (Shell's export on
30 Sept 2026 shipped one Senzing record without a licence), and any edit to a
display name in `SOURCE_NAMES` would have orphaned every statement already
stamped. Things that will be re-derived otherwise:

- **`_source_block` writes `opencheckSourceId`** beside `description`. It is a
  BODS extension field: v0.4's Source object is open, and libcovebods lists it
  among additional fields, not errors (Stephen, 30 Sept 2026 — chosen over an
  annotation per statement or a frozen alias table).
- **Read the id through `source_ids_of` / `source_id_of` /
  `contributing_source_ids`**, never `source.description`. Order: the stamped
  id when it is a REGISTRY id (an unregistered id such as `bods_gleif` has no
  licence row, so it falls through); then the description, for statements
  stamped before Phase 267 that saved reports and caches still hold; then
  `_LEGACY_DESCRIPTIONS` (the OECD's MEIP description). Nothing else.
- **A miss is loud** (Stephen, 30 Sept 2026): a warning once per distinct
  description, and the export routes count unattributed statements once per
  request (`record_unresolved(bods, "export" | "export_network")`) as
  `/signalstats.unresolved_sources` — `surface|reason`, reasons `no_source` /
  `unrecognised`, closed vocabularies only. Anything but zero is worth a look.
- `test_source_ids_phase267.py` round-trips every REGISTRY id through the
  stamp **and** through the description alone, and fails if two sources share
  a display name. Renaming a display name is now safe; adding a source needs
  nothing new here.
- `consistency.source_id_of` (lineage) reads the stamped id first too.
  **Left as they were:** `subject_identity.py`, `reconcile.py`,
  `liveness.py` and `rdf.py`'s anchor check still compare descriptions — to
  prefer the GLEIF statement or to label a row, not to decide a licence.

## One name for a party: the caption, then the official register's (the Bank Mellat ticket, 23 Dec 2026)

- **An FtM record is named by its `caption`**, else its first usable `name`
  (`mappers/ftm.ftm_display_name`). `name` is an unordered list of every
  spelling in every script; the publisher picks the caption for display. Bank
  Mellat's list opens with the Hebrew spelling, so Persia International Bank's
  largest owner read "בנק מלת". The names not chosen stay in `alternateNames`,
  or in a person's typed `names`.
- **A party several sources describe takes an official register's name**
  (`source.type` holds `officialRegister`), else the first name met:
  `integrated_ownership.canonical_names`, read by the owners answer, the map,
  the sanctions 50% test, the AMLR control routes and the chain table, and
  mirrored in `frontend/src/lib/reconcile.ts` for companies. A new surface that
  names a merged party reads it from there, never from the first statement. A
  register that publishes only in its own script still names the party.

## A name in Latin letters beside the filed one (the Latin-letters ticket, 23 Dec 2026)

`opencheck/latin_names.py` gives a name filed in another script its Latin form:
"Поночевна Олена Вікторівна (Ponochevna Olena Viktorivna)".

- **The filed name is never replaced.** `name` keeps it everywhere; data has
  `name_latin` and `name_latin_basis` beside it, prose puts the Latin form in
  brackets. A name already in Latin letters gets nothing, so the rule above
  (which name a merged party shows) runs first and this one only adds to it.
- **The order is the source's own Latin name, then GLEIF's, then a
  transliteration** (`source_name`, `gleif_name`, `transliteration`). GLEIF's
  machine spelling counts as a transliteration. Former names are never used,
  and a trading name only when nothing else can be given: it is another name,
  not a reading of this one. A new mapper whose source types its names passes
  its own choice to `with_latin_name`, as GLEIF's and ΓΕΜΗ's do.
- **It is carried as an annotation (`latinName`)**, added by `stamp_bundle` to
  every entity or person statement. `recordDetails`, ids, matching and
  screening are untouched. `latinName.filed` is the name it reads; one that
  reads another name is ignored.
- **A transliteration is said to be one**: the basis in data, "transliteration"
  beside a legal name or on a source card, and `ownership_answer.latin_note`
  under the answer and in the reports.
- **Pinyin only for Taiwan's register.** Japanese shares the characters and not
  the sounds. Arabic, Hebrew and Thai are not transliterated: their short
  vowels are not written, so the result would be a guess. Such a name stays as
  filed unless a source gives a Latin one.
- Surfaces read it from `LatinNames` (backend) or `lib/latinNames.ts`
  (frontend, which works nothing out except which member of a merged company to
  take it from: `mergedLatinName` mirrors `LatinNames`). Screening and search
  always use the filed name.
- `names.py`'s matching tables are left alone, though Bulgarian ъ and some
  Ukrainian letters read differently in a national table: changing them would
  change matching and statement ids.

## A company named as an officer is an entity (the companies-as-people ticket, 23 Dec 2026)

`bods/company_names.py::names_a_company` is the shared check for a mapper whose
source does **not** say whether an officer is a person: OpenCorporates, Taiwan
(`tw_legal_person`) and New York's chief executive field use it. The rules:

- **Only the end of the name, and precision first.** Limited, LLP, GmbH, A/S or
  有限公司 settles it. Company, Co, SA, AS, BV and SE are also surnames or
  initials, so they need a second business word (CORPORATION SERVICE COMPANY
  is a company, Arcadi Company is a person). An unclear name stays a person,
  including "Name, Company LLC" and "C/O …".
- **A source that says what a party is must be believed.** Do not use this
  over a register's own flag. Sources with their own tested rule (Cyprus,
  BORME, DC, Pennsylvania, Moldova) keep it.
- **The entity says so**: `company_name_note` annotates `/recordType`.
- Add an ending to `CERTAIN_ENDINGS` only if nobody bears it as a name.
  Measured on 50,000 New York chief executive rows: 201 matched, and no
  personal name was among the distinct matches read.
- The `recordId` of such a party changes once, because its record type is part
  of it.
- `names.has_org_form_tokens` is a different question (which matching rule to
  use) and takes "Kim Se" for an organisation; do not use it here.
