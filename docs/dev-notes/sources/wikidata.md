# Wikidata

## The Query Service is WDQS v2, QLever (the WDQS v2 ticket, 14 Dec 2026)

Wikimedia is replacing the Blazegraph backend of the Wikidata Query Service
with QLever. The v2 endpoint, `https://query-next.wikidata.org/sparql`, has
been public since 23 November 2026. The Blazegraph endpoint,
`https://query.wikidata.org/sparql`, may slow down from February 2027 and is
switched off on 30 June 2027. OpenCheck's default (`WIKIDATA_SPARQL_ENDPOINT`,
also set in `render.yaml`) is v2. Wikimedia's guide:
<https://www.wikidata.org/wiki/Wikidata:SPARQL_query_service/WDQS_backend_update/Migrate>.

- **Name the subject in every pattern.** `BIND(wd:Q… AS ?qid)` followed by a
  run of `OPTIONAL { ?qid … }` ran past QLever's 60-second limit, because
  QLever evaluates each OPTIONAL before the join. The same query with `wd:Q…`
  in each pattern answers in about half a second with the same rows.
- **Anchor a nested OPTIONAL on the subject.** The ownership query's
  references (`prov:wasDerivedFrom` → `pr:P248` / `pr:P854` / `pr:P813`) took
  about 30 seconds as a free-standing nested OPTIONAL. They are now a subquery
  that starts from `wd:Q… p:P127|p:P749 ?st`.
- Both rewrites were checked on v1 and v2 against the old queries, row for
  row, for five items (Shell, Keir Starmer, Robert Bosch and two others).
- **What v2 does not have:** `wikibase:mwapi`, `wikibase:around`/`box`,
  `bd:sample`/`slice`, GAS, `wikibase:decodeUri`. Query hints are ignored.
  Date literals must be strict SPARQL 1.1. The label service and named
  subqueries still work through Wikimedia's wdqs-proxy.
  `tests/test_wikidata_wdqs_v2.py` fails a query that uses one of these
  features, or one that binds its subject.
- **Small differences:** typed integers come back as `xsd:int` rather than
  `xsd:integer`, which is harmless because the code reads values with `int()`.
  v2 lags live edits by seconds, where v1 lagged by minutes, so a fresh lookup
  can differ from a cached v1 one.
- **Rate limits:** anonymous clients get about 4 queries a second, at most 240
  a minute and about 18 at once, by IP or User-Agent. Cost-based limits and
  authenticated tiers are due in January 2027, so read the API page again
  then: <https://www.wikidata.org/wiki/Wikidata:SPARQL_query_service/API>.

## "Treasury stock" is not an owner (the treasury stock ticket, 26 Dec 2026)

Some "owned by" (P127) statements point at a kind of holder, not a holder:
"treasury stock" (Nestlé, Siemens, Samsung Electronics), "public float", and
"natural person" on 195 companies. Each was emitted as a company of that name,
which also made one shared owner of unrelated companies.

- `_HOLDER_KINDS` in `sources/wikidata.py` lists the items by exact QID, each
  with a description. The mapper keeps the stake and writes an unspecified
  `interestedParty`, as `climatetrace.py` does for GEM's small shareholders.
  Never match on a class or a name: a named fund is an "institutional
  investor" too. Read the item on Wikidata before adding one.
- A company's own shares have no unnamed holder, so the owners summary, the
  disclosure line and the report's bar word them with `refs.OWN_SHARES`, not
  "held by parties the source does not name".
- The same items are left out of `parent_orgs` and never lead the Wikidata
  row sentence.

## A leader with no end date may have left (the departed-leaders ticket, 28 Dec 2026)

`_ROLEHOLDER_QUERY` asks for roles with no end date. That alone showed Søren
Skou (Maersk, left 2023), Andy Penn (Telstra, 2022) and Monika Ribar (SBB,
2026) as current, and three Volkswagen board members who died in 1968, 1996 and
2003. The published rule is in `docs/dates.md`, "Roles read against the
register".

- **Preferred rank beats a sibling; it does not prove anyone still serves.**
  Alison Rose (NatWest), Helge Lund (BP) and four former Shell directors all had
  preferred rank on 28 Dec 2026, years after leaving. So rank only removes a
  normal-rank holder of the same single-holder role (`_current_role_rows`), and
  a preferred holder is still marked when no register names them.
- **The mark is a caveat, not a verdict.** Of 13 companies checked live, it
  falls on Penn and Ribar, and also on people who do serve: Glencore's Gary
  Nagle, SBB's Vincent Ducrot, DZ BANK's Cornelius Riese. Hence its own list in
  BackgroundCheck; never put these people under "former".
- **`mark_no_end_date` runs last**, after `reconcile_roles` and once every
  bundle is in hand. `/deepen` sees one source only, so it does not mark.
- **A name filed only in another script cannot be compared**, so TSMC's
  C. C. Wei is marked although the Taiwanese register lists the same person in Chinese. The
  note says OpenCheck "did not find" the person, which stays true.

## Votes are not a shareholding, and shares cannot pass 100% (the Bosch votes ticket, 30 Dec 2026)

Robert Bosch Industrietreuhand's 93.2% of the votes was shown as a 93.2%
shareholding, beside Robert Bosch Stiftung's 92% of the capital. Wikidata says
which is which; the query did not ask.

- **What a figure (P1107) measures** is on the statement's "criterion used"
  (P1013), sometimes "applies to part" (P518) or "nature of statement" (P5102).
  `_statement_basis` reads them by exact QID: votes become `votingRights`,
  share capital stays `shareholding`. One owner can have both (Porsche SE in
  Volkswagen: 31.9% and 53.3%).
- **No share is stated** for a proportion of one class of shares, or for one
  figure marked as both shares and votes. `share_note` says why, and ends with
  `refs.SHARE_NOT_STATED`, which the report's sentence reads so that it does
  not say Wikidata gives no share.
- **Most figures carry no mark**: about 100 of the 5,500 on companies with an
  LEI did on 30 Dec 2026. An unmarked one is still read as a share, and the
  interest's details say that Wikidata does not say. Beside a marked figure for
  the same owner it is ignored.
- **Current shares over 100% cannot all be right** (86 of 2,570 companies).
  Most are old holdings nobody dated, or a parent beside the company it holds
  through. `_withhold_impossible_shares` keeps a figure only where Wikidata
  marks it as capital or prefers the statement, or, where it prefers none and
  dates them all, the latest.
- Deprecated statements are not read. The cache key is `ownership-v4/`.
