# The monthly BODS series

OpenCheck publishes a dated series of Beneficial Ownership Data Standard
(BODS) v0.4 statements, one edition a month, so that a reader can see how a
record changed and when OpenCheck learned of it. A lookup cannot show that:
it describes each record as it is today, always as `recordStatus: "new"`.

The first layer is GLEIF: every Legal Entity Identifier in the Golden Copy,
with its direct and ultimate accounting-consolidation parents and the
reporting exceptions filed in their place. Other layers (the registers
OpenCheck holds whole, then records re-read when a change is reported) are
planned and will join the same series.

**The Netherlands' register (KvK) is not in the series and will not join
it.** KvK's open data can be read only one company at a time: one request a
minute from each address, and 200 every five minutes shared by all its users.
A pass over the roughly 111,700 Dutch LEIs would take about 78 days even if no
request were refused, and would take much of a pool every KvK user depends
on. KvK publishes no change feed to re-read only what changed, and its daily
bulk file carries no KvK number to link a row to a company (Dutch law keeps
personal data in public registers out of re-use; see
[KvK in sources.md](sources.md#kvk-netherlands-what-the-open-data-can-and-cannot-carry)).
Changes to Dutch companies reach the series only through GLEIF and, later,
OpenSanctions.

## Where it is

One GitHub release a month, tagged `bods-series-YYYY-MM`, on
<https://github.com/StephenAbbott/opencheck/releases>. Each holds:

| File | What it is |
|---|---|
| `opencheck-bods-gleif-<edition>-NN.jsonl.gz` | The edition's statements, one JSON object a line. New and updated entity and person statements come before relationships; a party closed in the edition comes after them, since it is closed after the relationships that last named it. |
| `manifest.json` | The edition's date, the Golden Copy publish it was built from, counts, and each part's size and SHA-256. |
| `README.md` | The same in words. |
| `ledger.sqlite.gz.part-*` | OpenCheck's publication ledger. Needed to build the next edition; not needed to read this one. |

Licence: CC0 1.0. GLEIF's data is CC0 and OpenCheck adds no restriction.

## What an edition holds

The first edition holds every record, `new`, except a relationship whose
period GLEIF had already ended, which is published `closed`. Each later
edition holds **only what changed**. A record that is unchanged has no statement in it.

| `recordStatus` | When |
|---|---|
| `new` | A record OpenCheck has not published before. |
| `updated` | The record's `recordDetails` differ from its last statement. |
| `closed` | The Golden Copy no longer carries the record: a parent relationship that ended, a reporting exception withdrawn or replaced. The statement repeats the last details published and carries a note. No end date is written, because GLEIF gives none. A relationship whose period GLEIF ended is published `closed` the first time it appears, with GLEIF's `endDate`; the README counts those apart from records that closed. |

A record keeps one `recordId` through all of these. To read a record's
history, collect its statements across editions and order them by
`publicationDetails.publicationDate`.

**Read the editions together, oldest first.** An edition after the first is
a set of changes, not a dataset on its own: an `updated` relationship names
parties whose statements are in an earlier edition. BODS requires a
relationship's `subject` and `interestedParty` to match the `recordId` of a
statement earlier in the file, and the series meets that rule when the
editions are joined in date order (each edition's parts in number order).
One later edition validated alone reports those references as missing.

Rules worth knowing:

- **`publicationDate` is the edition**, the first of the month. It is when
  OpenCheck published the statement. `statementDate` is GLEIF's own date for
  the record. A `closed` statement is dated by the statement that replaces
  the record in the same edition, where there is one: the latest
  relationship statement the edition publishes about the same company, and
  for a party closed with its relationship, that relationship's closing
  date. Dated by the edition, the old parent and the new one would both read
  as current from the day GLEIF recorded the change until the edition (found
  in the preview of 18 Nov 2026). The date is never before the record's own
  last statement and never after the edition; with no replacement it is the
  edition. The statement's annotation says which.
- **A change in dates alone is not a change.** `statementDate`, the `source`
  block and annotations are not compared, so a record GLEIF re-stamped
  without changing publishes nothing.
- **A `correcting` annotation marks a possible correction by OpenCheck.**
  OpenCheck gives its reading of each source a version number, raised when
  its mapping changes what it writes. An `updated` statement whose record was
  last published under an earlier version carries a `correcting` annotation:
  what differs may be OpenCheck's reading and not GLEIF's record.
- **Nothing follows `closed`.** A record that comes back after closing is
  published `new` under a new `recordId`, and relationships that name it use
  the new one.
- **A relationship whose subject or interested party changes is closed.**
  BODS ends a relationship record there. The old record is published
  `closed` with its last details and the new arrangement is a `new` record.
  A change to its interests alone is `updated`.
- **Unchanged records are not confirmed.** BODS says a publisher should
  issue an `updated` statement when details are confirmed without changing.
  The series does not: the absence of a statement in an edition means the
  record was read and was the same.
- **A `new` statement has the `statementId` a lookup gives the same content.**
  An `updated` or `closed` statement's id also depends on the edition, so a
  record that returns to an earlier state still gets a new id.
- **GLEIF Level 2 is accounting consolidation, not shareholding.** No
  statement states a percentage.
- Each relationship is published once, from the child's side.

## How it is built

`backend/scripts/build_bods_series.py`, run by
`.github/workflows/publish-bods-series.yml` on the 2nd of each month. It
calls no API. It reads the Golden Copy mirror rebuilt on the 1st, maps every
LEI with the mapper a lookup uses, and passes the statements through the
publication ledger (`backend/opencheck/bods/publication_ledger.py`), which
holds the last statement published of every record.

The build refuses to run when the mirror was not built from a Golden Copy
publish of the first of a month, when an edition would close more than a
tenth of the live records (a truncated read looks like that), or when
relationships name parties that have no live record.

### A preview between editions

The same workflow can be run by hand with **preview** ticked. It brings the
mirror up to GLEIF's latest publish with GLEIF's own delta files
(`--refresh-mirror`), builds an edition dated that day against the ledger of
the last published edition, and keeps the result as a workflow artifact
(`bods-series-preview`) for thirty days. It shows what the next edition would
say if it were cut that day: which records are new, which changed and which
closed since the first of the month.

A preview is never published and its ledger is thrown away, so the next real
edition is still compared with the last published one. Its `updated` and
`closed` statement ids carry the preview's date and will not appear in the
series.

GLEIF's file storage can refuse a GitHub runner (HTTP 403 on 18 Nov 2026,
from two runners, while the publish API answered). For that case the preview
takes a **delta_release** input: the tag of a release holding GLEIF's three
delta zips (`lei2`, `rr` and `repex` of one publish and one window, under
GLEIF's own file names), downloaded somewhere GLEIF answers. The build reads
the publish time and the window from the file names (`--delta-dir`), refuses
files of two publishes or a window narrower than the gap since the mirror, and
dates the preview by the files' publish day.

## How it is checked against BODS

Open Ownership's validator, lib-cove-bods, was run on 17 Nov 2026 over a
first edition of 192,919 statements (40,000 LEIs) and over three trial
editions holding `new`, `updated`, `closed`, corrected and returning records.
It reported no schema error. Joined in order, the three editions raised no
reference or lifecycle check. Two checks were raised on the data itself.
`entity_identifiers_not_known_scheme` is on registration numbers GLEIF files
under an authority that has no org-id.guide code; OpenCheck writes GLEIF's
own authority code as the scheme. One entity has a dissolution date before
its founding date, as GLEIF records it. The 40,000-LEI trial also named
3,375 parents outside its slice; the full build names none.
The full 16.6 million statement
edition was not put through the validator, which reads a file into memory.

Measured on the Golden Copy of 1 Nov 2026 (four cores):

| | |
|---|---|
| LEIs read | 3,481,100 |
| Statements in the first edition | 16,652,420 (6,172,075 entity, 3,764,182 person, 6,716,163 relationship) |
| Edition size | 1.68 GB gzipped, in five parts |
| Ledger | 4.25 GB (2.96 GB gzipped, two release assets) |
| Mapping | 14 minutes |
| Ledger pass | 40 minutes |
| Relationship references naming no live record | 0 |

Most entity and person statements that are not an LEI's own record are the
unnamed parties of reporting exceptions: GLEIF holds about 6.5 million
exceptions, and each is one party and one relationship.

## A register's own history: UK owners since 2016

The monthly series records what GLEIF said and when OpenCheck read it. The
Companies House file of people with significant control records something
else: the dates the register itself gives, a `notified_on` for when a person
or company became a registrable owner and a `ceased_on` for when that ended.
`backend/scripts/psc_snapshot_to_bods.py` turns that file into a BODS series
for a chosen set of companies:

```
cd backend
uv run python scripts/psc_snapshot_to_bods.py --companies numbers.txt \
    --out owners.jsonl.gz --basic-data BasicCompanyDataAsOneFile-2026-12-01.zip
```

Each owner that has ended is written twice under one `recordId`: a `new`
statement dated `notified_on` that carries no end date, and a `closed`
statement dated `ceased_on` that carries it. A current owner is one `new`
statement. The parties are written once, dated to the file. A UK company
named as an owner gets the same record as that company's own entry, so chains
join. The mapper is the one a live lookup uses, so a statement here matches
the statement a lookup writes. `--basic-data` takes Companies House's Basic
Company Data file, for names; without it a company is named by its number.

The file of 28 December 2026 holds 15.3 million owners, 2.76 million of them
ended, for 10.7 million companies. The script handles a chosen set, not the
whole file: it keeps the chosen companies' rows in memory, and nothing has
been measured beyond 3,500 companies (24,000 statements, which lib-cove-bods
passes with no error).
