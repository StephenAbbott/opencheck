# GLEIF's official LEI mapping files

GLEIF publishes the LEI's pairings with other identifier systems as
keyless files at `https://mapping.gleif.org/api/v2/<kind>/latest` (a JSON
answer naming a zip that holds a two-column CSV). The live LEI API carries the
same pairs inline on each Level 1 record (`ocid`, `qcc`, `bic`, `mic`,
`spglobal`, `permid`, `gem`). OpenCheck keeps each file as a small SQLite
table (`opencheck/gleif_mappings.py`) so a lookup has those ids when the live
record is not read.

| Kind | Attribute | Publisher | Cadence | Notes |
|---|---|---|---|---|
| `permid-lei` | `permid` | LSEG, certified by GLEIF | weekly | ~3.18M pairs; 21 LEIs carry two PermIDs (30 Nov 2026 file). No licence stated |
| `oc-lei` | `ocid` | OpenCorporates | fortnightly | ~1.72M pairs; ids kept as filed (lower case) |
| `qcc-lei` | `qcc` | QCC | monthly | ~2.03M pairs |
| `bic-lei` | `bic` | SWIFT | monthly | SWIFT's licence requires its notice |
| `mic-lei` | `mic` | SWIFT | monthly | SWIFT's licence requires its notice |
| `gem-lei` | `gem` | Global Energy Monitor | monthly | ~7k pairs |

S&P Capital IQ (`spglobal`) has no file (the endpoint answers 401); it is
only on the live record.

## How the tables are used

- **A store-served GLEIF anchor** (the Golden Copy fallback when GLEIF
  refuses, and the mirror when its one live top-up does not run) fills the
  ids it lacks from the tables. When the OpenCorporates table is loaded the
  anchor counts its cross-references as read (`crossrefs_source:
  "gleif_mapping_files"`), so OpenCorporates is still dispatched and no
  "cross-references not read" degradation is recorded. S&P's id stays absent.
- **The live record always wins**: a table never replaces a value the record
  carries, and a single-valued id is never taken from an LEI the file pairs
  with two values.
- **The BODS** GLEIF entity statement gains `PERMID` and `GEM-ENTITY`
  identifiers wherever the record (live or filled) carries them. `GEM-ENTITY`
  is the scheme the Global Energy Monitor mapper writes, so the two
  corroborate.
- **The primary listing** reads the PermID from the table and skips PermID's
  search ([listing](listing.md)).

## Build and refresh

Built on the server at boot when absent, then whenever GLEIF names a newer
file (checked every six hours; fifteen minutes after a failure). Each table
is written beside the old one and swapped in, so a failed build keeps the old
table. A table older than three times its file's cadence is not read. On
Render the tables live on the persistent disk
(`OPENCHECK_GLEIF_MAPPINGS_DIR=/var/data/gleif_mappings`).
`OPENCHECK_GLEIF_MAPPINGS_SYNC=false` never downloads. `/signalstats` →
`gleif` → `mappings` gives each table's file, age, size and last sync.
