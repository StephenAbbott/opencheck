# GLEIF's official LEI mapping files

GLEIF publishes the LEI's pairings with other identifier systems as
keyless files at `https://mapping.gleif.org/api/v2/<kind>/latest` (a JSON
answer naming a zip that holds a two-column CSV; `osid-lei` has three). The live LEI API carries the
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
| `osid-lei` | (`openSupplyHub`, not filled) | Open Supply Hub, with GLEIF | monthly | three columns: LEI, OS ID, `Site` / `Parent`. 68,457 pairs on 46,540 LEIs (23 Nov 2026 file). No licence stated. Shown as production locations, never written to the record |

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
- **Production locations (Open Supply Hub).** The `osid-lei` table keeps a
  third column, the level: `Site` when the LEI is the location's own legal
  entity, `Parent` when Open Supply Hub names the company as the location's
  parent company. The live record carries `openSupplyHub[{osid,
  entityLevel}]` with the level null, so the file is the only source of the
  level and the table never fills the record (`fills_record=False`). A lookup
  reads the LEI's pairs into the `production_locations` event
  (`opencheck/production_locations.py`), frozen with the run, shown as a card
  on the Climate & ESG tab with each OS ID linked to its Open Supply Hub
  profile, and on the MCP `opencheck_lookup` answer (the first 25). It is
  context only: no BODS statement, no identifier (an OS ID names a facility,
  not the entity), no relationship, no signal, no coverage count. A parent
  link is never worded as ownership. An LEI the file does not name gets no
  event, because the file covers about 70,000 of Open Supply Hub's 2.5
  million locations. Facility names, addresses and sectors need Open Supply
  Hub's paid API and are not read.

## Build and refresh

Built on the server at boot when absent, then whenever GLEIF names a newer
file (checked every six hours; fifteen minutes after a failure). Each table
is written beside the old one and swapped in, so a failed build keeps the old
table. A table older than three times its file's cadence is not read. On
Render the tables live on the persistent disk
(`OPENCHECK_GLEIF_MAPPINGS_DIR=/var/data/gleif_mappings`).
`OPENCHECK_GLEIF_MAPPINGS_SYNC=false` never downloads. `/signalstats` →
`gleif` → `mappings` gives each table's file, age, size and last sync.
