# A provider's data beside the registers

A data provider that runs its own OpenCheck shows its data as a third column
beside the official register and the open sources, all mapped to BODS v0.4.
The reader sees where the provider agrees with the register, where it adds
something the register does not publish, and where it disagrees.

That is the comparison OpenCheck already makes between registers and open
sources, written up on the [OpenCheck blog](https://opencheck.world/blog).
[Records compared](record-consistency.md), the
[disclosure status](disclosure-status.md) and the discrepancy note do the
work. A provider adds one source and gets them for its own data.

This page is a first draft, written on 12 December 2026, and will be revised.

## How the examples were run

Three checks were run on opencheck.world on 12 December 2026, through its
[MCP server](mcp-server.md). No provider has taken part, so OpenCorporates
stands in for one: it is the one commercial aggregator OpenCheck already
reads.

- **Register:** the national register for the company (UK Companies House,
  Norway's Brønnøysund Register Centre).
- **Provider:** OpenCorporates, on opencheck.world's own account.
- **Open sources:** GLEIF, Wikidata, OpenSanctions, Global Energy Monitor and
  the other open datasets that apply.

On a provider's own instance, the provider's source takes OpenCorporates'
place in the middle column, with its full API behind it.

## Three companies, three columns

In every case the provider agreed with the register, and OpenCheck counted
that agreement once. A provider that copies a register confirms it but adds
no independent observation. The provider's value lies in what the register
leaves out.

### Unilever PLC (UK, LEI 549300MKFYEKVRWML317)

| | Register (Companies House) | Provider (OpenCorporates) | Open sources |
| --- | --- | --- | --- |
| Founded | 21 June 1894 | 21 June 1894 | GLEIF agrees; Wikidata says 2 September 1929 |
| Status | Active | Active | GLEIF agrees |
| Beneficial owners | Exempt since 21 May 2018: shares trade on a UK regulated market | No owners line | GLEIF: no consolidating parent (a permitted exception) |
| Shareholders | Not required | None | 1,167 managers reported positions on Form 13F (not ownership) |

Three sources gave the founding date, but OpenCheck counts two independent
ones: OpenCorporates republishes Companies House. Records compared reads
"six sources describe this entity (five independent)". The open sources
contributed what neither the register nor the provider holds: a debarment
record on a related party (OpenAleph) and a Paradise Papers match (ICIJ).

### Equinor ASA (Norway, LEI OW6OFBNCKXC4US5C7523)

| | Register (Brønnøysund) | Provider (OpenCorporates) | Open sources |
| --- | --- | --- | --- |
| Founded | 18 September 1972 | 18 September 1972 | GLEIF and OpenSanctions agree; Wikidata says 1 October 2007 (the merger) |
| Beneficial owners | Not public: legitimate interest only, since 1 October 2024 | No owners line | None |
| Shareholders | No shareholders line | None | Government of Norway 67% (Global Energy Monitor, Wikidata); pension fund 3.45% (Wikidata) |
| People | Board and officers | Not compared | Seven board members and the CEO match PEP records (OpenSanctions) |

Here the open sources carried the ownership story: the state's 67% holding
produced the STATE_CONTROLLED signal. The check is also not licensed for
commercial use, because OpenSanctions and EveryPolitician are CC BY-NC.

### METASTAR INVEST LLP (UK, no LEI, GB-COH OC346224)

Only the register answered: dissolved on 19 January 2016, no beneficial
owners on record, and an ownership chain that reaches Belize, whose register
is open to authorities and obliged entities only.

This is the case a provider should improve most, because most companies have
no LEI. OpenCorporates was not asked: a lookup by register number does not
yet call OpenCorporates or a provider's source package (see Limits below).

## What a provider's own instance changes

Everything a provider needs to run the comparison on its own data is in
OpenCheck's code. None of it changes opencheck.world.

| Need | What OpenCheck does | Setting or code |
| --- | --- | --- |
| Its own name | Header, titles, share cards, reports and the BODS publisher carry the provider's name, with "powered by OpenCheck" in the footer | `OPENCHECK_INSTANCE_NAME` |
| Its own source, kept private | The source ships as the provider's own Python package and runs beside the open sources, checked by OpenCheck's contract tests | `opencheck.sources` entry point, `--opencheck-contract` |
| Lookups by register number | A provider keyed on country and company number is asked with that pair, not only an LEI | `lookup_by_registration` |
| Its data stays on its instance | Pages, `/lookup` and MCP answers show the provider's data; exports, saved reports and the AI summary leave it out unless the provider opts in | `proprietary = True`, `OPENCHECK_SHARE_PROPRIETARY` |
| Paying per call | The source is asked only when a reader presses Fetch, within a daily or monthly cap; a cached answer is free | `on_demand`, `OPENCHECK_ON_DEMAND`, `call_budget`, `OPENCHECK_CALL_BUDGETS` |
| Reports that take time | An order is placed once, kept across restarts and collected when ready; the card says Ordered meanwhile | `OrderPending` |
| Fewer sources | Any open source can be switched off; GLEIF always runs | `OPENCHECK_SOURCES_OFF`, `OPENCHECK_SOURCES_ONLY` |
| A fixed version | Monthly dated releases with notes for reusers, and a versioned source contract | `vYYYY.MM.N` tags, `opencheck_api` |

## Setting one up

A provider with a working API and a test key can run the comparison in about
a day.

1. Deploy OpenCheck from a release tag with the Minimal profile, which needs
   no keys ([run-your-own.md](run-your-own.md)).
2. Set `OPENCHECK_INSTANCE_NAME` to your name. The footer adds "powered by
   OpenCheck".
3. Generate a source with `scripts/new_source.py`, then replace the fetch,
   the mapper and the card ([adding-a-source.md](adding-a-source.md),
   [source-plugins.md](source-plugins.md)). A provider that already emits
   BODS can pass its statements through.
4. Mark the source `proprietary = True`, and set `on_demand` and a
   `call_budget` if each call costs money.
5. Run the contract tests with `--opencheck-contract`, install the package
   beside OpenCheck and restart.
6. Pick five to ten companies you know well, run them, and read Records
   compared, the disclosure status and the discrepancy notes.

## Limits

- **Lookups by register number skip the provider.** A lookup with no LEI
  (`/lookup-register`) reads only the register and the screens. Most
  companies a provider covers have no LEI.
- **OpenCorporates is a stand-in.** On opencheck.world's account it confirms
  identity and status but gives no owners line, so these examples undersell
  what a provider's full API would add.
- **Commercial use.** OpenSanctions and EveryPolitician are CC BY-NC. A
  commercial instance needs an OpenSanctions licence, or must switch both off
  with `OPENCHECK_SOURCES_OFF`.
