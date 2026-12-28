# Accuracy test

A weekly run that asks whether what production says about 40 companies is
**true**. Each company has a file of facts read on its register or on its own
website, never on OpenCheck, and the run gives three numbers: owners right, directors
right, headline claims right.

Why it exists: on 22 Dec 2026 every automated test passed while the first
sentence of the Volkswagen, Glencore, Shell and NatWest reports was wrong. The
unit tests ask whether the code does what it was written to do. The
[findings regression](findings-regression.md) asks whether an answer changed.
Neither compares an answer with the register.

## Moving parts

| Part | Where |
|---|---|
| Company files | `backend/accuracy_set/*.json` |
| Judging, score, report | `backend/opencheck/accuracy.py` |
| Runner (CLI) | `backend/scripts/accuracy_test.py` |
| Weekly workflow | `.github/workflows/accuracy-test.yml` (Wednesdays 09:30 UTC + Run workflow) |
| Published report | `accuracy-test-latest` release: `accuracy-test.json`, `accuracy-test.md` |
| Tickets | a new GitHub issue for each run with a drop, label `accuracy-test` |
| Offline tests | `backend/tests/test_accuracy.py` |

The numbers are not on the sources page. They go there once they are good
enough to be proud of.

## How a fact is judged

| Group | Fact | Right when |
|---|---|---|
| `owners` | `holds` | the "Who owns and controls it?" panel names the party, and the share it gives, if any, is within a point of the filed one |
| | `not_holder` | the panel does not name the party, unless only as an entry it quotes from a register ("Nigeria's register lists …") |
| | `no_owner` | the panel names nobody at 25% or more, nominees aside |
| `directors` | `current` | the person is listed with a role that has not ended |
| | `former` | the person is not listed with a current role |
| `claims` | `signal` / `no_signal` | the code is, or is not, raised above low confidence, with the `kind` and about the `party` given |
| | `says` / `never_says` | the headline matches, or does not match, the pattern |

- **Silence is wrong.** If a company has a state owner and OpenCheck says "No
  source read names an owner", the fact is wrong. It is a gap, not a false
  statement, and the report quotes what OpenCheck said, so the two can be told apart.
- **An outage is not wrong.** When a source named in a fact's `from` did not
  answer, or the lookup failed, the company is looked up once more at the end.
  If it still did not answer, the fact is "not tested": left out of the
  percentage, and counted beside it.
- **No claim is not tested.** A person listed only with "Wikidata records no end
  date" is shown as neither current nor former, so a `current` or a `former`
  fact about them is not tested. Counting the caveat as right would let a caveat
  on everybody raise the score.
- **A low-confidence match is a lead**, kept out of the headline, so it is not
  read as a claim.

## A drop

A drop is one fact that was right in the last published report and is wrong
now. It is judged fact by fact, not on the percentage: adding a company we get
wrong lowers the score and is not a drop, and one new error is a drop even if
another was mended in the same week. A fact not tested one week is compared
with the last result it had. A fact that stays wrong opens one ticket, not one
a week.

When a ticket opens, **open the link in it first**. Registers change. If the
owner sold or the director left, correct the company's file and its
`checked_on`. If the register still says the same, OpenCheck is wrong.

## Adding a company

**A new source or signal adds one company here.** Copy a file and change it.

```json
{
  "lei": "213800HTIY6D1KMBG757",
  "name": "Persia International Bank PLC",
  "country": "GB",
  "why": "One sentence: what this company tests.",
  "checked_on": "2026-12-26",
  "owners": [{"fact": "holds", "name": "Bank Mellat", "share": [50, 75], "from": ["companies_house"], "source": "https://…"}],
  "directors": [{"fact": "former", "name": "David Blackmore", "left": "2025-11-30", "source": "https://…"}],
  "claims": [{"fact": "signal", "code": "SANCTIONED", "kind": "risk", "source": "https://…"}]
}
```

- **Read each fact on the page you link to, never on OpenCheck.** Use the
  register first, then the company's own page.
- **Facts and links only.** Never copy an OpenSanctions or OpenCorporates
  record, and never link to one: their licences do not allow it, and OpenCheck
  reads them, so they prove nothing.
- **Choose facts before looking at what OpenCheck says**, and keep the ones it
  gets wrong. Include an owner or a director when a source OpenCheck reads for
  that country could give it. Leave the group empty when none could.
- `also` lists other spellings, such as the name in Chinese or the register's
  "Government of …". A spelling matches when all its words are in the name
  shown, in any order.
- `share` is `[lowest, highest]`. Use the register's band, or the capital and
  voting shares when they differ.
- `from` lists the sources the answer depends on. Leave it out when several
  could give it.

## Running it

```
cd backend
uv run python scripts/accuracy_test.py --only 213800HTIY6D1KMBG757 --pace 0 --out /tmp/persia
uv run python scripts/accuracy_test.py --out /tmp/accuracy
```

The whole set takes about 25 minutes. It spends the lookup budget readers
share, so it waits 20 seconds between companies.

## The first run (26 Dec 2026)

| | Right |
|---|---|
| Owners | 83.3% (45 of 54) |
| Directors | 92.5% (99 of 107) |
| Headline claims | 90.7% (49 of 54) |

The three answers the ticket names were right: Shell does not name Gerrit Zalm
as current, Volkswagen does not say "export-control", and Persia International
Bank names Bank Mellat. Of the 22 wrong facts, six are false statements:

- **BPCE**: the panel says a deputy statutory auditor controls the bank.
- **MTN Nigeria**: the panel says the parent group's chief executive owns
  73.39%. The register lists this person as the person with significant control.
  Since 28 Dec 2026 the panel says only that the register lists this person,
  and names MTN Group beside it.
- **Ecopetrol**: the panel names the Ministry of Mines and Energy. The
  shareholder is the Ministry of Finance.
- **Telstra, SBB, Maersk**: a chief executive or chair who left is shown as
  current, from Wikidata.

The other 16 are gaps: an owner, a director or a state-control signal that
OpenCheck does not give.
