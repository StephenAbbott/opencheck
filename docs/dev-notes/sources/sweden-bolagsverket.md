# Sweden: Bolagsverket

## Bolagsverket refuses cloud addresses with HTTP 200 (the missing Swedish cards ticket, 24 Dec 2026)

- **The refusal looks like a success.** The firewall in front of
  `gw.api.bolagsverket.se` and `portal.api.bolagsverket.se` answers `200 text/html`
  with a page titled "Request Rejected" and a support ID. It does so for every path,
  before any credential is read. Measured 24 Dec 2026 from a cloud container; the
  developer portal opened normally from a home connection the same morning.
  Production has failed since 22 Dec 2026 with the error that page produces.
- **Code cannot lift it.** Do not disguise the request. If Bolagsverket allows
  OpenCheck's address, the API works again for a number the index lacks, with no
  code change.
- **What the adapter does.** `_read_json` reads every body, logs the status, the
  content type and the first 300 characters of one that is not JSON (the support ID
  is in it) and raises `UnreadableAnswerError`, whose sentence is the card's reason.
  Nothing is cached. A 401 on the company call drops the cached token and tries once
  more.
- **Every other source** with a body that is not JSON says "the source did not return
  a readable answer": `secret_scrub.describe_exception` no longer passes on the JSON
  parser's words.

## Sweden is an index of the open bulk file first, the API second (the missing Swedish cards ticket, 24 Dec 2026)

- **Refresh it by hand:** `backend/scripts/refresh_bolagsverket_index.sh`, on a home
  connection (Stephen's Mac). GitHub's runners would be refused, so it cannot be a
  workflow. The register replaces the file every Monday; the probe goes amber after
  21 days.
- **The file is not CSV.** Every field is in double quotes and an inner quote is `\"`,
  so Python's `csv` breaks. Strip the outer quotes, split on `";"`, replace `\"`
  (`split_row`). `$` separates parts inside a field, `|` separates list items. A
  deregistration date can be the text `null`.
- **People stay out.** 1.04M of the 3.0M rows are sole traders and estates filed under
  a personal identity number. The builder keeps organisation numbers only and drops the
  c/o line and the business description. It also drops 14 rows labelled as organisation
  numbers whose third digit is 0 or 1, which only a personal identity number has. A sole trader with an LEI therefore gets the
  note card.
- **No code list comes with the file.** `FORMS` and `PENDING` in the adapter word only
  codes that are certain: `KK`, `LI` and `FR` are the ones that mean a company may be
  ending. `FUOT` looks like the acquiring side of a merger, so an unlisted code must
  never read as winding up; the card says "with another proceeding on file".
  Deregistration reasons (`VERKUPP`, `KKAV`, ...) are stored and never worded. To word
  more, get the list from Bolagsverket first.
- **Many rows carry both** a proceeding and a deregistration (69,796 on 21 Dec 2026).
  Deregistration wins.
- **One record shape.** `company_from_index` writes a row as the API would, so the
  mapper, the schema and the hit builder have one path. The one difference is `tier`:
  the bulk file has no "verksam" flag (Statistics Sweden's), so an index record that is
  registered with nothing pending reads as live.
- **Not searchable by name.** The index has no name search table.
