# Sweden: Bolagsverket

## Bolagsverket refuses cloud addresses with HTTP 200 (the missing Swedish cards ticket, 24 Dec 2026)

- **The refusal looks like a success.** The firewall in front of
  `gw.api.bolagsverket.se` and `portal.api.bolagsverket.se` answers `200 text/html`
  with a page titled "Request Rejected" and a support ID. It does so for every path,
  before any credential is read. Measured 24 Dec 2026 from a cloud container; the
  developer portal opened normally from a home connection the same morning.
  Production has failed since 22 Dec 2026 with the error that page produces. The
  sweep of 21 Dec, which runs on GitHub's runners, was still green.
- **The bulk files are refused too.** `vardefulla-datamangder.bolagsverket.se`
  sends the same page for `bolagsverket/bolagsverket_bulkfil.zip` and
  `scb/scb_bulkfil.zip`. An index would have to be built off-datacentre, like
  Lithuania's.
- **Code cannot lift it.** The way back is for Bolagsverket to allow OpenCheck's
  address, or an index built elsewhere. Do not disguise the request.
- **What the adapter does.** `_read_json` reads every body, logs the status, the
  content type and the first 300 characters of one that is not JSON (the support ID
  is in it) and raises `UnreadableAnswerError`, whose sentence is the card's reason.
  Nothing is cached. A 401 on the company call drops the cached token and tries once
  more.
- **Every other source** with a body that is not JSON says "the source did not return
  a readable answer": `secret_scrub.describe_exception` no longer passes on the JSON
  parser's words.
