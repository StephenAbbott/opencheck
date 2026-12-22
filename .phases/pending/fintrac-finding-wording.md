---
title: The FINTRAC card's sentence for a company with a revoked and a current registration reads as two plain sentences.
readme: The FINTRAC card now says plainly when a company whose registration was revoked holds another that is current.
---
Checked in production on 21 Dec 2026, FPS GLOBAL LTD. (984500Q48DCKCC8CE029) read "FINTRAC revoked its money services business registration on 6 Mar 2026; it holds another, registered, 2 registrations." `finding_fintrac_msb` now writes "FINTRAC revoked its money services business registration on 6 Mar 2026. It holds another registration that is current (2 in all).", dropping the count first if the sentence would pass the 140-character cap. No other sentence changes; the signal's wording already said it this way.
