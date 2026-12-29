---
title: Companies House register data is Crown copyright, not OGL.
readme: UK Companies House data is now described as Crown copyright, with no rules on its use, instead of the Open Government Licence.
reuser: The licence id for UK Companies House data is now `Crown-Copyright` instead of `OGL-3.0`, so update anything that matches on the old id.
tests: backend +2
---
Companies House's own "public task, copyright and Crown copyright" page puts
only the material it writes itself under the OGL (section 2.1). The register
is made available by approvals under section 47 of the Copyright, Designs and
Patents Act 1988 and Schedule 1 of SI 1997/3032, and "Companies House imposes
no rules or requirements on how the information on the public register is
used" (section 2.2). OpenCheck called it OGL v3.0 on the source card, in
exports, the licence matrix, the MCP answers and the psc-graph-latest release
notes.

The two Companies House adapters now declare `Crown-Copyright`, a new entry in
`licensing.py`: commercial use and redistribution yes, attribution not
required (OpenCheck credits Companies House anyway). The commercial-use
verdict of any bundle is unchanged. Because attribution is no longer required,
a record combining GLEIF and Companies House would have tied on
restrictiveness and been stamped CC0 by alphabetical order, so a public-domain
dedication now ranks below every other licence. The enumeration labels taken
from Companies House's GitHub repository, the charity registers and Find a
Tender keep the OGL. In production, check `/license-matrix?sources=companies_house`.

The opencheck.world copy of the post "Open all the way down" said Companies
House is OGL and is corrected too; the feed import never rewrites a
post already held.
