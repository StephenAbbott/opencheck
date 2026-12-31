---
title: The EU AML Regulation section shows three people in each group, with the rest behind "Show more".
readme: On QuickCheck, "Under the EU AML Regulation" now shows the first three people in each group and keeps the rest behind a "Show more" button, so the register results sit higher on the page.
tests: vitest +2
---
Stephen, 30 Dec 2026: for a foundation such as Nadace OSF (3157008E7C7QPNFIV836) the section listed eight people and pushed the register results a long way down. Each group now shows three people and a "Show more" button that says how many are hidden. The section used to stop at eight people and count the others ("and 2 more"), with no way to read them on the page; it now carries up to 50, so the button opens all ten. The PDF, HTML and Markdown reports still print eight and count the rest. Check in production: Nadace OSF shows three people, then ten after "Show more".
