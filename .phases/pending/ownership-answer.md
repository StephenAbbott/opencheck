---
title: Every report now opens by answering "Who owns and controls it?".
readme: Every report now opens with a plain sentence saying who owns and controls the company, the source and date behind it, and an ownership diagram on QuickCheck.
tests: backend +32, vitest +21, vitest_files +3
---
The top of a report led with risk signal counts and left the ownership question to the reader. It now opens with one sentence, the owners and their shares as a bar, the source and its date, whether a person is named and where the chain stops; risk is one line that links to the section below. The sentences are fixed templates in `ownership_answer.py`, filled from the lookup's own statements and never written by AI: the official register writes it, else Global Energy Monitor, OpenSanctions or Wikidata by name, and a source that disagrees gets a note. The same words go to the PDF, HTML and Markdown reports as the `ownership_answer` part of a lookup.

QuickCheck gains an ownership diagram where an owner of 25% or more is named. The Risk signals section tells readers to select a signal, and an opened signal is one box that lists every related party instead of only the first. Stephen chose the design (option A), the wording and the name "ownership diagram" on 23 Dec 2026.

Checked on 55 real companies at phone and desktop width. Reports saved before this carry no answer and keep the old top. In production, check BP, Persia International Bank and a company whose register publishes no owners.
