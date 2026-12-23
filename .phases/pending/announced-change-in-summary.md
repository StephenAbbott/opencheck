---
title: A register's one-line summary no longer loses the date of an announced change.
readme: The summary of what a country's beneficial ownership register shows now always states the date of an announced change, so Poland's says its public register changes on 1 October 2027.
tests: backend +2
---
The access sentence is capped at 140 characters and drops its last clause when it does not fit. Behind a long register name that clause was the announced change, so Poland's summary said the register is open to the public without saying that a change is dated 1 October 2027. Germany, Denmark, Malta and Sweden lost theirs the same way. The change now stays in the access sentence where it fits and is a sentence of its own straight after it where it does not. The wording is unchanged and still disappears once the date arrives. docs/knowability.md is regenerated. In production, check that the `/knowability` sentence for PL contains "A change is announced for 1 Oct 2027."
