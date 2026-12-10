# Development notes: status md

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## `docs/status.md` and the README Status section

**Since Phase 347 a branch does not edit either file.** It adds a changeset
under `.phases/pending/` and the stamp workflow writes the row, the count and
the README line on `main` when the PR merges — see "Branches, pull requests
and the phase number" above. The rules below are what the stamp implements
(`backend/scripts/stamp_phase.py` asserts them after every change); they still
apply to any hand edit of the files, which should now be rare.

### `docs/status.md` is ONE unbroken markdown table

- **Never insert a blank line between phase rows.** A blank line terminates
  the table on GitHub: every row after it renders as raw pipe-text outside
  the table, which is how new phases have silently stopped appearing
  (cleaned up in `7e9f69e`).
- One row per phase, one line per row — `| 137 | <headline> |`. No wrapping,
  no hard line breaks inside a headline (they run to several hundred
  characters, and that is correct). Escape a literal `|` as `\|`.
- Rows are **appended in ascending phase order**, directly under the previous
  row. Never re-sort, never split the table, never put a sub-heading between
  rows. Inject a new row with an append / `awk`, never with an editor step or
  a heredoc that re-emits surrounding lines — that is what has introduced the
  blank lines.
- **Every row must end with a commit citation** — `Commit \`hash\`.` or
  `Commits \`a\`, \`b\`.` (short hashes in backticks). The `/changelog` page
  derives its GitHub links from exactly this clause (`extractCommits` in
  `frontend/src/lib/changelog.ts`); a row without it renders on the changelog
  with no link. Phases 68–70 dropped the convention and lost their links
  (restored in `6ecc723`).
- The whole file contains exactly **three** blank lines: after the H1, after
  the intro sentence, and before the closing test-suite paragraph.
  `grep -c '^$' docs/status.md` returning anything but `3` means the table is
  broken.
- Bump the spelled-out phase count in the intro sentence in the same edit
  ("OpenCheck has shipped through one hundred and thirty-eight phases"). It
  goes stale silently.

### README Status section — one phase, one line

```markdown
## Status

**Latest: Phase N** — one-line summary of the main change in that phase.

→ [Full development history](docs/status.md)
```

The summary is a single sentence of plain prose, with no commit hash and no
PR number — a compressed version of the status.md row's opening clause.
Replace the Latest line each phase; do not accumulate `Previous:` / `Earlier:`
tiers beneath it.

### Verify on GitHub, not in the app

`parseStatusMarkdown` walks status.md line by line and skips anything that
isn't a row, so **the `/changelog` page renders perfectly even when the GitHub
table is broken**. A clean changelog is not evidence. Look at the rendered
`docs/status.md` and `README.md` on GitHub, or run the `grep -c` above.

---
