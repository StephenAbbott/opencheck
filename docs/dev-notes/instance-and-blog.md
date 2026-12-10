# Development notes: instance and blog

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## A provider's own instance names itself (the "OpenCheck Out" ticket, Step 2)

`opencheck/instance.py`, `GET /instance`, `frontend/src/lib/instance.ts`;
reader's page `docs/run-your-own.md`. Stephen's decisions (9 Dec 2026): a
reuser never calls its instance OpenCheck; "<name>, powered by OpenCheck" is
the form. Things that will be re-derived otherwise:

- **`OPENCHECK_INSTANCE_NAME` blank or "OpenCheck" is opencheck.world**, and
  every default keeps production exactly as it was. Never branch on the
  hostname; read `instance.is_reference()` / `useInstance().reference`.
- **The name replaces "OpenCheck" only where it is a brand**: titles,
  `og:site_name` / `og:title` / `twitter:title`, the header and footer
  wordmark, the share card, report titles. Prose about the software keeps
  "OpenCheck". Server HTML is rebranded on the way out by
  `InstanceBrandMiddleware` (`rebrand_html`), so the parity-pinned title
  templates (`site_pages.PAGES` ↔ `views.ts`, the `/entity` template) stay
  as they are in code; the SPA uses `brandTitle()`.
- **The blog and the GoatCounter default stay with opencheck.world**
  (`blog_enabled()`, `analytics_endpoint()`): a named instance would
  otherwise republish Stephen's blog and count its pages on opencheck.world's
  analytics. A new page or list that links `/blog` checks `blog_enabled()`.
- **The homepage source count is `GET /instance` → `source_count`**, with
  `FALLBACK_SOURCE_COUNT` until it answers.
- **Switching sources off** (`OPENCHECK_SOURCES_ONLY` / `OPENCHECK_SOURCES_OFF`,
  `sources.select_sources`). `REGISTRY` holds only the sources this instance
  runs; `ALL_SOURCES` holds every adapter, and `SWITCHED_OFF` the difference
  (named on `GET /instance` and on the Sources page). Everything that reads
  the registry leaves a switched-off source out by construction. **Read a
  source with `REGISTRY.get(id)` and handle `None`**; `REGISTRY[id]` is safe
  for GLEIF only (`REQUIRED_SOURCES`). The History tab drops a switched-off
  register's number in `timeline.service._unpack` (`_NUMBER_SOURCES`). An
  unknown id or `gleif` switched off stops the app at start-up. A test of a
  switched-off instance runs in a subprocess (`test_instance_sources.py`):
  the registry is read at import.
- **The BODS publisher is the instance** (Stephen, 10 Dec 2026):
  `instance.publisher()` for `publicationDetails.publisher`, `instance.party()`
  for `createdBy` / `assertedBy` (a named instance's uri is its own
  `OPENCHECK_FRONTEND_ORIGIN`, never opencheck.world). "Is this one of ours,
  not Open Ownership's or the OECD's" is `instance.published_here(stmt)` —
  never `publisher.name.startswith("OpenCheck")` again.

## The blog is Markdown files served by the backend (the blog ticket, 20 Nov 2026)

`data/blog/posts/*.md` + `data/blog/media/`, `opencheck/blog.py`,
`routers/blog.py`, `scripts/import_medium.py`; reader's page `docs/blog.md`.
Stephen's decisions (20 Nov 2026) and the things that will be re-derived
otherwise:

- **opencheck.world is the original copy**: each post's `rel=canonical` is its
  own `/blog/<slug>`; the Medium story is credited ("First on Medium"), and its
  canonical link is changed by hand in Medium's story settings.
- **Server-rendered, like the entity pages** — registered before the SPA
  fallback; the header and footer link with a plain `href={BLOG_PATH}`, never
  a view; the Vite dev server proxies `/blog`. Look B "Ledger" (mockups on
  the Notion ticket): the date is said in words *and* as `publicationDate`.
- **The importer reads Medium's export zip** for the archive, and the author
  RSS feed (latest ten only) daily for new posts — `--feed`, run by
  `import-medium-feed.yml`, which writes only OpenCheck-tagged posts it does
  not hold (matched on `medium_id`) and never rewrites one. Story pages answer
  403 to scripts. It imports posts tagged `opencheck`, stores
  images as WebP and rewrites links between imported posts to `/blog/<slug>`.
  A post edited here is re-imported only with `--keep-existing` off on purpose.
  The zip holds personal data: `/blog/` at the repo root is gitignored.
- **Raw HTML in a post is escaped** (markdown-it `html: False`); `media_path`
  accepts only the importer's `NN.ext` names, so no path outside the folder is
  reachable. `data/blog` is in `tests/_data_root.py`'s `TRACKED_FALLBACK`.

---
