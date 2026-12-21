# Project page

Source of <https://sidneibarbieri.github.io/topVenues/>, the front door to
TopVenues: the repository, both papers and the dataset.

```bash
python site/build_site.py --out /tmp/topvenues-site
```

The build needs the pinned requirements (`requirements-frozen.txt`): it reads
the snapshot and the tool's own tier and award logic. Every figure about the current release is read
from `data/profiles/security-20-v6/manifest.json`, the venue
areas from `src/areas.py`, and the abstract-audit result from
`evaluation/security-20-v3/manual_abstract_audit_summary.json`. The two papers
are frozen publications, so their values are constants in `build_site.py`; a
test checks them against `docs/PAPERS.md`. Brand files come from `docs/brand/`
and screenshots from `docs/assets/screenshots/`.

The page is bilingual (English and Brazilian Portuguese; `?lang=pt` selects
Portuguese), follows the system light or dark setting, sets no cookies, and
loads nothing from third parties until the demo video is played or a chapter
is selected. Chapters seek to the chosen workflow and leave playback paused.
The video records v1.14.0 / security-20-v5, and the page states both that
identity and the baseline behind its 16.5x measurement. Inter is
self-hosted as a Latin subset under the SIL Open Font License
(`assets/fonts/Inter-LICENSE.txt`).

## Try it: the in-browser search

`search_index.py` writes `assets/search/<profile>/records.json` (title,
authors, venue, year, link, DBLP key, award) and `bibtex.json`. `try.js`
queries them with the CLI's own rule: a title or author query is SQL `LIKE
'%query%'`, rows keep the CLI's order, and a BibTeX download is the CLI's export
for the same query, byte for byte. `tests/test_site_builds.py` checks that
parity against the command line. Abstracts are never copied to the page.

## How to use: recipe clips

To refresh just the research comparison, append `--only surfaces` to each
recording command. Start the app with the default profile and verify that the
clip switches from CISA KEV to Project Zero before showing local matches.

Each task in "How to use" shows a short silent clip of the real interface,
recorded by `scripts/record_recipe_clips.py` into `assets/clips/`. With the
interface running, record both languages:

```bash
python scripts/record_recipe_clips.py --language en
python scripts/record_recipe_clips.py --language pt
```

A task without a clip falls back to its screenshot.

## Publishing

The page is served from this repository's `gh-pages` branch, so `main` never
carries build output. Build into a checkout of that branch, commit, and push:

```bash
git worktree add ../topvenues-pages gh-pages
python site/build_site.py --out ../topvenues-pages
git -C ../topvenues-pages add -A
git -C ../topvenues-pages commit -m "Rebuild from topVenues vX.Y.Z"
git -C ../topvenues-pages push
```
