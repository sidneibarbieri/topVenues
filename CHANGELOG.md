# Changelog

## Unreleased

- **The interface code is split by responsibility.** `web/app.py` held 2,643
  lines, one function of them 614 lines long. It now only starts the page; each
  page lives in `web/views/`, and shared cards, corpus reads, options and
  navigation have their own modules. What the pages show does not change. A new
  test clicks the buttons that lead from an author to the matching search.

- **Research intelligence** compares published surface counts with two
  exploitation records. The bilingual interface and the `surfaces` command
  export those counts separately from local paper and preprint mentions.

- **The INPI registration application is stated with the license.** `LICENSE`
  and both READMEs give the process number of the computer program registration
  filed at INPI (BR 51 2026 012244-9, 7 December 2026). The license terms do not
  change; the wording becomes "registration" once the certificate is published.
- **`landscape`: where a field's attention goes, year by year.** Give a YAML
  taxonomy of topics (patterns over title and abstract) and get each topic's
  share of every year's papers, the concentration of attention (Herfindahl and
  normalized entropy) and, with a `reference` distribution, the Jensen-Shannon
  divergence from it. Inspired by Sekar's streetlight analysis of SIGCOMM
  (HotNets 2026), which names multi-venue coverage and abstract-level
  classification as the next steps; the corpus already has both. Duplicated DBLP
  keys count once. Documented in the guides with an attack-surface example.

## 1.16.6 — 2026-12-03

- **`download` no longer reports success when DBLP delivers nothing.** dblp.org
  now answers automated clients with a bot-check page. The download failed for
  every event and year, yet the command printed "Download complete!" and exited
  0. It now prints how many files were downloaded, already valid and failed,
  names each failed event and year, exits non-zero and points to
  `materialize-from-dump`, which reads the official XML release. `run-all`
  stops before consolidating instead of continuing with missing input. Found by
  running the collection live on 2026-12-03. The corpus snapshot is unchanged.

## 1.16.5 — 2026-12-02

- **Sidnei Barbieri is the software's only author, in every place that says
  so.** The `LICENSE` copyright line, which read "TopVenues authors", now names
  him; the project page names him as the dataset's creator as well as the
  software's author; the Hugging Face card gains an *Author* section; and the
  README no longer says that `CITATION.cff` proposes the paper. The two SBSeg
  papers keep their own author lists, only where a paper is cited. Tests guard
  the copyright line and the card. The corpus snapshot is unchanged.

## 1.16.4 — 2026-12-02

- Attribute the software to Sidnei Barbieri in package metadata, repository
  citation and the project page. Both SBSeg papers retain their author lists.

## 1.16.3 — 2026-12-02

- **One license for the current code.** From 1.16.2, code on `main` is offered
  under the TopVenues Personal and Scientific Use License: free for personal
  and noncommercial scientific use, including reproduction of published
  results; commercial use needs a separate written license. 1.16.2 left the
  old license visible next to it: a root `LICENSE-MIT.txt`, `license: MIT` in
  `CITATION.cff`, and "under MIT" on the project page and in the README. They
  are removed, and `tests/test_license_is_consistent.py` keeps every current
  license statement in agreement. Releases published earlier keep the terms
  they were published with; the records under `docs/history/` and
  `docs/artifact-appendix/` describe what was evaluated at the time and stay
  unchanged. The corpus snapshot `security-20-v6` is unchanged.

## 1.16.1 — 2026-10-05

- **CI no longer queues behind itself.** A newer push to a branch now cancels
  the older test run, and every job has a 20-minute limit (a passing job takes
  under 4). Superseded runs of `main` had held a pull request in the queue for
  half an hour while GitHub Actions was degraded.
- **CI runs on pinned images and current actions.** Jobs run on `ubuntu-24.04`
  and `windows-2025` instead of the moving `-latest` labels (`ubuntu-latest`
  becomes Ubuntu 26 in October 2026), and evidence upload moves to
  `actions/upload-artifact@v7`, which runs on Node.js 24; every job had carried
  a Node.js 20 deprecation warning.
- **The project page says who TopVenues is for.** A new first section, *Why*,
  states the cost it removes (rebuilding the list of papers a review covers)
  and what authors, reviewers and research groups each get from it, with proof
  a visitor can check: two peer-reviewed SBSeg 2026 papers, the open dataset on
  Hugging Face, the CI matrix, and the license. Counts are read from the
  current manifest, so the section does not age with the next release.
- The demo section names the release it was recorded on, explains the 16.5×
  baseline next to the video, and offers chapters that seek without autoplay
  (contributed in #24).
- **Paper-award coverage now includes ACM CCS and NDSS 2019–2024.** CCS comes
  from each year's award page on sigsac.org (2020, 2021, 2022, 2024) and from
  SIGSAC's consolidated best-paper page for 2019 and 2023, whose conference
  sites have no award page; NDSS from the awards section of each year's
  symposium page. Paper recognitions only — best and distinguished papers,
  runners-up and honorable mentions; test-of-time, artifact, poster and
  reviewer awards are left out.
- **One importer for every award capture, and a check against the sources.**
  `scripts/import_award_captures.py` replaces the USENIX-only importer: every
  dated capture in `data/awards/captures/` becomes its own table, and awards
  another table already holds are not added twice. `verify` re-fetches each
  source page a script can reach and fails if a recorded title is missing: all
  80 CCS and 20 NDSS titles are on their pages. USENIX sits behind a browser
  challenge, so its capture says it cannot be checked this way.
- **Awards now join under the proceedings title.** Five of the new awards and
  two CCS 2025 awards were listed under a different wording than the
  proceedings — a typo ("Sleeping Agents" for "Sleeper Agents"), lost markup
  ("T CHECKER", "IPv6Networks"), or a title changed for publication ("Lutris",
  "Sliced PIR", "Cellular" for "LTE"). The record keeps the page's wording, which
  the check verifies, and adds `published_title`, which the join uses. On
  `security-20-v6`, 317 of 371 awards resolve to corpus papers, up from 215;
  every award in the declared window resolves except 2026 papers DBLP has not
  indexed yet.

## 1.16.0 — 2026-09-29

- **Fixed: 49 USENIX WOOT papers were counted as USENIX Security.** DBLP writes
  a co-located workshop's venue as `WOOT @ USENIX Security Symposium`, and the
  event normalizer tried the host's pattern first. The normalizer now reads the
  event before the `@`, and `tests/test_event_normalizer.py` pins both DBLP
  spellings. Re-deriving every record's event with the fixed normalizer changes
  exactly these 49 records (2019: 16, 2020: 15, 2024: 18) and nothing else, in
  every security-20 profile; the main-track paper's snapshot has none of them.
- **The current profile is `security-20-v6`.** It is `security-20-v5` with the
  49 event labels corrected and every other field of every record unchanged,
  which `tests/test_event_repair_profile.py` checks field by field.
  `scripts/build_event_repaired_profile.py` derives the log
  (`data/adjudication/security-20-v6-events.json`) and freezes the successor
  byte-stably; SHA-256 `bce4d316…b95d5`. USENIX Security now reads 2,054
  records and USENIX WOOT 93.
- **Known issue in the tools-track paper, recorded, not rewritten.** Its
  `security-20` snapshot carries the same 49 records under USENIX Security, so
  Table 2 reads 2,542 and 19 where the corrected split is 2,493 and 68. The
  snapshot stays as published so the paper's command still reproduces it;
  `docs/PAPERS.md` states the correction.
- **Paper-award coverage now includes USENIX Security and USENIX WOOT,
  2019–2026.** USENIX serves its best-papers listing behind a browser
  challenge, so the capture is kept in
  `data/awards/captures/usenix_best_papers_2019_2026.json` with its date and
  method, and `scripts/import_usenix_awards.py` turns it into the award table.
  Each award name comes from the paper's own presentation page, which is how
  one WOOT paper is recorded as Best Student Paper and five USENIX Security 2026
  papers as Distinguished Artifact Award rather than as the listing's generic
  "best paper". Awards another table already holds are not added twice. On
  `security-20-v6`, 215 awards resolve to corpus papers, up from 139: every
  USENIX Security 2019–2025 award and all six WOOT awards; the USENIX Security
  2026 papers are not in DBLP yet.

## 1.15.1 — 2026-09-28

- **Fixed: the radar could cover less than the window it stated.** The first
  weekly run read exactly 1,200 preprints — the page cap — while the 45-day
  window held 1,452, so the oldest days were dropped without a word and the page
  still claimed to start on the first day. A short page now ends the window,
  running out of pages first raises `RadarTruncatedError`, and the cap rises to
  40 pages. The refreshed radar reads the full window: 1,452 preprints, 532
  flagged (36.6%, against the 36.1% the study measured).
- **The preprint radar refreshes itself.** A weekly workflow reproduces the
  current profile, collects the last six weeks of arXiv `cs.CR`, applies the
  rule, and commits `data/radar/preprint-radar.json` only after the radar tests
  and the interface smoke test pass on the new file. Pushes made with the
  workflow token do not trigger the test workflow, so the validation runs in the
  same job. No reproduction depends on the radar, which lives outside every
  profile.
- **Fixed: importing notes did nothing for the paper on screen.** The editor
  widgets are keyed, and a keyed Streamlit widget ignores its `value` after the
  first render, so an imported note never reached the screen and the next *Save*
  wrote the stale values over it. The uploader also kept its file across reruns
  and re-applied it on every interaction, which could erase notes saved after
  the import. Notes now reach the editor through session state, a file is
  applied once per upload, and an import merges into the current notes instead
  of replacing them. Reproduced against `main` in a browser before the fix and
  verified after it.
- The main-track paper is linked to its arXiv record, 2606.18320, in
  `docs/PAPERS.md`, `CITATION.cff`, both BibTeX entries, the project page, and the
  Hugging Face card — which is what links the dataset to the paper page, the
  half of issue #1 that was still open. The DOIs are not yet resolvable, so the
  arXiv link is the stable one.
- The Hugging Face card described the old 7:49 demonstration; it now describes
  the current one.

## 1.15.0 — 2026-09-28

- **Search rows now control paper details.** Selecting a result updates the
  detail card directly. The corpus remains read-only; personal reading status,
  tags, and notes live in a validated sidecar that can be imported or exported
  as JSON instead of overwriting bibliographic metadata.
- **Paper-award coverage now includes IEEE S&P 2019--2024.** A dedicated
  collector reads only the official, year-specific IEEE Security award pages
  and stores each source URL with the label. This adds 35 source-backed records
  and raises awards resolved against `security-20-v5` from 104 to 139. Missing
  labels remain missing rather than being inferred from secondary lists.
- **New: Early signal.** The triage rule the main-track paper measured
  retrospectively now runs forward. `scripts/collect_preprint_radar.py` sweeps a
  recent window of arXiv `cs.CR`, keeps the preprints whose authors already
  published in the declared top-4 in the previous four years, and writes
  `data/radar/preprint-radar.json`; the **Early signal** page and `src.cli radar`
  read it. The point is to read that work months before a venue publishes it,
  which is what a 16.5× separation is for.
  The boundary is explicit everywhere it is shown: a flagged preprint is **not**
  a corpus record and is never counted as one, author matching is a name match
  rather than a verified identity, and the measured calibration is stated — 16 of
  every 100 flagged preprints reached a top-4 venue within three years, so most
  of the list will not.
- **Fixed: awards were invisible in the interface and in the author ranking.**
  The award tables live in `data/awards/`, but every caller except one derived
  that path by walking up from the profile database. Once a profile's database
  moved under `data/workspaces/<profile>/dataset/`, the walk landed on a
  directory that does not exist — and a missing directory reads as "this corpus
  has no awards". The Award column was blank, "Award winners only" returned
  nothing, and no error was raised anywhere. `src.awards.awards_directory()` is
  now the single resolver, and `tests/test_awards_reach_the_corpus.py` checks
  the real directory against the active profile and fails if a caller goes back
  to deriving the path. That repair restored 104 award labels; the historical
  IEEE S&P expansion above raises the resolved total to 139.
- The README states what the corpus does not hold: preprints. arXiv is not a
  venue, and the early-signal study that measures the arXiv lead stays with the
  frozen `sbseg2026-camera-ready` release that ships its snapshot.
- The demonstration is rebuilt: 2:32 instead of 7:49, showing `security-20-v5`
  with the current counts. The picture is rendered frame by frame at twice the
  delivered resolution rather than screen-recorded, so the interface text stays
  legible; the captions are burned in from the measured narration timeline, so
  they cannot drift; and the narration is normalised to -16 LUFS, from the
  -24.7 LUFS the previous recording shipped with. Three files are published:
  a caption-free master for the player that loads WebVTT, and one file each
  with English and Brazilian Portuguese captions burned in, for a feed that
  plays muted. The old v1.12.0 recording stays reachable on Hugging Face for
  anyone holding its link.

## 1.14.0 — 2026-09-22

- The current release is `security-20-v5`: 15,286 records, 14,394 with an
  abstract (94.2%), every one with BibTeX. It keeps all 14,859 `security-20-v4`
  records unchanged in every field and adds the 427 that the September 2026 DBLP
  release (10.4230/dblp.xml.2026-09-01) published after v4 froze:
  - IEEE S&P 2026 (252) and IEEE EuroS&P 2026 (82);
  - ACM SACMAT 2026 (28), ACM Computing Surveys (27), USENIX WOOT 2026 (26),
    IEEE COMST (9), and three late DBLP additions.
  USENIX Security 2026 and IEEE SaTML 2026 were not yet in DBLP.
- The additions carry their own human audit: 60 records sampled by venue, all
  judged by Sidnei Barbieri alone, 59 usable (98.3%; 95% Wilson interval
  91.1%–99.7%), in `evaluation/security-20-v5/`. The v3 audit still holds for
  the retained records, as `evaluation/security-20-v5/audit_transfer.json`
  checks.
- The one audit failure, an IEEE S&P 2026 record whose abstract collection had
  failed, is filled from the reviewer's transcription of the publisher record.
  `scripts/build_extended_profile.py repair-abstracts` applies such repairs; it
  refuses to overwrite existing text, and it logs each repair in
  `data/adjudication/security-20-v5-abstract-repairs.json`.
- `security-20-v4` stays bundled and reproducible with
  `bash reproduce.sh --profile security-20-v4`; `security-20` still reproduces
  the tools-track paper.
- The Hugging Face dataset `sidneibarbieri/topvenues` now exports
  `security-20-v5`.

## 1.13.1 — 2026-09-22

- A fresh clone following the README now passes its reproduction. A CLI test
  that selects `--profile` left a temporary profile in the process-wide
  configuration, and the interface tests that followed opened its empty
  workspace, so `bash reproduce.sh` stopped with two failures.
  - `tests/conftest.py` starts every test from the configuration the
    environment selects.
  - Continuous integration runs the README's command first, on the untouched
    checkout. Run second, it had inherited the `security-20` workspace, which
    hid the leak.
- No released profile or code path touching the data changed.

## 1.13.0 — 2026-09-22

- The interface speaks Brazilian Portuguese as well as English. It opens in the
  browser's language, the switch sits at the top of the sidebar, and
  `?lang=pt` or `?lang=en` in a link opens it in that language.
  - Strings stay in English at the call site and are looked up in
    `web/locales/pt.json` by `web/i18n.py`; option values stay English, so
    filters, links between pages and session state never depend on the
    language.
  - Numbers follow the reader: 20.305 and 94,5% in Portuguese, in the text,
    the tables and the chart labels.
  - `tests/test_interface_translations.py` fails on a string without a
    translation, a translation that drops a placeholder, an unused entry, a
    displayed literal that bypasses translation, and any page that raises or
    shows English in Portuguese.
- Picking Light or Dark in the menu now recolours the interface at once; it
  used to wait for the next interaction.
- "Open author records" from Researcher Radar with "Any author" selected now
  opens Search with "Any position" instead of an invalid option.
- Emerging-activity results are cached like the other analytics; a doubled
  decorator had left them uncached.
- `scripts/build_extended_profile.py` builds a successor profile additively from
  a newer DBLP release, keeping every existing record byte-identical.
- The citation guidance is a rule instead of a hint: whoever used the tool cites
  the tools-track paper and names the release and profile; whoever uses the
  corpus method or its measurements cites the main-track paper. The README,
  `README.pt-BR.md`, `CITATION.cff`, the landing page and the Hugging Face card
  that `export-hf` writes say the same.
- The documentation screenshots show the language switch, and
  `README.pt-BR.md` shows the interface in Portuguese:
  `scripts/capture_screenshots.py --language pt` captures the same scenes
  into `docs/assets/screenshots/pt-BR/`, reading the labels from the catalog.
- The project page shows the Portuguese screenshots in Portuguese.
- No released profile changed; every profile and paper reproduces as before.

## 1.12.0 — 2026-09-22

- The interface has a real dark theme. It follows the reader's system, and the
  menu offers Light, Dark or System. Every colour comes from `web/theme.py`,
  whose Pydantic-validated tokens drive the CSS custom properties in
  `web/styles.css`, the charts, and the reversed logo on dark.
- Charts use a palette validated for colour-vision separation and contrast
  against each theme's surface: the brand blue for single series, orange and
  teal for the second and third.
  - Coverage draws over a 100% track, so the gap is visible.
  - The unfinished year is marked partial.
  - Long venue names print whole.
  - Tables use thousands separators.
- Fixes a silent loss of chart styling: Altair's `configure()` replaced the whole
  config and ran last, so every axis, legend and view setting was discarded.
- `AGENTS.md` and `docs/AI_ASSISTANTS.md` show how to use TopVenues with
  Claude, Codex or ChatGPT: answer from the snapshot, cite with the exported
  BibTeX, and state the denominator with every number.
- `scripts/capture_screenshots.py` regenerates the documentation screenshots;
  they and the demonstration are refreshed for this release.
- No code path touching the data changed; every profile and paper reproduces as
  before.

## 1.11.1 — 2026-09-22

- The demonstration is re-recorded with this release in the current visual
  identity: the title and closing cards, the installation that clones
  `topVenues`, the interface with its new mark, and a new poster. The
  narration and its timing are unchanged, because nothing it says depends on
  the release. No code or data changes.

## 1.11.0 — 2026-09-22

- TopVenues moves home to `sidneibarbieri/topVenues`, the repository the
  main-track paper cites. `main` carries the current tool; the main-track
  paper's artifact stays frozen at the `sbseg2026-camera-ready` release.
  `sidneibarbieri/topvenues-tool`, the address the tools-track paper prints, is
  archived with its history and tags, and still answers the printed command.
- Continuous integration re-runs the main-track paper from its frozen release,
  next to both profiles on Ubuntu and Windows, so a change that breaks a
  published result cannot pass.
- New visual identity from the brand board: the wordmark with the faceted V,
  rebuilt as vector geometry (`docs/brand/build_brand.py`), with reversed,
  mono and app-icon variants. The interface, the project page and the favicon
  use it.
- `README.md` is the English documentation; the CTA-template documentation in
  Portuguese is `README.pt-BR.md`.
- The demonstration video streams from Hugging Face instead of shipping in the
  repository; its poster uses the new identity.
- The project page generator uses typed models for every value it states and
  now also offers a way to star the repository.

## 1.10.0 — 2026-09-21

- Apply the TopVenues visual identity to the interface: logo and favicon from
  the brand masters in `docs/brand/`, brand tokens in the stylesheet and the
  Streamlit theme. Chart colours are data colours, kept apart from the brand
  accent, and multi-series lines differ by dash as well as hue so that no chart
  relies on colour alone.
- Add `docs/PAPERS.md`, which binds each published paper to its repository,
  release, snapshot, SHA-256 and reproduction command, and route readers to the
  right artifact from both READMEs.
- Add the landing-page source under `site/`; it reads every figure about the
  current release from the profile manifest at build time.
- `CITATION.cff` declares the current version and cites the tools-track paper,
  with the main-track paper as a reference; a test keeps its version in step.
- The container image ships `docs/brand/`, which the interface now loads.

## 1.9.3 — 2026-09-02

- Move the one-command reproduction to the top of the README, before anything
  else a reviewer reads.

## 1.9.2 — 2026-09-01

- The minimal test tells the reader to activate the virtual environment, without
  which the first command failed on a clean machine. Memory and disk
  requirements are measured values.

## 1.9.1 — 2026-08-31

- Continuous integration also reproduces the profile the paper cites, in all
  eight environments, and publishes the execution record as an artifact.

## 1.9.0 — 2026-08-31

- Validate the container image by running it: the Evidence page no longer
  rendered inside it. Database identity is the file content, not its size and
  modification time.

## 1.8.1 — 2026-08-31

- Screenshot gallery and demonstration at the top of the README; version
  history.

## 1.8.0 — 2026-08-31

- Reproduce the paper's Table 2 by command (`reproduce_paper_table2.py`); each
  reproduction writes an execution record with environment, hashes and results.

## 1.7.1 — 2026-08-31

- Each claim declares the snapshot it was measured on, so a different profile is
  reported as out of scope instead of failing. Document Windows troubleshooting.

## 1.7.0 — 2026-08-31

- Reorganize the documentation on the CTA minimal template and describe the
  execution environment. `verify_paper_claims.py` binds every numeric claim of
  the paper to the query that verifies it. Fix the `Dockerfile`, which copied a
  missing path and installed unpinned versions.

## 1.6.0 — 2026-08-25

- New 7:49 demonstration video at 1920×1080, cut to the narration, with
  Brazilian Portuguese and English captions.

## 1.5.9 — 2026-08-25

- The arXiv search button passed API syntax to the web form and returned nothing
  for every author.

## 1.5.8 — 2026-08-25

- Derive the height of horizontal charts from the number of bars, removing empty
  frames.

## 1.5.7 — 2026-08-25

- Fix the scale of *Papers by class*: a bar starts at zero and a log scale has
  no zero, so no bar was drawn. Escape typed text before it becomes a `LIKE`
  pattern.

## 1.5.6 — 2026-08-25

- Describe the snapshots the package actually ships.

## 1.5.5 — 2026-08-25

- The interface also starts with `streamlit run web/app.py`. One headline-card
  row across pages.

## 1.5.4 — 2026-08-25

- Refuse to ship without the snapshots that published papers name.

## 1.5.3 — 2026-08-25

- The smoke test checks that the interface renders, not only that the port
  answers.

## 1.5.2 — 2026-08-24

- State the reproduction command for the reader's platform.

## 1.5.1 — 2026-08-24

- Restore the USENIX extractor fix and the top-4 concentration metric.

## 1.5.0 — 2026-08-24

- Publish `security-20-v4`, repairing ten titles truncated at inline DBLP markup
  without changing the 14,859-record denominator or any abstract text.
- Complete and publish a deterministic 200-record human abstract audit: 169
  records satisfy completeness, contamination, and paper-identity criteria
  (84.5%; 95% Wilson interval 78.8%–88.9%).
- Add exact audit-transfer evidence from v3 to v4 and retain the append-only
  provenance log rather than rewriting superseded events.
- Standardize researcher-facing `top-4` terminology, remove internal release
  counters from ordinary search screens, and improve chart semantics,
  readability, and record-level drill-down.
- Document and package a seven-minute end-to-end demonstration with US-English
  narration and English and Brazilian Portuguese captions.

## 1.4.0 — 2026-08-24

- Add researcher trajectories, direct collaboration evidence, and a transparent
  recent-versus-prior publication-rate signal with supporting-record drill-down.
- Add portable watchlists that preserve known paper IDs, successor-profile delta
  evaluation, and optional arXiv name-match candidate retrieval.
- Add a deterministic 200-record, venue-stratified v3 manual-audit instrument,
  upload validation, and Wilson interval summarizer without inventing labels.
- Keep only the current snapshot in the default package; historical binaries
  remain immutable in their original release tags and can be fetched with SHA-256
  verification.
- Correct DBLP numeric-suffix handling in external arXiv searches and replace the
  generic trajectory chart with a controlled editorial chart.

## 1.3.0 — 2026-08-24

- Publish `security-20-v3`, preserving prior snapshots while enforcing the
  declared 2019–2026 window and merging two DOI aliases confirmed by Crossref.
- Record all six same-metadata identity decisions in a versioned adjudication
  log; four pairs remain distinct because publisher resources remain distinct.
- Add Researcher Radar rankings by raw paper count (default) and by the
  separately labeled venue-tier heuristic, each with any/first/last-author views.
- Reproduce with a cross-platform, hash-locked dependency set on Python
  3.11–3.14.

## 1.2.1 — 2026-08-24

- Keep display preferences outside the semantic search-filter reset, removing
  a redundant Streamlit session-state assignment and its runtime warning.

## 1.2.0 — 2026-08-24

- Make declared venue tiers first-class in web search, author analytics,
  topic trends, CLI search, and exports.
- Preserve chronological order in annual charts and add selectable,
  consistently styled volume and share views.
- Reset stale search state before insight drill-downs and expose the active
  tier scope and tier evidence in result tables and author shortlists.
- Mark partial publication years to prevent incomplete-year trend claims.
- Install and health-check the web interface in the Linux/macOS and native
  Windows reviewer workflows.
- Test the artifact on Linux and Windows with Python 3.11 through 3.14 and
  refuse in-place overwrite of an immutable successor snapshot.

## 1.1.0 — 2026-08-24

- Publish `security-20-v2`, a successor snapshot that merges only records
  sharing an exact canonical DOI or landing page; the frozen `security-20`
  profile used by the SBSeg-SF paper remains available unchanged.
- Make the identity policy executable and testable, preserving distinct works
  that merely have similar titles.
- Add all-author, first-author, and last-author views to tier-aware author
  visibility.
- Add explicit insight-to-search navigation for venue and year distributions.
- Remove the stale, hard-coded test count from the web interface.

## 1.0.1 — 2026-08-18

- Add a native Windows PowerShell reproduction workflow.
- Close every core SQLite connection deterministically before temporary-file cleanup.
- Validate the reviewer workflow on Windows and Linux with Python 3.11 and 3.12 in CI.
- Align release identity, test counts, and platform instructions across reviewer documentation.

## 1.0.0 — 2026-07-25

- Publish the immutable `security-20` corpus profile and initial reviewer workflow.
