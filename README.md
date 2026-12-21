<p align="center">
  <a href="https://sidneibarbieri.github.io/topVenues/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/brand/topvenues-wordmark-reversed.svg">
      <img alt="TopVenues" src="docs/brand/topvenues-wordmark.svg" width="440">
    </picture>
  </a>
</p>

<p align="center">
  <strong>Every literature review has a denominator.</strong><br>
  TopVenues makes it declared, frozen and executable: a versioned corpus of
  cybersecurity venues that you can search, analyse, cite, and reproduce with
  one command.
</p>

<p align="center">
  <a href="https://github.com/sidneibarbieri/topVenues/actions/workflows/tests.yml"><img alt="tests" src="https://github.com/sidneibarbieri/topVenues/actions/workflows/tests.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/sidneibarbieri/topVenues/releases/latest"><img alt="latest release" src="https://img.shields.io/github/v/release/sidneibarbieri/topVenues?color=2867B2"></a>
  <a href="https://huggingface.co/datasets/sidneibarbieri/topvenues"><img alt="Hugging Face dataset" src="https://img.shields.io/badge/dataset-Hugging%20Face-4DA3FF"></a>
  <img alt="Python 3.11 to 3.14" src="https://img.shields.io/badge/python-3.11%E2%80%933.14-10233F">
  <a href="LICENSE"><img alt="Personal and scientific use license" src="https://img.shields.io/badge/license-personal%20and%20scientific%20use-667085"></a>
</p>

<p align="center">
  <a href="https://sidneibarbieri.github.io/topVenues/">Project page</a> ·
  <a href="https://huggingface.co/datasets/sidneibarbieri/topvenues">Dataset</a> ·
  <a href="docs/PAPERS.md">Published papers</a> ·
  <a href="README.pt-BR.md">Português</a>
</p>

---

## Start here

| I want to… | Do this |
| --- | --- |
| Try it in the browser, without installing | [Search box on the project page](https://sidneibarbieri.github.io/topVenues/#try) |
| Learn the common tasks step by step | [How to use TopVenues](docs/GUIDE.md) ([português](docs/GUIA.md)) |
| Use TopVenues today | [Quick start](#quick-start), profile `security-20-v6` |
| Get only the data | `load_dataset("sidneibarbieri/topvenues")` from [Hugging Face](https://huggingface.co/datasets/sidneibarbieri/topvenues) |
| Reproduce the SBSeg 2026 main-track paper | [Frozen paper artifact](docs/PAPERS.md#paper-a--main-track-sbseg-2026), tag `sbseg2026-camera-ready` |
| Reproduce the SBSeg 2026 tools-track paper | [Frozen paper artifact](docs/PAPERS.md#paper-b--tools-track-sbseg-2026), tag `sbseg2026-sf-submission-r1` in the archived repository |
| Work with Claude, Codex or ChatGPT | [With AI assistants](#with-ai-assistants) |
| Cite TopVenues | [Citation](#citation) |

## Quick start

These commands install the current tagged release under its
[personal and scientific use license](LICENSE). For a paper, use the
corresponding frozen artifact above.

### Linux and macOS

Requires Python 3.11–3.14, Git, and Bash.

```bash
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
bash reproduce.sh --profile security-20-v6
```

The command installs the CLI and web dependencies, verifies the snapshot
manifest, materializes a disposable SQLite database, runs the regression suite,
starts and health-checks the web interface, exercises search, and writes a
BibTeX sample. It needs no API key, institutional access, publisher credential,
or GPU. Once dependencies are installed, validation is offline.

### Native Windows

Requires Python 3.11–3.14 with the Python Launcher (`py`), Git, and PowerShell.
Use the native PowerShell workflow rather than editing the Unix script or mixing
Git Bash and PowerShell environments:

```powershell
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
powershell -ExecutionPolicy Bypass -File .\reproduce.ps1 -Profile security-20-v6
```

The script creates `.venv` and installs the hash-locked cross-platform
`requirements-frozen.txt` itself. If a prior attempt created `.venv` with Python
3.10 or older, remove only that directory before rerunning:
`Remove-Item -Recurse -Force .venv`.

Do not start a second reproduction while one is running. The verification
script refreshes a disposable local SQLite copy; materialization is serialized,
and a locked database produces an actionable wait-and-retry error.

### Open the interface

```bash
source .venv/bin/activate
python -m streamlit run web/app.py
```

On Windows PowerShell, activate with `.\.venv\Scripts\Activate.ps1` before
running the same command. The interface opens at `http://localhost:8501`.

The interface speaks English and Brazilian Portuguese. It starts in your
browser's language, the switch sits at the top of the sidebar, and a link
ending in `?lang=pt` or `?lang=en` opens it in that language. It follows your
system's light or dark theme; the ⋮ menu at the top right switches between
System, Light and Dark.

## The current release

| Property | Value |
| --- | --- |
| Tool release | `v1.16.6` |
| Profile | `security-20-v6` |
| DBLP release | [10.4230/dblp.xml.2026-09-01](https://doi.org/10.4230/dblp.xml.2026-09-01) |
| Scope | 20 declared security and security-relevant venues |
| Declared window | 2019–2026 |
| Records | 15,286 corpus records |
| Abstract-enriched records | 14,394 (94.2%) |
| BibTeX entries | 15,286 |
| Snapshot SHA-256 | `bce4d3166c1bbe5ff67a940f6a3f3d9c20adfd9418ca3a1e3dd0746bb83b95d5` |

`security-20-v6` is `security-20-v5` with one field corrected: DBLP writes a
co-located workshop as `WOOT @ USENIX Security Symposium`, and the event
normalizer matched the host first, so 49 WOOT papers (2019, 2020, 2024) were
counted as USENIX Security. v6 files them under USENIX WOOT; nothing else
changes, and each record is listed in
`data/adjudication/security-20-v6-events.json`. The same 49 records sit under
USENIX Security in every earlier profile, including the tools-track paper's
`security-20` (49 of 20,305, 0.24%); the main-track paper's snapshot has none.

`security-20-v5` keeps every `security-20-v4` record unchanged, field by field,
and adds the 427 records DBLP published after v4 froze: IEEE S&P 2026 (252),
IEEE EuroS&P 2026 (82), ACM SACMAT 2026 (28), ACM Computing Surveys (27), USENIX
WOOT 2026 (26), IEEE COMST (9) and three late DBLP additions. USENIX Security
2026 and IEEE SaTML 2026 were not yet in DBLP. The profile enforces the declared
2019–2026 window, inherits exact-resource deduplication and the ten title
repairs of v4, and keeps every earlier identity decision; each addition and
exclusion is in `data/adjudication/security-20-v5-extension.json`. Four
same-metadata pairs remain separate because their publisher resources remain
distinct; metadata similarity alone is not identity evidence. The versioned
decision records are in `data/adjudication/`. Records without abstracts remain
available for metadata and citation workflows; abstract-dependent retrieval must
treat them as missing data, not negative evidence. The declared scope,
per-venue coverage, identity policy, and exact snapshot identity are in
`profiles/security-20-v6/config.yaml` and
`data/profiles/security-20-v6/manifest.json`.

## What you can do

[Compare research with documented exploitation](docs/GUIDE.md#8-compare-research-with-documented-exploitation).
Open **Research intelligence** to switch between CISA KEV and Project Zero,
inspect local matches and export the comparison as JSON. No model keys required.

<table>
  <tr>
    <td width="50%"><img alt="Ranked search for LLM in the Security top-4 scope" src="docs/assets/screenshots/search-top4-llm.png"></td>
    <td width="50%"><img alt="Topic trend for LLM in the Security top-4 scope" src="docs/assets/screenshots/insights-llm-top4.png"></td>
  </tr>
  <tr>
    <td><b>Ranked search.</b> BM25 over titles and abstracts, with an explicit Security top-4 scope: ACM CCS, IEEE S&amp;P, USENIX Security and NDSS.</td>
    <td><b>Topic trends.</b> How often a topic appears per year, in absolute counts and as a share of that year's corpus.</td>
  </tr>
  <tr>
    <td><img alt="Researcher Radar with a publication trajectory and collaboration evidence" src="docs/assets/screenshots/researcher-radar-llm-top4.png"></td>
    <td><img alt="Evidence page with the manual abstract audit" src="docs/assets/screenshots/evidence.png"></td>
  </tr>
  <tr>
    <td><b>Researcher Radar.</b> Exact-identity trajectories and direct coauthorship. Corpus observations, not measures of quality or impact.</td>
    <td><b>Evidence.</b> What the snapshot verifies, and what needs a separate protocol, such as the 200-record manual abstract audit.</td>
  </tr>
</table>

Every aggregate is traceable to the records behind it. Search and author
analytics offer an explicit Security top-4 scope; Researcher Radar adds recent
publication-rate change, portable watchlists, and an explicitly unverified arXiv
name-search handoff. See [docs/RESEARCH_WORKFLOWS.md](docs/RESEARCH_WORKFLOWS.md)
before using a tier restriction or a monitoring signal.

Selecting a row in **Search** updates **Paper details** immediately. Personal
reading status, tags, and notes are stored separately from the read-only corpus.
Use **Export notes** to keep a portable JSON sidecar and **Import notes** to load
it in another session. TopVenues never writes these notes into a released
SQLite snapshot.

### Command-line workflows

```bash
# Inspect corpus state and coverage
python -m src.cli --profile security-20-v6 stats

# Search records that mention a term
python -m src.cli --profile security-20-v6 search --abstract "intrusion detection"

# Restrict a review query to the Security top-4
python -m src.cli --profile security-20-v6 search --rank "LLM security" \
  --tier-scope "Security top-4" --limit 20

# Build a topic-specific author shortlist from Tier 1 evidence
python -m src.cli --profile security-20-v6 authors --topic "fuzzing" \
  --tier-scope "Security top-4"

# Rank records by multi-token FTS5/BM25 relevance
python -m src.cli --profile security-20-v6 search --rank "memory corruption mitigations" --limit 20

# Export a review-ready subset
python -m src.cli --profile security-20-v6 export --format bibtex --tech "fuzzing" \
  --tier-scope "Security top-4" -o fuzzing-tier1.bib

# Build the Hugging Face Parquet export from the immutable profile
python -m src.cli --profile security-20-v6 export-hf --release-tag v1.16.0

# Create and later evaluate a portable research watch
python scripts/evaluate_watchlist.py topvenues-watchlist.json --profile security-20-v6

# Repeat or extend the deterministic manual-audit protocol
python scripts/manual_abstract_audit.py --profile security-20-v6 --sample-size 200
```

Substring and ranked search answer different questions: substring search finds
records that mention text, whereas ranked search orders title, abstract, and
author matches by BM25. Multi-word ranked queries use token semantics.

### With AI assistants

A terminal agent such as Claude Code or Codex CLI can drive the CLI above.
[`AGENTS.md`](AGENTS.md) tells it to answer from the snapshot, cite with the
exported BibTeX, and state the denominator with every number. The assistant does
the reading and writing; TopVenues guarantees that every paper exists and that
every count can be checked. [docs/AI_ASSISTANTS.md](docs/AI_ASSISTANTS.md)
covers desktop and chat-only assistants and gives prompts that work.

## Published papers, frozen evidence

The software evolves; published evidence does not. Each SBSeg 2026 paper is
bound to one release, one snapshot, one SHA-256, and one command, and its numbers
are reproduced from that snapshot, never from whatever the current release
ships. [docs/PAPERS.md](docs/PAPERS.md) is the registry.

| Paper | Snapshot | Reproduce |
| --- | --- | --- |
| Main track: *A Reproducible Corpus and Tooling Substrate for Cybersecurity Literature Reviews* | 9,925 records, 11 venues (`sbseg2026-camera-ready`) | `git checkout sbseg2026-camera-ready && bash reproduce.sh` |
| Tools track: *An Executable Corpus and Research Tool for Cybersecurity Literature Reviews* | 20,305 records, 20 venues (`security-20`) | `bash reproduce.sh --profile security-20` |

Continuous integration re-runs both on every change: the tools-track profile on
Ubuntu and Windows with Python 3.11–3.14, and the main-track release on Ubuntu.
A change that breaks a published result cannot pass.

## One repository

Until v1.10.0, TopVenues was developed in
[`sidneibarbieri/topvenues-tool`](https://github.com/sidneibarbieri/topvenues-tool).
From v1.11.0 on, everything lives here. That repository is archived read-only:
its history and release tags remain available, and the command printed in the
tools-track paper still runs against it unchanged.

## Demonstration

[![TopVenues demonstration](docs/assets/demos/posters/topvenues-demo-v1.14.0.jpg)](https://huggingface.co/datasets/sidneibarbieri/topvenues/resolve/main/assets/demo/topvenues-demo-v1.14.0.en.mp4)

Two minutes and thirty-two seconds in 1920x1080, streamed from Hugging Face.
It follows one path end to end: the list that moves on its own, the idea, one
command on a fresh clone, a search with its exports, where the corpus is
silent, and what a fixed list makes measurable. It shows v1.14.0 on
`security-20-v5`; its counts and venue labels describe that recorded profile.
The current `security-20-v6` corrects 49 WOOT venue labels without changing
the total record count. At 2:12, 16.5× compares flagged with unflagged
preprints (relative risk); against all preprints, conventional lift is 2.5×.

Narration is English. Captions are burned into two files, one
[in English](https://huggingface.co/datasets/sidneibarbieri/topvenues/resolve/main/assets/demo/topvenues-demo-v1.14.0.en.mp4) and one
[in Brazilian Portuguese](https://huggingface.co/datasets/sidneibarbieri/topvenues/resolve/main/assets/demo/topvenues-demo-v1.14.0.pt-BR.mp4); a
[caption-free master](https://huggingface.co/datasets/sidneibarbieri/topvenues/resolve/main/assets/demo/topvenues-demo-v1.14.0.mp4) with sidecar WebVTT is in
[docs/demo/](docs/demo/README.md), with the narration source.

## Scope and extension

Venue names and policies are explicit because they define the scientific
denominator. Adding a venue requires a deliberate configuration change, a
normalization mapping, a coverage check, a new immutable profile snapshot, and a
new release tag. It is not a routine refresh of this object.

Live `download`, `consolidate`, `extract`, and `bibtex` commands are maintenance
operations. They may use changing external services; they do not alter the
committed release snapshot. Unexpected collection errors surface to the caller
rather than being silently converted into successful enrichment.

The released profile disables live refresh controls in the web interface. The
**Dataset lifecycle** page describes the boundary; the controlled
successor-profile procedure is in [docs/PROFILE_REFRESH.md](docs/PROFILE_REFRESH.md).

### Preprints are not in the corpus, and the radar is how you read them early

A record is here because a declared venue published it, so arXiv is not a venue
and no preprint is indexed. The arXiv linkage the main-track paper measures —
29.2% of the 2024–2025 top-4 papers had a matching `cs.CR` preprint, a median of
154 days earlier — is reproduced from the frozen `sbseg2026-camera-ready`
release, which ships the 27,749-record arXiv snapshot and the study that reads
it.

That measurement is only useful if a reader can act on it, so the same rule runs
forward. **Early signal** lists the recent `cs.CR` preprints whose authors
already published in the declared top-4 in the previous four years — the rule
the paper measured at 16.5× — so the work can be read months before a venue
publishes it:

```bash
python scripts/collect_preprint_radar.py --days 45   # query arXiv, apply the rule
python -m src.cli radar --min-papers 3               # read the result
```

The result is `data/radar/preprint-radar.json`, refreshed every Monday by the
`preprint radar` workflow, which reproduces the current profile, collects,
and commits the file only after the radar tests and the interface smoke test
pass on it. It is a separate artifact on purpose: a flagged preprint is **not** a corpus record and is never counted as
one. It joins the corpus only when a declared venue publishes it. Author
matching is by name, which is a candidate identity, not a verified one, and the
measured rate is the calibration: 16 of every 100 flagged preprints reached a
top-4 venue within three years, so most of the list will not. The rule orders
reading; it does not predict acceptance.

The main-track paper's 200-record audit and live baseline comparison are
documented in [docs/COMPANION_FULL_PAPER_EVALUATION.md](docs/COMPANION_FULL_PAPER_EVALUATION.md)
and remain bound to that paper's snapshot. The current corpus has a separate
completed 200-record human audit: 169 records satisfied all three criteria
(84.5%; 95% Wilson interval 78.8%–88.9%). The v3 labels hold for the 14,859
records v5 keeps unchanged in every field, as
`evaluation/security-20-v5/audit_transfer.json` checks. The 427 records v5 adds
carry their own human audit of 60: 59 usable (98.3%; 95% Wilson interval
91.1%–99.7%). The one failure, an abstract whose collection had failed, is now
filled from the publisher record, as `data/adjudication/security-20-v5-abstract-repairs.json`
records. See
[docs/MANUAL_ABSTRACT_AUDIT.md](docs/MANUAL_ABSTRACT_AUDIT.md).

## Distribution boundary

The package bundles the snapshots for `security-20`, `security-20-v3`,
`security-20-v4`, `security-20-v5` and `security-20-v6`. `security-20` is among them because the published
tools-track paper prints `bash reproduce.sh --profile security-20` as its
reviewer's command, and that command runs against a clone with no fetch step.

`security-20-v2` keeps its manifest visible while its unchanged binary stays in
the release tag where it was published. Fetch it explicitly with
`python scripts/fetch_archived_profile.py --profile security-20-v2`, so a
reviewer downloads a superseded corpus only when they actually want to compare
against it.

## Hugging Face

The public dataset is
[sidneibarbieri/topvenues](https://huggingface.co/datasets/sidneibarbieri/topvenues):
a Parquet export of `security-20-v6` whose card records the profile, the source
tag, and the snapshot SHA-256.

```python
from datasets import load_dataset

corpus = load_dataset("sidneibarbieri/topvenues", split="train")
security = corpus.filter(lambda paper: paper["area"] == "security")
```

## Citation

If TopVenues supports your research, cite it, and star this repository so that
other researchers can find it. Which paper to cite depends on what you used:

| You… | Cite |
| --- | --- |
| used TopVenues to search, build a review corpus, export references or rank authors | the tools-track paper (`barbieri2026topvenuestool`), and name the release and profile you used, such as `TopVenues v1.16.6, profile security-20-v6` |
| use or build on the corpus method or its measurements | the main-track paper (`barbieri2026topvenues`) |
| did both | both |

The paper gives the credit that indexes count; the release and profile tell a
reader which snapshot you queried, and [docs/PAPERS.md](docs/PAPERS.md) binds
each one to its SHA-256. GitHub's "Cite this repository" reads
[CITATION.cff](CITATION.cff), which names the software and its single author;
both papers, each with its own author list, are listed there as references.

```bibtex
@inproceedings{barbieri2026topvenues,
  author    = {Sidnei Barbieri and {\'A}gney Lopes Roth Ferraz and Louren{\c{c}}o Alves {Pereira J{\'u}nior}},
  title     = {{TopVenues}: A Reproducible Corpus and Tooling Substrate for Cybersecurity Literature Reviews},
  booktitle = {Anais do XXVI Simp{\'o}sio Brasileiro de Ciberseguran{\c{c}}a (SBSeg 2026)},
  pages     = {1150--1165},
  year      = {2026},
  publisher = {Sociedade Brasileira de Computa{\c{c}}{\~a}o},
  doi       = {10.5753/sbseg.2026.29056},
  url       = {https://sol.sbc.org.br/index.php/sbseg/article/view/44350},
  eprint    = {2606.18320},
  archivePrefix = {arXiv}
}

@inproceedings{barbieri2026topvenuestool,
  author    = {Sidnei Barbieri and {\'A}gney Lopes Roth Ferraz and Louren{\c{c}}o Alves {Pereira J{\'u}nior}},
  title     = {{TopVenues}: An Executable Corpus and Research Tool for Cybersecurity Literature Reviews},
  booktitle = {Anais Estendidos do XXVI Simp{\'o}sio Brasileiro de Ciberseguran{\c{c}}a (SBSeg 2026)},
  pages     = {234--241},
  year      = {2026},
  publisher = {Sociedade Brasileira de Computa{\c{c}}{\~a}o},
  doi       = {10.5753/sbseg_estendido.2026.33733},
  url       = {https://sol.sbc.org.br/index.php/sbseg_estendido/article/view/44470}
}
```

Both DOIs are registered with Crossref and resolve to the SOL pages above.

## Software author

Sidnei Barbieri developed the TopVenues software. For the separate author
lists of the SBSeg papers, see [docs/PAPERS.md](docs/PAPERS.md).

Each published result and the command that reproduces it are in
[docs/PAPERS.md](docs/PAPERS.md). The reviewer guide and artifact README written
for the tools-track evaluation are kept, unchanged, in
[docs/history/](docs/history/).

## License and provenance

The code offered on `main` is free for personal and scientific
noncommercial use under [LICENSE](LICENSE). Commercial use under those
terms requires a separate written license and payment before use.
Previously released versions, including the tagged releases used for
scientific reproduction, keep the terms they were released with.

TopVenues is the subject of a computer program registration application at
the Brazilian National Institute of Industrial Property (INPI), process
BR 51 2026 012244-9, filed on 7 December 2026.

DBLP bibliographic metadata and BibTeX follow DBLP's CC0 terms.
Original abstract text remains subject to its
source terms; the tool records provenance and does not claim ownership of
third-party abstracts. The TopVenues name and mark are described in
[docs/brand/BRAND.md](docs/brand/BRAND.md).
