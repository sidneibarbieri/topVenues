# How to use TopVenues

[Português](GUIA.md) · [Project page](https://sidneibarbieri.github.io/topVenues/?lang=en)

TopVenues gathers the papers published from 2019 to 2026 at 20 cybersecurity
venues (ACM CCS, IEEE S&P, USENIX Security, NDSS and 16 more) in one frozen
snapshot with a SHA-256. You search it, see trends, find who publishes on a
topic and export references, and anyone can rebuild the same list.

This guide is organised by task: each shows the clicks in the interface, the
equivalent command, and what you end up with.

## First, without installing anything

The [search box on the project page](https://sidneibarbieri.github.io/topVenues/?lang=en#try)
runs in your browser over the same snapshot. It searches titles or authors with
the command line's own rule, shows papers per year, venues and the most
frequent authors, and downloads BibTeX (identical to the tool's export) or a
CSV. It also writes the methods sentence with release, profile and SHA-256.

Install the tool when you need abstract search, relevance ranking, topic
trends, Researcher Radar, reading notes or the early signal.

## Install in three steps

Requirements: Python 3.11–3.14 and Git. No account, API key or GPU.

**macOS and Linux**

```bash
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-frozen.txt
python -m streamlit run web/app.py
```

**Windows (PowerShell)**

```powershell
git clone --depth 1 --branch v1.16.6 https://github.com/sidneibarbieri/topVenues.git
cd topVenues
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-frozen.txt
python -m streamlit run web/app.py
```

Your browser opens `http://localhost:8501`. Next time, activate `.venv` and run
the last line. Without Git, download the
[release ZIP](https://github.com/sidneibarbieri/topVenues/archive/refs/tags/v1.16.6.zip).
With Docker, `docker compose up` starts the same interface. To check everything
(the snapshot's SHA-256 and the test suite), run `bash reproduce.sh --profile
security-20-v6`, or `reproduce.ps1` on Windows.

The interface speaks English and Portuguese; the switch is at the top of the
sidebar.

The commands below run inside the `topVenues` folder, with `.venv` active.

## 1. Find related work for your paper

1. Open **Search**.
2. Type the topic in **Ranked search (BM25)**. To keep only ACM CCS, IEEE S&P,
   USENIX Security and NDSS, set **Venue tier scope** to **Security top-4**.
3. Click a row: **Paper details** shows the abstract, the DOI and the BibTeX
   entry with its `\cite{}`.
4. **Export BibTeX** downloads every result.

```bash
python -m src.cli --profile security-20-v6 search --rank "memory safety" --tier-scope "Security top-4" --limit 20
python -m src.cli --profile security-20-v6 export --format bibtex -T "memory safety" \
  --tier-scope "Security top-4" -o related.bib
```

You get a ranked reading list and a `.bib` file for Overleaf (upload it and use
`\bibliography{related}`), Zotero or Mendeley (*File → Import*).

## 2. Build the candidate set of a systematic review

1. In **Search**, keep **All declared venues** unless your protocol justifies a
   narrower scope.
2. Combine **Topic / tech** (title or abstract), **Year** and, under
   **Abstract & citation**, set **Abstract availability / length** to **Has
   abstract** when screening needs one.
3. **Export CSV** and screen in a spreadsheet or in Rayyan. Or mark status,
   tags and notes in **Your notes**, then **Export notes**.
4. In your methods section, name the release, profile and SHA-256.

```bash
python -m src.cli --profile security-20-v6 export --format csv -T "ransomware" -o candidates.csv
```

A methods sentence to adapt:

> On YYYY-MM-DD, we queried TopVenues v1.16.6 (profile security-20-v6;
> snapshot SHA-256 bce4d3166c1bbe5ff67a940f6a3f3d9c20adfd9418ca3a1e3dd0746bb83b95d5),
> which holds 15,286 records from 20 venues, 2019 to 2026. We selected the
> records whose title or abstract contains “…”, which returned *N* records.

TopVenues fixes the denominator; inclusion is still your decision.

## 3. See whether a topic is growing

1. Open **Insights** and go to **Topic trend**.
2. Type the topic and choose the **Venue tier scope**.
3. Read both charts: papers per year, and the share of that year's corpus. Use
   the share when you compare years, because the venues publish more every
   year.

Each bar leads to the papers behind it. The last year is partial: DBLP had not
yet listed every 2026 proceedings when the snapshot was built.

## 4. Find who works on a topic

1. Open **Insights** and go to **Researcher Radar**.
2. Type the topic; choose any, first or last author, and the venue tier.
3. Pick a name to see the yearly trajectory and the direct coauthors.
   **Download author shortlist (CSV)** keeps the list.

```bash
python -m src.cli --profile security-20-v6 authors --topic "fuzzing" --tier-scope "Security top-4" --position last
```

Names are counted by exact DBLP identity, as papers in this corpus; the list
does not measure quality or impact. Useful for finding an advisor, a committee
member, a collaborator or a speaker.

## 5. Start from the award-winning papers

1. In **Search**, open **Awards** and tick **Award winners only**.
2. Add a topic, or leave it empty to list every award.

```bash
python -m src.cli --profile security-20-v6 search --award -T "privacy"
```

Best and Distinguished Paper awards come from the official award pages of the
venues that publish them.

## 6. Keep up with new preprints

1. Open **Early signal**: recent arXiv `cs.CR` preprints with a coauthor who
   already published in the top-4, refreshed every week.
2. To follow particular people, download a watchlist in **Researcher Radar**
   and check it against a later release (`scripts/evaluate_watchlist.py`).

```bash
python -m src.cli radar --limit 20
```

It is a triage signal measured in the main-track paper, not a quality
judgement. Names are matched by spelling: confirm identity before citing.

## 7. Map where a field's attention goes

Write the topics you care about in a small YAML file (a name and a few patterns
each; `docs/taxonomies/attack-surfaces.yaml` is an example) and ask for the
landscape:

```bash
python -m src.cli landscape --taxonomy docs/taxonomies/attack-surfaces.yaml --tier-scope "Security top-4"
```

Each cell is the share of that year's papers whose title or abstract mentions
the topic, so corpus growth never looks like topic growth. The table also shows
how concentrated attention is, and, if the file gives a `reference`
distribution (for example, what attackers exploit), how far attention sits from
it. `--json-out` saves every number. A mention is not the paper's subject:
read a sample of matches before reporting a share as the volume of work.

## 8. Compare research with documented exploitation

Open **Research intelligence** and keep **Edge appliances** and **Qwen** selected.
Of the papers assigned to one of eight surfaces, 119/1,975 (6.0%) focus on edge
appliances. The corresponding share in CISA's Known Exploited Vulnerabilities
catalog is 270/1,571 (17.2%). Switch to **Project Zero**: 8/400 (2.0%).
The gap (papers minus entries) changes from −11.2 to +4.0 percentage points.
These records cover different populations. Neither measures incident frequency.

```bash
python -m src.cli --profile security-20-v6 surfaces --surface edge --model qwen --record p0 > surfaces.json
```

The JSON separates two questions:

- `study` uses [Streetlight](https://arxiv.org/abs/2612.22662v1) (Tables 2 and 11,
  6,098 papers, 2019–2026). Switch to Mistral to check sensitivity to the classifier.
  Shares and Jensen–Shannon divergence use the published counts, with no inference
  or connection to another repository. The gateway audit concerns edge appliances only.
- `mentions` searches titles and abstracts in the active profile's security top four.
  Check the matched field and open the DBLP record. A mention can be incidental.
  Review missing abstracts and partial years before comparing years. Flagged preprints
  come from a separate radar snapshot, if available. Year and field filters narrow
  the on-screen list only. The JSON always includes all candidates for the surface.

## Only the data, or with an AI assistant

The same snapshot is on
[Hugging Face](https://huggingface.co/datasets/sidneibarbieri/topvenues) as
Parquet:

```python
from datasets import load_dataset

corpus = load_dataset("sidneibarbieri/topvenues", split="train")
```

Claude Code or Codex can drive the command line and answer from the snapshot;
see [AI_ASSISTANTS.md](AI_ASSISTANTS.md).

## How to cite

Used TopVenues to search, build a corpus, export references or rank authors?
Cite the SBSeg 2026 tools-track paper
(DOI [10.5753/sbseg_estendido.2026.33733](https://doi.org/10.5753/sbseg_estendido.2026.33733))
and name the release and profile, such as `v1.16.6 · security-20-v6`. The
BibTeX is in the [README](../README.md#citation).

Questions or problems: open an
[issue](https://github.com/sidneibarbieri/topVenues/issues), in English or
Portuguese.
