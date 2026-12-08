"""Build the in-browser search index that the project page queries.

The page lets a visitor try TopVenues before installing it. It searches the
same snapshot the tool ships, with the tool's own semantics, so a count seen
on the page is the count the command line returns:

* a title or author query is a case-insensitive substring match, as the CLI's
  ``--title`` and ``--author`` options (SQL ``LIKE``);
* rows keep the CLI's order (``year DESC, event, title``), so an exported
  BibTeX file is byte-identical to ``python -m src.cli export --format bibtex``;
* venue tiers and paper awards come from ``src/tiers.py`` and ``src/awards.py``.

Only DBLP metadata (CC0) and the BibTeX the tool exports are published.
Abstracts stay under their publishers' terms and are not copied to the page;
the installed tool searches them.

Two files are written so the page stays light: ``records.json`` (titles,
authors, venue, year, links, awards) is fetched when the visitor first uses the
search box, and ``bibtex.json`` only when they download BibTeX.
"""

from __future__ import annotations

import gzip
import json
import shutil
import sqlite3
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

DOI_PREFIX = "https://doi.org/"
ROW_QUERY = (
    "SELECT paper_id, title, authors, event, year, ee, key, bibtex "
    "FROM papers ORDER BY year DESC, event, title"
)


@dataclass(frozen=True)
class SearchIndex:
    """The two payloads published under ``assets/search/<profile>/``."""

    records: dict
    bibtex: list[str]


def compact_link(electronic_edition: str | None) -> str:
    """Store a DOI without its resolver prefix; keep any other URL whole."""
    if not electronic_edition:
        return ""
    if electronic_edition.startswith(DOI_PREFIX):
        return electronic_edition[len(DOI_PREFIX) :]
    return electronic_edition


def materialize(snapshot_gz: Path, workdir: Path) -> Path:
    """Decompress the released snapshot into a disposable SQLite file."""
    database = workdir / "papers.db"
    with gzip.open(snapshot_gz, "rb") as source, database.open("wb") as target:
        shutil.copyfileobj(source, target)
    return database


def tool_modules(repository: Path):
    """The tool's tier and award logic, so the page cannot drift from the CLI."""
    if str(repository) not in sys.path:
        sys.path.insert(0, str(repository))
    from src import awards, tiers

    return tiers, awards


def read_index(database: Path, repository: Path, profile: str, sha256: str) -> SearchIndex:
    tiers, awards = tool_modules(repository)
    award_map = awards.build_corpus_award_map(awards.awards_directory(repository), database)
    connection = sqlite3.connect(database)
    try:
        rows = connection.execute(ROW_QUERY).fetchall()
    finally:
        connection.close()

    venues = sorted({row[3] for row in rows})
    venue_index = {venue: position for position, venue in enumerate(venues)}
    records = [
        [
            title,
            authors or "",
            venue_index[event],
            year,
            compact_link(ee),
            key or "",
            "; ".join(award_map.get(paper_id, ())),
        ]
        for paper_id, title, authors, event, year, ee, key, _ in rows
    ]
    payload = {
        "profile": profile,
        "sha256": sha256,
        "records": len(records),
        "fields": ["title", "authors", "venue", "year", "link", "dblp_key", "award"],
        "venues": venues,
        "top4": [venue_index[v] for v in venues if tiers.tier_for(v) == tiers.TOP4],
        "rows": records,
    }
    return SearchIndex(records=payload, bibtex=[row[7] or "" for row in rows])


def write_index(repository: Path, profile: str, sha256: str, out: Path) -> Path:
    """Write ``records.json`` and ``bibtex.json``; return their directory."""
    snapshot = repository / "data" / "profiles" / profile / "papers.db.gz"
    target = out / "assets" / "search" / profile
    target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as workdir:
        index = read_index(materialize(snapshot, Path(workdir)), repository, profile, sha256)
    compact = {"ensure_ascii": False, "separators": (",", ":")}
    (target / "records.json").write_text(json.dumps(index.records, **compact), encoding="utf-8")
    (target / "bibtex.json").write_text(json.dumps(index.bibtex, **compact), encoding="utf-8")
    return target


ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def like_matches(text: str | None, query: str) -> bool:
    """SQLite ``LIKE '%query%'``: a substring match that ignores ASCII case only.

    This is what the CLI's ``--title`` and ``--author`` do; the page's script
    applies the same rule, so both return the same rows.
    """
    return query.translate(ASCII_LOWER) in (text or "").translate(ASCII_LOWER)
