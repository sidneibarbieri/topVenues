"""Tests for the topic landscape (year-by-year attention over a taxonomy)."""

from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import pytest
from click.testing import CliRunner
from pydantic import ValidationError

from src.landscape import (
    Taxonomy,
    herfindahl,
    jensen_shannon,
    load_taxonomy,
    normalized_entropy,
    topic_landscape,
)

REPO = Path(__file__).resolve().parents[1]


def _corpus(db_path: Path) -> None:
    connection = sqlite3.connect(db_path)
    connection.execute(
        "create table papers (paper_id text, key text, event text, year int,"
        " title text, abstract text)"
    )
    connection.executemany(
        "insert into papers values (?, ?, ?, ?, ?, ?)",
        [
            ("p1", "k1", "ACM CCS", 2024, "Fuzzing VPN gateways", ""),
            ("p1-dup", "k1", "ACM CCS", 2024, "Fuzzing VPN gateways", ""),
            ("p2", "k2", "IEEE S&P", 2024, "Kernel exploits", "A study of the Linux kernel"),
            ("p3", "k3", "NDSS", 2025, "Android permissions", None),
            ("p4", "k4", "TrustCom", 2025, "Firewall policies", ""),
            ("p5", "k5", "NDSS", 2025, "Unrelated cryptography", "Lattices."),
        ],
    )
    connection.commit()
    connection.close()


def _taxonomy(reference: dict[str, float] | None = None) -> Taxonomy:
    return Taxonomy.model_validate(
        {
            "name": "test",
            "topics": [
                {"name": "edge", "patterns": [r"\bvpns?\b", r"\bfirewalls?\b"]},
                {"name": "os", "patterns": [r"\bkernels?\b"]},
                {"name": "mobile", "patterns": [r"\bandroid\b"]},
            ],
            "reference": reference,
        }
    )


def test_each_year_is_normalized_by_its_own_corpus(tmp_path: Path) -> None:
    db = tmp_path / "papers.db"
    _corpus(db)
    result = topic_landscape(db, _taxonomy())
    by_year = {row.year: row for row in result.years}
    # The duplicated DBLP key counts once: 2024 has two papers, not three.
    assert by_year[2024].papers == 2
    assert by_year[2024].fraction_of_papers["edge"] == pytest.approx(0.5)
    assert by_year[2025].papers == 3
    assert by_year[2025].matches == {"edge": 1, "os": 0, "mobile": 1}
    assert result.pooled.papers == 5


def test_tier_scope_restricts_both_numerator_and_denominator(tmp_path: Path) -> None:
    db = tmp_path / "papers.db"
    _corpus(db)
    result = topic_landscape(db, _taxonomy(), allowed_tiers=frozenset({"top-4"}))
    by_year = {row.year: row for row in result.years}
    assert by_year[2025].papers == 2  # TrustCom leaves the scope
    assert by_year[2025].matches["edge"] == 0


def test_concentration_bounds() -> None:
    even = {"a": 0.25, "b": 0.25, "c": 0.25, "d": 0.25}
    single = {"a": 1.0, "b": 0.0, "c": 0.0, "d": 0.0}
    assert herfindahl(even) == pytest.approx(0.25)
    assert herfindahl(single) == pytest.approx(1.0)
    assert normalized_entropy(even) == pytest.approx(1.0)
    assert normalized_entropy(single) == pytest.approx(0.0)


def test_jensen_shannon_is_zero_for_identical_and_one_for_disjoint() -> None:
    assert jensen_shannon({"a": 0.5, "b": 0.5}, {"a": 0.5, "b": 0.5}) == pytest.approx(0.0)
    assert jensen_shannon({"a": 1.0, "b": 0.0}, {"a": 0.0, "b": 1.0}) == pytest.approx(1.0)
    value = jensen_shannon({"a": 0.9, "b": 0.1}, {"a": 0.1, "b": 0.9})
    assert 0 < value < 1 and not math.isnan(value)


def test_reference_divergence_is_reported_and_normalized(tmp_path: Path) -> None:
    db = tmp_path / "papers.db"
    _corpus(db)
    result = topic_landscape(db, _taxonomy({"edge": 2, "os": 1, "mobile": 1}))
    assert all(row.divergence_from_reference is not None for row in result.years)


def test_reference_must_name_known_topics(tmp_path: Path) -> None:
    db = tmp_path / "papers.db"
    _corpus(db)
    with pytest.raises(ValueError, match="outside the taxonomy"):
        topic_landscape(db, _taxonomy({"satellites": 1.0}))


def test_invalid_patterns_and_duplicate_topics_are_rejected() -> None:
    with pytest.raises(ValidationError):
        Taxonomy.model_validate({"name": "x", "topics": [{"name": "a", "patterns": ["("]}]})
    with pytest.raises(ValidationError):
        Taxonomy.model_validate(
            {
                "name": "x",
                "topics": [{"name": "a", "patterns": ["x"]}, {"name": "a", "patterns": ["y"]}],
            }
        )


def test_the_shipped_example_taxonomy_loads() -> None:
    taxonomy = load_taxonomy(REPO / "docs" / "taxonomies" / "attack-surfaces.yaml")
    assert len(taxonomy.topics) >= 5


def test_the_command_prints_a_landscape(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from src import cli as cli_module

    db = tmp_path / "papers.db"
    _corpus(db)

    class _Db:
        db_path = db

    class _Config:
        partial_years: list[int] = []

    class _Collector:
        def __init__(self, base_dir: object = None) -> None:
            self.db = _Db()
            self.config = _Config()

    monkeypatch.setattr(cli_module, "Collector", _Collector)
    taxonomy_file = tmp_path / "taxonomy.yaml"
    taxonomy_file.write_text(
        "name: t\ntopics:\n  - name: edge\n    patterns: ['\\bvpns?\\b']\n", encoding="utf-8"
    )
    out = tmp_path / "landscape.json"
    result = CliRunner().invoke(
        cli_module.cli,
        ["landscape", "--taxonomy", str(taxonomy_file), "--json-out", str(out)],
    )
    assert result.exit_code == 0, result.output
    assert "edge" in result.output
    assert '"taxonomy": "t"' in out.read_text(encoding="utf-8")
