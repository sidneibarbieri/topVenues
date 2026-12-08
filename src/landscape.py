"""Topic landscape: where a community's attention goes, year by year.

A *taxonomy* names a set of topics, each defined by regular expressions over a
paper's title and abstract. The landscape reports, for every year, the fraction of
that year's papers matching each topic (the heat map of Sekar's "streetlight"
analysis of SIGCOMM), how concentrated attention is, and, when a reference
distribution is given, how far the attention distribution sits from it.

Two properties keep the numbers honest:

* every share is normalized by the size of the same year's corpus within the same
  scope, so corpus growth never reads as topic growth;
* a match means the paper *mentions* the topic, not that the topic is its subject.
  Use the landscape to compare topics against each other and over time; validate a
  sample of matches before treating a share as the volume of work on a subject.
"""

from __future__ import annotations

import math
import re
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path

import yaml
from pydantic import BaseModel, Field, field_validator

from src.tiers import tier_for


class Topic(BaseModel):
    """One topic of a taxonomy and the patterns that detect it."""

    name: str
    patterns: list[str] = Field(min_length=1)

    @field_validator("patterns")
    @classmethod
    def patterns_compile(cls, patterns: list[str]) -> list[str]:
        for pattern in patterns:
            try:
                re.compile(pattern)
            except re.error as error:
                raise ValueError(f"invalid pattern {pattern!r}: {error}") from error
        return patterns

    def regex(self) -> re.Pattern[str]:
        return re.compile("|".join(f"(?:{p})" for p in self.patterns), re.IGNORECASE)


class Taxonomy(BaseModel):
    """A named set of topics, optionally with a reference distribution over them."""

    name: str
    topics: list[Topic] = Field(min_length=1)
    reference: dict[str, float] | None = None
    reference_source: str | None = None

    @field_validator("topics")
    @classmethod
    def names_are_unique(cls, topics: list[Topic]) -> list[Topic]:
        names = [topic.name for topic in topics]
        if len(names) != len(set(names)):
            raise ValueError("topic names must be unique")
        return topics

    def topic_names(self) -> list[str]:
        return [topic.name for topic in self.topics]


class YearLandscape(BaseModel):
    """Attention in one year."""

    year: int
    papers: int
    matches: dict[str, int]
    fraction_of_papers: dict[str, float]
    share_of_attention: dict[str, float]
    herfindahl: float
    normalized_entropy: float
    divergence_from_reference: float | None = None


class Landscape(BaseModel):
    """The whole landscape plus the pooled view over every year in scope."""

    taxonomy: str
    years: list[YearLandscape]
    pooled: YearLandscape


def load_taxonomy(path: Path) -> Taxonomy:
    return Taxonomy.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


def attention_shares(matches: dict[str, int]) -> dict[str, float]:
    """Each topic's part of all topic matches (sums to 1 when anything matched)."""
    total = sum(matches.values())
    return {name: (count / total if total else 0.0) for name, count in matches.items()}


def herfindahl(shares: dict[str, float]) -> float:
    """Herfindahl-Hirschman index: 1/n for even attention, 1 for a single topic."""
    return sum(share * share for share in shares.values())


def normalized_entropy(shares: dict[str, float]) -> float:
    """Shannon entropy divided by its maximum: 1 for even attention, 0 for one topic."""
    if len(shares) < 2:
        return 0.0
    entropy = -sum(share * math.log(share) for share in shares.values() if share > 0)
    return entropy / math.log(len(shares))


def jensen_shannon(first: dict[str, float], second: dict[str, float]) -> float:
    """Jensen-Shannon divergence in bits, 0 (identical) to 1 (disjoint)."""
    keys = sorted(set(first) | set(second))
    p = [first.get(key, 0.0) for key in keys]
    q = [second.get(key, 0.0) for key in keys]
    m = [(a + b) / 2 for a, b in zip(p, q, strict=True)]

    def kullback_leibler(a: list[float], b: list[float]) -> float:
        return sum(x * math.log2(x / y) for x, y in zip(a, b, strict=True) if x > 0)

    return (kullback_leibler(p, m) + kullback_leibler(q, m)) / 2


def _normalized_reference(taxonomy: Taxonomy) -> dict[str, float] | None:
    if taxonomy.reference is None:
        return None
    unknown = set(taxonomy.reference) - set(taxonomy.topic_names())
    if unknown:
        raise ValueError(f"reference names topics outside the taxonomy: {sorted(unknown)}")
    weights = {name: taxonomy.reference.get(name, 0.0) for name in taxonomy.topic_names()}
    total = sum(weights.values())
    if total <= 0:
        raise ValueError("reference weights must sum to a positive number")
    return {name: weight / total for name, weight in weights.items()}


def _year_view(
    year: int,
    papers: int,
    matches: Counter[str],
    names: list[str],
    reference: dict[str, float] | None,
) -> YearLandscape:
    counts = {name: matches[name] for name in names}
    shares = attention_shares(counts)
    return YearLandscape(
        year=year,
        papers=papers,
        matches=counts,
        fraction_of_papers={name: (counts[name] / papers if papers else 0.0) for name in names},
        share_of_attention=shares,
        herfindahl=herfindahl(shares),
        normalized_entropy=normalized_entropy(shares),
        divergence_from_reference=(
            jensen_shannon(shares, reference) if reference and sum(counts.values()) else None
        ),
    )


def topic_landscape(
    db_path: Path,
    taxonomy: Taxonomy,
    *,
    year_start: int | None = None,
    allowed_tiers: frozenset[str] | None = None,
) -> Landscape:
    """Count, per year, how many papers in scope mention each topic.

    A paper is counted once per DBLP key, so duplicated rows never inflate a year.
    """
    names = taxonomy.topic_names()
    detectors = {topic.name: topic.regex() for topic in taxonomy.topics}
    reference = _normalized_reference(taxonomy)

    papers_by_year: Counter[int] = Counter()
    matches_by_year: dict[int, Counter[str]] = defaultdict(Counter)
    with sqlite3.connect(db_path) as connection:
        rows = connection.execute(
            "select key, event, year, title, coalesce(abstract, '') "
            "from papers where year is not null group by coalesce(key, paper_id)"
        )
        for _key, event, year, title, abstract in rows:
            year = int(year)
            if year_start is not None and year < year_start:
                continue
            if allowed_tiers is not None and tier_for(event) not in allowed_tiers:
                continue
            papers_by_year[year] += 1
            text = f"{title or ''} {abstract}"
            for name, detector in detectors.items():
                if detector.search(text):
                    matches_by_year[year][name] += 1

    years = [
        _year_view(year, papers_by_year[year], matches_by_year[year], names, reference)
        for year in sorted(papers_by_year)
    ]
    pooled_matches: Counter[str] = sum(matches_by_year.values(), Counter())
    pooled = _year_view(0, sum(papers_by_year.values()), pooled_matches, names, reference)
    return Landscape(taxonomy=taxonomy.name, years=years, pooled=pooled)
