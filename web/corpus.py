"""Cached reads of the open corpus."""

import asyncio
import json
import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

from src.awards import awards_directory, build_corpus_award_map
from src.collector import Collector
from src.database import require_corpus
from src.release_identity import ReleaseIdentity, identity_from_manifest
from src.tiers import tiers_in_scope
from web.i18n import month_and_year, t

# `streamlit run web/app.py` puts web/ on sys.path rather than the repository
# root, so every first-party import below depends on this running first.
ARTIFACT_ROOT = Path(__file__).resolve().parents[1]


def run_async(coro):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


@st.cache_resource(show_spinner=False)
def load_collector() -> Collector:
    """Open the corpus anchored at the artifact root, independent of the shell's
    working directory, and report a missing corpus instead of showing an empty one.
    """
    collector = Collector(base_dir=ARTIFACT_ROOT)
    require_corpus(collector.db.db_path, collector.db.snapshot_path)
    collector.papers = collector._load_papers_from_disk()
    return collector


@st.cache_data(show_spinner=False)
def corpus_award_map() -> dict[str, list[str]]:
    """Cached map of corpus paper_id -> award labels (empty if no award tables)."""
    db_path = load_collector().db.db_path
    awards_dir = awards_directory()
    if not awards_dir.exists():
        return {}
    return build_corpus_award_map(awards_dir, db_path)


@st.cache_data(show_spinner=False)
def cached_topic_trend(db_path: str, topic: str, area: str | None, tier_scope: str) -> dict:
    from src.analytics import topic_trend

    return topic_trend(Path(db_path), topic, area=area, allowed_tiers=tiers_in_scope(tier_scope))


@st.cache_data(show_spinner=False)
def cached_reference_authors(
    db_path: str,
    topic: str | None,
    area: str | None,
    position: str,
    tier_scope: str,
    ranking_metric: str,
    limit: int,
) -> list[dict]:
    from src.analytics import reference_authors

    return reference_authors(
        Path(db_path),
        topic=topic,
        area=area,
        position=position,
        limit=limit,
        awards_dir=awards_directory(),
        allowed_tiers=tiers_in_scope(tier_scope),
        ranking_metric=ranking_metric,
    )


@st.cache_data(show_spinner=False)
def cached_authorship_shifts(
    db_path: str, topic: str | None, area: str | None, tier_scope: str, limit: int
) -> list[dict]:
    from src.research_intelligence import authorship_shifts

    shifts = authorship_shifts(
        Path(db_path),
        topic=topic,
        area=area,
        allowed_tiers=tiers_in_scope(tier_scope),
        limit=limit,
    )
    return [shift.model_dump() for shift in shifts]


@st.cache_data(show_spinner=False)
def cached_emerging_researchers(
    db_path: str, topic: str | None, area: str | None, tier_scope: str, limit: int
) -> list[dict]:
    from src.research_intelligence import emerging_researchers

    return [
        signal.model_dump()
        for signal in emerging_researchers(
            Path(db_path),
            topic=topic,
            area=area,
            allowed_tiers=tiers_in_scope(tier_scope),
            limit=limit,
        )
    ]


@st.cache_data(show_spinner=False)
def cached_audit_sample(db_path: str, sample_size: int) -> pd.DataFrame:
    from src.manual_audit import build_audit_sample

    return build_audit_sample(Path(db_path), sample_size=sample_size)


@st.cache_data(show_spinner=False)
def release_identity(profile_id: str) -> ReleaseIdentity:
    """Reader- and auditor-facing names for the active release."""
    manifest_path = ARTIFACT_ROOT / "data" / "profiles" / profile_id / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return identity_from_manifest(profile_id, manifest)


def reader_label(identity: ReleaseIdentity) -> str:
    return identity.reader_label_in(month_and_year, t("{count} venues"))


# A venue whose abstracts were never harvested looks like a venue without
# research on the topic. The coverage table lives on the Insights page, far
# from where the risk is actually taken, so the gap is also stated here at the
# moment an abstract query is run.
ABSTRACT_COVERAGE_FLOOR = 0.95


@st.cache_data(show_spinner=False)
def abstract_coverage_by_venue(db_path: str) -> dict[str, tuple[int, int]]:
    """Per venue: records carrying an abstract, and records in total."""
    coverage: dict[str, tuple[int, int]] = {}
    with sqlite3.connect(db_path) as conn:
        for venue, total, with_abstract in conn.execute(
            "SELECT event, COUNT(*), "
            "SUM(CASE WHEN abstract IS NOT NULL AND TRIM(abstract) <> '' THEN 1 ELSE 0 END) "
            "FROM papers GROUP BY event"
        ):
            if total:
                coverage[venue] = (int(with_abstract or 0), int(total))
    return coverage
