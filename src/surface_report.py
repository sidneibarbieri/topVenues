"""Compare published surface counts and screen a separate local reading list."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING

from src.landscape import Topic, attention_shares, jensen_shannon
from src.radar import RadarSnapshot, load_radar, radar_path
from src.tiers import TOP4, tier_for

if TYPE_CHECKING:
    from src.collector import Collector

SOURCE = "https://arxiv.org/abs/2612.22662v1"
# Tables 2 and 11. Rows are classified items only, not the full populations.
SURFACES = ("edge", "iot", "browser", "os", "mobile", "client", "enterprise", "ics")
MODELS = {
    "qwen": (119, 493, 257, 337, 340, 75, 261, 93),
    "mistral": (162, 417, 268, 444, 338, 166, 647, 62),
}
RECORDS = {"kev": (270, 109, 157, 331, 89, 156, 449, 10), "p0": (8, 0, 124, 111, 84, 52, 21, 0)}
GATEWAY = {
    "shared": 90,
    "qwen_only": 29,
    "mistral_only": 72,
    "cs_cr_2024_2025": {"days": 150, "either": [4, 71], "both": [1, 34]},
}
# A paper can mention multiple surfaces. Matches never enter the benchmark.
PATTERNS = {
    "edge": r"VPNs?|firewalls?|middleboxes|middlebox|network appliances?|security gateways?|load balancers?",
    "iot": r"IoT|firmware|smart homes?|embedded devices?|home routers?|IP cameras?",
    "browser": r"browsers?|WebKit|Chrom(?:e|ium)|Firefox|JavaScript engines?",
    "os": r"kernels?|operating systems?|device drivers?|hypervisors?",
    "mobile": r"Android|iOS|iPhones?|smartphones?|mobile apps?|basebands?",
    "client": r"PDF (?:readers?|viewers?)|mail clients?|media players?|Microsoft Office|Adobe Reader",
    "enterprise": r"web (?:applications?|servers?)|server-side|database servers?|mail servers?|SQL injection",
    "ics": r"industrial control|SCADA|PLCs?|programmable logic controllers?|smart grids?",
}


def benchmark(model: str, record: str) -> dict:
    papers = dict(zip(SURFACES, MODELS[model], strict=True))
    entries = dict(zip(SURFACES, RECORDS[record], strict=True))
    research = attention_shares(papers)
    reference = attention_shares(entries)
    return {
        "source": SOURCE,
        "model": model,
        "record": record,
        "papers": sum(papers.values()),
        "entries": sum(entries.values()),
        "paper_counts": papers,
        "entry_counts": entries,
        "gap_pp": {key: 100 * (research[key] - reference[key]) for key in SURFACES},
        "jsd_bits": jensen_shannon(research, reference),
        "gateway_audit": GATEWAY,
    }


def surface_report(collector: Collector, root: Path, surface: str, model: str, record: str) -> dict:
    mentions = scan(collector.db.db_path, surface, load_radar(radar_path(root)))
    mentions["profile"] = collector.config.profile_id or "configured"
    mentions["partial_years"] = sorted(collector.config.partial_years)
    return {"study": benchmark(model, record), "mentions": mentions}


def scan(database: Path, surface: str, radar: RadarSnapshot | None) -> dict:
    pattern = Topic(name=surface, patterns=[rf"\b(?:{PATTERNS[surface]})\b"]).regex()

    def evidence(title: str, abstract: str | None) -> dict | None:
        title_hit = pattern.search(title or "")
        abstract_hit = pattern.search(abstract or "")
        match = title_hit or abstract_hit
        if not match:
            return None
        field = "both" if title_hit and abstract_hit else "title" if title_hit else "abstract"
        return {"title": title, "evidence": field, "term": match.group()}

    years: dict[int, dict[str, int]] = {}
    candidates = []
    seen = set()
    query = """SELECT key, paper_id, title, abstract, event, year FROM papers
               WHERE year IS NOT NULL ORDER BY year DESC, key, paper_id"""
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        for key, paper_id, title, abstract, event, year in connection.execute(query):
            identity = key or paper_id
            if tier_for(event) != TOP4 or identity in seen:
                continue
            seen.add(identity)
            counts = years.setdefault(int(year), {"papers": 0, "matches": 0, "missing_abstract": 0})
            counts["papers"] += 1
            counts["missing_abstract"] += int(not (abstract or "").strip())
            hit = evidence(title, abstract)
            if hit:
                counts["matches"] += 1
                candidates.append(
                    dict(hit, key=key, paper_id=paper_id, venue=event, year=int(year))
                )

    feed = None
    if radar is not None:
        feed = {
            "retrieved_at": radar.retrieved_at,
            "profile": radar.profile_id,
            "fingerprint": radar.corpus_fingerprint,
            "flagged": len(radar.flagged),
            "matches": [
                dict(hit, submitted=item.submitted, arxiv_id=item.arxiv_id)
                for item in radar.flagged
                if (hit := evidence(item.title, item.abstract))
            ],
        }
    return {
        "surface": surface,
        "scope": TOP4,
        "pattern": pattern.pattern,
        "years": years,
        "candidates": candidates,
        "radar": feed,
    }
