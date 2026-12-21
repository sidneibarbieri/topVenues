import json
import sqlite3

import pytest

from src.radar import FlaggedPreprint, RadarSnapshot
from src.surface_report import benchmark, scan


def test_reference_reversal_and_denominators():
    kev = benchmark("qwen", "kev")
    zero = benchmark("qwen", "p0")
    assert (kev["papers"], kev["entries"], zero["entries"]) == (1975, 1571, 400)
    assert kev["gap_pp"]["edge"] == pytest.approx(100 * (119 / 1975 - 270 / 1571))
    assert zero["gap_pp"]["edge"] > 0
    assert kev["jsd_bits"] == pytest.approx(0.127897286)
    assert benchmark("mistral", "p0")["jsd_bits"] == pytest.approx(0.216950220)
    assert benchmark("mistral", "kev")["papers"] == 2504


def test_scan_keeps_mentions_separate_from_preprints(tmp_path):
    database = tmp_path / "papers.db"
    with sqlite3.connect(database) as connection:
        connection.execute("create table papers (key, paper_id, title, abstract, event, year)")
        connection.executemany(
            "insert into papers values (?,?,?,?,?,?)",
            [
                ("a", 1, "VPN", None, "NDSS", 2024),
                ("a", 2, "VPN", None, "NDSS", 2024),
                ("b", 3, "Study", "VPN and firewall", "ACM CCS", 2024),
                ("c", 4, "Firewalls", "VPN", "USENIX Security", 2025),
                ("d", 5, "VPN", "", "HotNets", 2024),
                ("e", 6, "Other", "None", "NDSS", 2024),
            ],
        )
    result = scan(database, "edge", None)
    assert result["years"][2024] == {"papers": 3, "matches": 2, "missing_abstract": 1}
    assert [row["evidence"] for row in result["candidates"]] == ["both", "title", "abstract"]
    assert result["radar"] is None
    assert json.loads(json.dumps(result))["surface"] == "edge"


def test_flagged_matches_do_not_inflate_proceedings(tmp_path):
    database = tmp_path / "empty.db"
    with sqlite3.connect(database) as connection:
        connection.execute("create table papers (key, paper_id, title, abstract, event, year)")
    preprint = FlaggedPreprint(
        arxiv_id="test",
        title="VPN",
        authors=[],
        abstract="",
        submitted="2025-01-01",
        url="",
        prior_authors=[],
    )
    radar = RadarSnapshot(
        retrieved_at="2025-01-02",
        category="cs.CR",
        submitted_since="2025-01-01",
        profile_id="test",
        corpus_fingerprint="fixture",
        tracked_tier="Security top-4",
        considered=2,
        flagged=[preprint, preprint.model_copy(update={"title": "Other", "arxiv_id": "other"})],
    )
    result = scan(database, "edge", radar)
    assert result["years"] == {}
    assert result["candidates"] == []
    assert result["radar"]["flagged"] == 2
    assert [row["arxiv_id"] for row in result["radar"]["matches"]] == ["test"]
