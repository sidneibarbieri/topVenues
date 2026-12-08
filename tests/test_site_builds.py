"""The project page is built from this repository, never typed by hand.

Its figures about the current release come from the profile manifest at build
time. The two papers are frozen, so their values are constants in the build
script; they must agree with docs/PAPERS.md, the registry readers are sent to.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

from tests.repository_only import skip_unless_repository

skip_unless_repository()

ROOT = Path(__file__).resolve().parents[1]


def _builder():
    specification = importlib.util.spec_from_file_location(
        "build_site", ROOT / "site" / "build_site.py"
    )
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_the_page_builds_with_every_placeholder_filled(tmp_path):
    index = _builder().build(ROOT, tmp_path)
    page = index.read_text(encoding="utf-8")
    assert not re.search(r"\{\{[A-Z_0-9]+\}\}", page)
    assert (tmp_path / "assets" / "brand" / "topvenues-app-icon.svg").is_file()


def test_every_local_page_asset_is_published(tmp_path):
    index = _builder().build(ROOT, tmp_path)
    page = index.read_text(encoding="utf-8")
    asset_paths = set(re.findall(r'(?:src|href)="(assets/[^"]+)"', page))

    assert asset_paths
    for asset_path in asset_paths:
        assert (tmp_path / asset_path).is_file(), f"site does not publish {asset_path}"


def test_the_frozen_paper_values_match_the_registry():
    registry = (ROOT / "docs" / "PAPERS.md").read_text(encoding="utf-8")
    for paper in _builder().PAPERS:
        declared = (paper.sha256, paper.release, paper.doi, paper.sol_url, paper.pages)
        for value in (*declared, *filter(None, [paper.arxiv_id])):
            assert value in registry, f"{value} of {paper.release} is not in PAPERS.md"
        assert f"{paper.records:,}" in registry
        for block in paper.commands:
            assert block.text in registry, f"a command of {paper.release} is not in PAPERS.md"


def _search_index_module():
    return _builder().search_index()


def test_the_page_search_matches_the_command_line(tmp_path):
    """The page promises the CLI's counts and a byte-identical BibTeX export."""
    import json

    from click.testing import CliRunner

    from src.cli import cli

    builder = _builder()
    folder = builder.search_index().write_index(ROOT, builder.PROFILE, "sha", tmp_path)
    records = json.loads((folder / "records.json").read_text(encoding="utf-8"))
    bibtex = json.loads((folder / "bibtex.json").read_text(encoding="utf-8"))
    like = _search_index_module().like_matches
    top4 = set(records["top4"])
    queries = [
        (["-t", "phishing"], lambda row: like(row[0], "phishing")),
        (
            ["-t", "Fuzzing", "--tier-scope", "Security top-4"],
            lambda row: like(row[0], "Fuzzing") and row[2] in top4,
        ),
        (["-A", "Carlini"], lambda row: like(row[1], "Carlini")),
    ]
    for options, keep in queries:
        output = tmp_path / "cli.bib"
        result = CliRunner().invoke(
            cli,
            [
                "--profile",
                builder.PROFILE,
                "export",
                "--format",
                "bibtex",
                *options,
                "-o",
                str(output),
            ],
        )
        assert result.exit_code == 0, result.output
        page = "\n\n".join(
            bibtex[position]
            for position, row in enumerate(records["rows"])
            if keep(row) and bibtex[position]
        )
        assert page == output.read_text(encoding="utf-8"), f"page and CLI differ for {options}"


def test_the_page_search_carries_only_metadata(tmp_path):
    """Abstracts stay under their publishers' terms and never reach the page."""
    import json

    builder = _builder()
    folder = builder.search_index().write_index(ROOT, builder.PROFILE, "sha", tmp_path)
    records = json.loads((folder / "records.json").read_text(encoding="utf-8"))
    assert records["fields"] == ["title", "authors", "venue", "year", "link", "dblp_key", "award"]
    assert all(len(row) == len(records["fields"]) for row in records["rows"])
    assert records["records"] == len(records["rows"])


def test_every_recipe_command_names_a_real_cli_option():
    from click.testing import CliRunner

    from src.cli import cli

    for text in _builder().RECIPE_COMMANDS.values():
        for line in text.replace("\\\n", " ").splitlines():
            arguments = line.split("python -m src.cli", 1)[1]
            command = [token for token in arguments.split() if not token.startswith("--profile")]
            subcommand = next(token for token in command if not token.startswith("security-"))
            result = CliRunner().invoke(cli, [subcommand, "--help"])
            assert result.exit_code == 0, line
            for option in (token for token in command if token.startswith("-")):
                assert option in result.output, f"{option} is not an option of {subcommand}"
