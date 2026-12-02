"""Every file that states the current code's license must state the same one.

After the license changed, an MIT notice survived in CITATION.cff, a root
LICENSE-MIT.txt and the dataset card, and the technical package prepared for
registration carried that MIT file. Historical records under docs/ keep what
was evaluated at the time and are not checked here.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CURRENT_LICENSE_STATEMENTS = (
    "LICENSE",
    "CITATION.cff",
    "pyproject.toml",
    "README.md",
    "README.pt-BR.md",
    "site/template.html",
    "src/hf_export.py",
)


def test_no_other_license_file_sits_beside_the_current_one():
    assert sorted(path.name for path in ROOT.glob("LICENSE*")) == ["LICENSE"]


def test_no_current_statement_names_the_mit_license():
    offenders = [
        name
        for name in CURRENT_LICENSE_STATEMENTS
        if re.search(r"\bMIT\b", (ROOT / name).read_text(encoding="utf-8"))
    ]
    assert not offenders, offenders


def test_the_citation_points_at_the_license_file():
    citation = (ROOT / "CITATION.cff").read_text(encoding="utf-8")
    assert "blob/main/LICENSE" in citation
    assert not re.search(r"^license:", citation, flags=re.MULTILINE)


def test_the_software_names_its_one_author_everywhere_it_is_declared():
    """The papers have three authors; the code has one, and registration states it."""
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    software_authors = pyproject.split("authors = [", 1)[1].split("]", 1)[0]
    assert re.findall(r'name = "([^"]+)"', software_authors) == ["Sidnei Barbieri"]
    assert "Copyright (c) 2026 Sidnei Barbieri" in (ROOT / "LICENSE").read_text(encoding="utf-8")
    citation = (ROOT / "CITATION.cff").read_text(encoding="utf-8")
    software_block = citation.split("authors:", 1)[1].split("preferred-citation:", 1)[0]
    assert software_block.count("family-names") == 1
