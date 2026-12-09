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


def test_the_copyright_line_names_the_software_author_alone():
    license_text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    assert re.findall(r"^Copyright.*$", license_text, flags=re.MULTILINE) == [
        "Copyright (c) 2026 Sidnei Barbieri"
    ]


def test_the_dataset_card_names_the_software_author():
    card = (ROOT / "src" / "hf_export.py").read_text(encoding="utf-8")
    assert "The TopVenues software and this dataset export are by Sidnei Barbieri." in card


INPI_PROCESS = "BR 51 2026 012244-9"


def test_the_inpi_process_number_is_the_same_wherever_it_is_stated():
    for name in ("LICENSE", "README.md", "README.pt-BR.md"):
        assert INPI_PROCESS in (ROOT / name).read_text(encoding="utf-8"), name
