"""Overview page."""

import pandas as pd
import streamlit as st

from src.reproduction_commands import SUPPORTED, command_for_profile
from web.components import (
    PageMovement,
    artifact_claims,
    render_card_row,
    render_header,
    render_movements,
)
from web.corpus import load_collector
from web.i18n import marked, t

RESEARCH_QUESTIONS = (
    PageMovement(
        marked("Reference mapping"),
        marked("Use Security top-4 to identify canonical venue papers and recurring authors."),
    ),
    PageMovement(
        marked("Review protocol"),
        marked(
            "Start with the declared full scope, then record any venue restriction as an "
            "inclusion decision."
        ),
    ),
    PageMovement(
        marked("Research monitoring"),
        marked(
            "Use topic, year, tier, and author-position filters to decide which new work to "
            "inspect."
        ),
    ),
)


def page_artifact() -> None:
    render_header(
        t("Reproducible corpus overview"),
        t(
            "Reproduce the corpus, inspect coverage, and export ready-to-cite references from a "
            "local snapshot."
        ),
    )
    render_card_row(artifact_claims(load_collector().db.get_statistics()))

    st.subheader(t("Start from a research question"))
    render_movements(RESEARCH_QUESTIONS)

    st.subheader(t("Verification path"))
    st.markdown(
        t(
            "1. Run the reproduction script to validate the headline claims.\n"
            "2. Use Search to inspect the corpus and export CSV, JSON or BibTeX.\n"
            "3. Use Insights to read scope, coverage, topic movement and author activity.\n"
            "4. Use Dataset lifecycle only when creating a new successor from live sources."
        )
    )

    active_profile = load_collector().config.profile_id
    for tab, reproduction in zip(
        st.tabs([t(item.platform) for item in SUPPORTED]), SUPPORTED, strict=True
    ):
        with tab:
            st.code(
                command_for_profile(reproduction, active_profile),
                language=reproduction.shell,
            )

    st.subheader(t("Reproducibility evidence"))
    evidence = pd.DataFrame(
        [
            {
                t("Criterion"): t("Availability"),
                t("Evidence"): t(
                    "Source code, compressed SQLite snapshot, manifest, and reviewer documentation."
                ),
            },
            {
                t("Criterion"): t("Functionality"),
                t("Evidence"): t(
                    "CLI, Streamlit interface, search, statistics and CSV/JSON/BibTeX export."
                ),
            },
            {
                t("Criterion"): t("Reproducibility"),
                t("Evidence"): t(
                    "One command validates the manifest, materializes the snapshot, runs tests, "
                    "exercises search, and exports BibTeX."
                ),
            },
            {
                t("Criterion"): t("Sustainability"),
                t("Evidence"): t(
                    "Small Python/SQLite stack, typed models and configuration-driven corpus scope."
                ),
            },
        ]
    )
    st.dataframe(evidence, width="stretch", hide_index=True)

    st.subheader(t("Release evidence"))
    reproduction_summary = " · ".join(f"{t(item.platform)}: {item.command}" for item in SUPPORTED)
    findings = pd.DataFrame(
        [
            {
                t("Check"): t("Snapshot identity"),
                t("Result"): t(
                    "The manifest records counts and SHA-256 for the compressed SQLite release."
                ),
                t("Use"): reproduction_summary,
            },
            {
                t("Check"): t("Search and export"),
                t("Result"): t(
                    "FTS5 ranking, filters, and CSV/JSON/BibTeX exports run against the verified "
                    "local copy."
                ),
                t("Use"): t("Search page or python -m src.cli"),
            },
        ]
    )
    st.dataframe(findings, width="stretch", hide_index=True)
