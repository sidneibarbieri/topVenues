"""Early signal page."""

import pandas as pd
import streamlit as st

from src.radar import load_radar, radar_path
from web.components import HeadlineCard, render_card_row, render_header
from web.corpus import ARTIFACT_ROOT
from web.i18n import marked, number, percent, t

RADAR_SORTS = (marked("Newest first"), marked("Strongest track record"))


@st.cache_data(show_spinner=False)
def _radar() -> dict | None:
    """The published preprint radar, or None when none has been collected."""
    snapshot = load_radar(radar_path(ARTIFACT_ROOT))
    return snapshot.model_dump() if snapshot else None


def _radar_rows(flagged: list[dict]) -> list[dict]:
    rows = []
    for item in flagged:
        strongest = max(item["prior_authors"], key=lambda record: record["papers"])
        rows.append(
            {
                "Submitted": item["submitted"][:10],
                "Title": item["title"],
                "Author with a record": strongest["author"],
                "Prior top-4 papers": strongest["papers"],
                "Venues": ", ".join(strongest["venues"]),
                "Authors flagged": len(item["prior_authors"]),
                "Abstract": item["abstract"][:220],
                "Link": item["url"],
            }
        )
    return rows


def page_radar() -> None:
    """Preprints the measured rule points at, so the reading happens early."""
    render_header(
        t("Early signal"),
        t("Preprints whose authors already publish at the venues you track."),
    )
    st.info(
        t(
            "These are preprints, not corpus records. A paper joins the corpus only when a "
            "declared venue publishes it. Authors are matched by name, which is a candidate "
            "identity, not a verified one."
        )
    )
    radar = _radar()
    if radar is None:
        st.warning(
            t(
                "No radar has been collected yet. Run `python scripts/collect_preprint_radar.py` "
                "to query arXiv and apply the rule to the current corpus."
            )
        )
        return

    flagged = radar["flagged"]
    share = len(flagged) / radar["considered"] if radar["considered"] else 0.0
    render_card_row(
        (
            HeadlineCard(
                t("Preprints read"),
                number(radar["considered"]),
                t(
                    "arXiv {category} since {since}",
                    category=radar["category"],
                    since=radar["submitted_since"],
                ),
            ),
            HeadlineCard(
                t("Flagged by the rule"),
                number(len(flagged)),
                t("{share} of what was read", share=percent(share)),
            ),
            HeadlineCard(
                t("Tracked venues"),
                t("Security top-4"),
                t("a record in the previous {years} years", years=radar["prior_window_years"]),
            ),
            HeadlineCard(
                t("Collected"),
                radar["retrieved_at"][:10],
                t("against corpus `{fingerprint}`", fingerprint=radar["corpus_fingerprint"][:12]),
            ),
        )
    )

    st.caption(
        t(
            "Measured on the 2023 cohort: 16 of every 100 flagged preprints reached a top-4 "
            "venue within three years, against 1 of every 100 unflagged. Most of this list will "
            "not be published there. The rule orders reading; it does not predict acceptance."
        )
    )

    controls, _ = st.columns([3, 2])
    with controls:
        order = st.radio(
            t("Order by"), RADAR_SORTS, format_func=t, horizontal=True, key="radar_sort"
        )
        minimum = st.slider(t("Minimum prior top-4 papers"), 1, 10, 1, key="radar_minimum")

    rows = _radar_rows(flagged)
    rows = [row for row in rows if row["Prior top-4 papers"] >= minimum]
    if order == RADAR_SORTS[1]:
        rows.sort(key=lambda row: (row["Prior top-4 papers"], row["Submitted"]), reverse=True)
    st.caption(t("{count} preprints shown", count=number(len(rows))))
    st.dataframe(
        pd.DataFrame(rows),
        width="stretch",
        hide_index=True,
        height=min(700, 70 + len(rows) * 56),
        column_config={
            "Submitted": st.column_config.TextColumn(t("Submitted"), width="medium"),
            "Title": st.column_config.TextColumn(t("Title"), width="large"),
            "Author with a record": st.column_config.TextColumn(
                t("Author with a record"), width="medium"
            ),
            "Prior top-4 papers": st.column_config.NumberColumn(
                t("Prior top-4 papers"), format="%d", width="small"
            ),
            "Venues": st.column_config.TextColumn(t("Venues"), width="small"),
            "Authors flagged": st.column_config.NumberColumn(
                t("Authors flagged"), format="%d", width="small"
            ),
            "Abstract": st.column_config.TextColumn(t("Abstract preview"), width="large"),
            "Link": st.column_config.LinkColumn("arXiv", width="small", display_text=t("open")),
        },
    )
    st.caption(t("Thank you to arXiv for use of its open access interoperability."))
