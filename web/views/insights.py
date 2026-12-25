"""Insights page."""

import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

from src.collector import Collector
from src.models import Paper
from src.tiers import tier_scope_options
from web.components import (
    PageMovement,
    corpus_cards,
    count_with_share,
    interactive_bar_chart,
    interactive_line_chart,
    render_card_row,
    render_header,
    render_movements,
    yearly_counts,
)
from web.corpus import (
    cached_topic_trend,
    load_collector,
)
from web.i18n import marked, number, percent, t
from web.navigation import queue_search_from_chart
from web.options import ALL_AREAS, AREA_OPTIONS
from web.views.researcher_radar import render_researcher_radar

# The order is the investigation: what the corpus holds, how a topic moves inside
# it, who produces that work, and where the corpus cannot answer at all.
INSIGHTS_MOVEMENTS = (
    PageMovement(
        marked("What is in it"),
        marked(
            "Papers per venue, year and record class. Click any bar to open those records in "
            "Search."
        ),
    ),
    PageMovement(
        marked("How a topic moves"),
        marked(
            "Yearly volume and corpus share for one topic, normalized so corpus growth cannot "
            "read as topic growth."
        ),
    ),
    PageMovement(
        marked("Who produces it"),
        marked(
            "Recurring authors by volume, tier weight or top-4 concentration, each row backed "
            "by its own trajectory and coauthorship evidence."
        ),
    ),
    PageMovement(
        marked("Where it stays silent"),
        marked(
            "Abstract coverage per venue, so a gap is visible before it becomes an unrecorded "
            "exclusion."
        ),
    ),
)


# Offered as one-click starting points. The trend section is otherwise an empty
# form, which hides the one view that normalizes a topic against corpus growth.
TREND_EXAMPLE_TOPICS = ("LLM", "ransomware", "fuzzing")


def _offer_example_topics() -> None:
    """Let a reader reach a live trend without inventing a query first.

    The topic field is a widget, so its session key cannot be written after it
    renders. The choice is parked instead and applied on the next run, the same
    way the search page receives a chart selection.
    """
    st.caption(t("No topic yet. Start from one of these, or type your own above."))
    for column, topic in zip(
        st.columns(len(TREND_EXAMPLE_TOPICS)), TREND_EXAMPLE_TOPICS, strict=True
    ):
        with column:
            if st.button(topic, key=f"trend_example_{topic}", use_container_width=True):
                st.session_state["pending_trend_topic"] = topic
                st.rerun()


def _render_papers_by_venue(papers_by_venue: dict[str, int]) -> None:
    venue_field, papers_field = t("Venue"), t("Papers")
    st.subheader(t("Papers by venue"))
    venue_df = pd.DataFrame(
        [
            {venue_field: k, papers_field: v}
            for k, v in sorted(papers_by_venue.items(), key=lambda x: x[1], reverse=True)
        ]
    )
    selected_venue = interactive_bar_chart(venue_df, venue_field, papers_field, "venue_chart", 520)
    st.caption(t("Click a bar to open that venue's records. Double-click clears the selection."))
    if selected_venue:
        queue_search_from_chart(venue=str(selected_venue))


def _render_papers_by_year(papers_by_year: dict[int, int], declared_partial: list[int]) -> None:
    year_field, papers_field = t("Year"), t("Papers")
    st.subheader(t("Papers by year"))
    year_df = yearly_counts(papers_by_year, declared_partial)
    selected_year = interactive_bar_chart(
        year_df,
        year_field,
        papers_field,
        "year_chart",
        460,
        horizontal=False,
        sort="ascending",
        label_field="Label",
        partial_field="Partial",
    )
    st.caption(t("Click a bar to open that year's records. Double-click clears the selection."))
    partial_years = sorted(set(declared_partial) & set(papers_by_year))
    if partial_years:
        partial_year_labels = ", ".join(str(year) for year in partial_years)
        st.caption(
            t(
                "Partial publication year(s) in this frozen release: {years}. Compare "
                "completed years before inferring annual growth.",
                years=partial_year_labels,
            )
        )
    if selected_year is not None:
        queue_search_from_chart(year=int(selected_year))


def _render_papers_by_class(papers: list[Paper]) -> None:
    class_field, papers_field = t("Class"), t("Papers")
    st.subheader(t("Papers by class"))
    class_counts = {}
    for paper in papers:
        class_counts[paper.paper_class.value] = class_counts.get(paper.paper_class.value, 0) + 1
    class_df = pd.DataFrame(
        [
            {class_field: k, papers_field: v}
            for k, v in sorted(class_counts.items(), key=lambda x: x[1], reverse=True)
        ]
    )
    class_df["Label"] = count_with_share(class_df[papers_field])
    selected_class = interactive_bar_chart(
        class_df, class_field, papers_field, "class_chart", 320, label_field="Label"
    )
    st.caption(
        t(
            "Full articles dominate the corpus; the rare classes are what a protocol "
            "usually decides to include or exclude. Click a bar to open records in that "
            "class."
        )
    )
    if selected_class:
        queue_search_from_chart(paper_class=str(selected_class))


def _render_topic_volume(trend: dict, declared_partial: list[int]) -> int | None:
    st.caption(t("Papers per year — {total} total", total=number(trend["total"])))
    return interactive_bar_chart(
        yearly_counts({row["year"]: row["papers"] for row in trend["by_year"]}, declared_partial),
        t("Year"),
        t("Papers"),
        "trend_chart",
        280,
        horizontal=False,
        sort="ascending",
        label_field="Label",
        partial_field="Partial",
    )


def _render_topic_share(trend: dict) -> int | None:
    year_field, share_field = t("Year"), t("Share (%)")
    st.caption(t("Share of the year's corpus (%)"))
    return interactive_line_chart(
        pd.DataFrame(trend["by_year"]).rename(
            columns={"year": year_field, "share_pct": share_field}
        ),
        year_field,
        share_field,
        "trend_share_chart",
        280,
        value_format=".1f",
    )


def _render_topic_trend(
    trend: dict, topic: str, tier_scope: str, declared_partial: list[int]
) -> None:
    col_abs, col_share = st.columns(2)
    with col_abs:
        selected_trend_year = _render_topic_volume(trend, declared_partial)
    with col_share:
        selected_share_year = _render_topic_share(trend)
    venues = " · ".join(f"{event} ({number(count)})" for event, count in trend["top_venues"])
    st.markdown(t("**Main venues:** {venues}", venues=venues))
    partial_trend_years = sorted(set(declared_partial) & {row["year"] for row in trend["by_year"]})
    if partial_trend_years:
        partial_year_labels = ", ".join(str(year) for year in partial_trend_years)
        st.caption(
            t(
                "Interpret {years} as partial-year observations, not as completed annual trends.",
                years=partial_year_labels,
            )
        )
    selected_topic_year = (
        selected_trend_year if selected_trend_year is not None else selected_share_year
    )
    if selected_topic_year is not None:
        queue_search_from_chart(
            year=int(selected_topic_year),
            topic=topic,
            tier_scope=tier_scope,
        )


def _render_topic_section(collector: Collector) -> None:
    st.subheader(t("Topic trend"))
    st.caption(
        t(
            "Yearly volume and corpus share for a topic (title/abstract match), with the venues "
            "that publish it most. Share normalizes by each year's corpus size, so corpus growth "
            "does not masquerade as topic growth. Counts are a lower bound outside the "
            "abstract-enriched layers."
        )
    )
    col_trend_topic, col_trend_area, col_trend_tier = st.columns([2, 1, 1.4])
    with col_trend_topic:
        trend_topic = st.text_input(
            t("Topic"),
            placeholder=t("e.g., LLM, ransomware, fuzzing"),
            key="trend_topic",
        )
    with col_trend_area:
        trend_area = st.selectbox(t("Area"), AREA_OPTIONS, format_func=t, key="trend_area")
    with col_trend_tier:
        trend_tier_scope = st.selectbox(
            t("Venue tier scope"),
            tier_scope_options(),
            format_func=t,
            key="trend_tier_scope",
        )
    if not trend_topic:
        _offer_example_topics()
        return
    trend = cached_topic_trend(
        str(collector.db.db_path),
        trend_topic,
        None if trend_area == ALL_AREAS else trend_area,
        trend_tier_scope,
    )
    if trend["total"]:
        _render_topic_trend(trend, trend_topic, trend_tier_scope, collector.config.partial_years)
    else:
        st.info(t("No papers match this topic in the selected scope."))


def _render_abstract_coverage(db_path: Path, papers_by_venue: dict[str, int]) -> None:
    venue_field = t("Venue")
    st.subheader(t("Abstract coverage by venue"))
    total_field, with_abstract_field = t("Total"), t("With abstract")
    coverage_field, coverage_share_field = t("Coverage"), t("Coverage (%)")
    rows = []
    with sqlite3.connect(db_path) as conn:
        for venue, total in papers_by_venue.items():
            with_abs = conn.execute(
                "SELECT COUNT(*) FROM papers "
                "WHERE event=? AND abstract IS NOT NULL AND abstract!=''",
                (venue,),
            ).fetchone()[0]
            share = with_abs / total if total else 0.0
            rows.append(
                {
                    venue_field: venue,
                    total_field: total,
                    with_abstract_field: with_abs,
                    coverage_field: percent(share) if total else "—",
                    coverage_share_field: share * 100,
                }
            )
    coverage_df = pd.DataFrame(rows)
    selected_coverage_venue = interactive_bar_chart(
        coverage_df,
        venue_field,
        coverage_share_field,
        "coverage_chart",
        460,
        value_format=".1f",
        whole=100,
    )
    st.caption(t("Click a coverage bar to inspect the venue's records and missing abstracts."))
    if selected_coverage_venue:
        queue_search_from_chart(venue=str(selected_coverage_venue))
    st.dataframe(
        coverage_df.drop(columns=coverage_share_field).style.format(
            number, subset=[total_field, with_abstract_field]
        ),
        width="stretch",
        hide_index=True,
    )


def page_insights() -> None:
    pending_topic = st.session_state.pop("pending_trend_topic", None)
    if pending_topic:
        st.session_state["trend_topic"] = pending_topic
    collector = load_collector()
    stats = collector.db.get_statistics()
    render_header(
        t("Dataset insights"),
        t(
            "Read the corpus in four passes: what it holds, how a topic moves, who produces "
            "that work, and where it cannot answer."
        ),
    )
    render_card_row(corpus_cards(stats))
    render_movements(INSIGHTS_MOVEMENTS)
    st.divider()

    _render_papers_by_venue(stats["by_event"])
    col1, col2 = st.columns(2)
    with col1:
        _render_papers_by_year(stats["by_year"], collector.config.partial_years)
    with col2:
        _render_papers_by_class(collector.papers)

    st.divider()
    _render_topic_section(collector)

    st.divider()
    render_researcher_radar(collector)

    st.divider()
    _render_abstract_coverage(collector.db.db_path, stats["by_event"])
