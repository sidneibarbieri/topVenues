"""Researcher radar: who recurs in a scope, and the evidence behind each name."""

from dataclasses import dataclass
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from src.analytics import CONCENTRATION_MINIMUM_PAPERS
from src.collector import Collector
from src.research_intelligence import (
    ResearchWatchlist,
    TrajectoryPoint,
    arxiv_author_search_url,
    collaboration_network,
    researcher_trajectory,
    watchlist_matching_ids,
)
from src.tiers import tier_scope_options
from web import charts
from web.corpus import (
    cached_authorship_shifts,
    cached_emerging_researchers,
    cached_reference_authors,
)
from web.i18n import chart_number_locale, percent, t
from web.navigation import open_search_from_insight, search_position_for
from web.options import ALL_AREAS, AREA_OPTIONS, RADAR_POSITIONS, RANKING_METRICS
from web.theme import active_theme


@dataclass(frozen=True)
class RadarScope:
    """Which authors the reader asked to rank, and how."""

    topic: str
    area: str
    tier_scope: str
    position: str
    metric: str
    limit: int

    @property
    def area_filter(self) -> str | None:
        return None if self.area == ALL_AREAS else self.area


def _choose_scope() -> RadarScope:
    col_topic, col_area, col_tier, col_position, col_metric, col_n = st.columns(
        [2, 1, 1.35, 1, 1.25, 0.75]
    )
    with col_topic:
        author_topic = st.text_input(
            t("Topic (title/abstract contains)"),
            placeholder=t("e.g., LLM, fuzzing"),
            key="authors_topic",
        )
    with col_area:
        author_area = st.selectbox(t("Area"), AREA_OPTIONS, format_func=t, key="authors_area")
    with col_tier:
        author_tier_scope = st.selectbox(
            t("Venue tier scope"),
            tier_scope_options(),
            format_func=t,
            key="authors_tier_scope",
            help=t(
                "Use Security top-4 to identify recurring authors in CCS, S&P, USENIX Security, "
                "and NDSS only."
            ),
        )
    with col_position:
        author_position = st.selectbox(
            t("Authorship"),
            tuple(RADAR_POSITIONS),
            format_func=t,
            key="authors_position",
            help=t("Rank all appearances, first-author appearances, or last-author appearances."),
        )
    with col_metric:
        author_metric = st.selectbox(
            t("Ranking metric"),
            tuple(RANKING_METRICS),
            format_func=t,
            key="authors_metric",
            help=t(
                "Paper count answers the frequency ranking. Tier-weighted visibility favours "
                "volume at strong venues. Top-4 concentration asks a different question: what "
                "share of an author's work appears in ACM CCS, IEEE S&P, USENIX Security or "
                "NDSS. It considers only authors with at least {minimum} papers, because a "
                "ratio over one paper is noise. The share always spans the author's whole "
                "record in this corpus, so the venue scope above selects which authors are "
                "listed without changing the number.",
                minimum=CONCENTRATION_MINIMUM_PAPERS,
            ),
        )
    with col_n:
        author_limit = st.number_input(t("Authors"), 5, 50, 15, key="authors_limit")
    return RadarScope(
        topic=author_topic,
        area=author_area,
        tier_scope=author_tier_scope,
        position=author_position,
        metric=author_metric,
        limit=int(author_limit),
    )


def _scope_columns() -> list[str]:
    """Kept for the CSV shortlist, which must say which scope produced it."""
    return [t("Tier scope"), t("Topic"), t("Area"), t("Authorship"), t("Ranking metric")]


def _ranking_table(ranked_authors: list[dict], scope: RadarScope) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "#": position,
                t("Author"): entry["author"],
                t("Tier-weighted score"): entry["score"],
                t("Papers"): entry["papers"],
                t("Top-4"): entry["top4"],
                t("Top-4 share"): percent(entry.get("top4_share", 0), 0),
                t("Other top-tier"): entry["top_tier"],
                t("Top-4 regional"): entry["top4_regional"],
                t("Awards"): entry["awards"],
                t(
                    "Recent ({since}–{through})",
                    since=entry["recent_since"],
                    through=entry["recent_through"],
                ): entry["recent_papers"],
                t("Active"): f"{entry['first_year']}–{entry['last_year']}",
                t("Main venues"): ", ".join(entry["venues"]),
                **dict(
                    zip(
                        _scope_columns(),
                        (
                            t(scope.tier_scope),
                            scope.topic or "",
                            "" if scope.area_filter is None else t(scope.area_filter),
                            t(scope.position),
                            t(scope.metric),
                        ),
                        strict=True,
                    )
                ),
            }
            for position, entry in enumerate(ranked_authors, start=1)
        ]
    )


def _render_ranking(ranked_authors: list[dict], scope: RadarScope) -> str:
    """Show the ranking and return the author the reader chose to inspect."""
    st.caption(
        t(
            "Active scope: {scope} · {position} · {area} · {metric} · topic: {topic}",
            scope=t(scope.tier_scope),
            position=t(scope.position).lower(),
            area=t(scope.area),
            metric=t(scope.metric).lower(),
            topic=scope.topic or t("any"),
        )
    )
    author_table = _ranking_table(ranked_authors, scope)
    st.dataframe(
        author_table.drop(columns=_scope_columns()),
        width="stretch",
        hide_index=True,
    )
    selected_author = st.selectbox(
        t("Inspect an author's corpus records"),
        [entry["author"] for entry in ranked_authors],
        key="radar_author",
    )
    open_col, export_col = st.columns([1, 1])
    with open_col:
        st.button(
            t("Open author records"),
            key="open_author_records",
            on_click=open_search_from_insight,
            kwargs={
                "author": selected_author,
                "author_position": search_position_for(scope.position),
                "topic": scope.topic or None,
                "area": scope.area_filter,
                "tier_scope": scope.tier_scope,
            },
            width="stretch",
        )
    with export_col:
        st.download_button(
            t("Download author shortlist (CSV)"),
            author_table.to_csv(index=False).encode("utf-8"),
            file_name="topvenues-author-shortlist.csv",
            mime="text/csv",
            width="stretch",
        )
    return selected_author


def _trajectory_table(trajectory: list[TrajectoryPoint], series: list[str]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                t("Year"): point.year,
                **dict(
                    zip(
                        series,
                        (point.papers, point.first_author_papers, point.last_author_papers),
                        strict=True,
                    )
                ),
                t("Venues"): ", ".join(point.venues),
            }
            for point in trajectory
        ]
    )


def _trajectory_chart(trajectory_frame: pd.DataFrame, series: list[str]) -> alt.Chart:
    year_field, venues_field = t("Year"), t("Venues")
    measure_field, count_field = t("Measure"), t("Count")
    trajectory_long = trajectory_frame.melt(
        id_vars=[year_field, venues_field],
        value_vars=series,
        var_name=measure_field,
        value_name=count_field,
    )
    return (
        alt.Chart(trajectory_long)
        .mark_line(point=True, strokeWidth=2.3)
        .encode(
            x=alt.X(
                f"{year_field}:O",
                sort="ascending",
                axis=alt.Axis(labelAngle=0),
                title=year_field,
            ),
            y=alt.Y(f"{count_field}:Q", title=t("Papers"), scale=alt.Scale(zero=True)),
            color=alt.Color(
                f"{measure_field}:N",
                scale=alt.Scale(domain=series, range=list(active_theme().chart.series)),
                title=None,
                legend=charts.series_legend(),
            ),
            strokeDash=alt.StrokeDash(
                f"{measure_field}:N",
                scale=alt.Scale(
                    domain=series,
                    range=[list(dash) for dash in charts.SERIES_DASH],
                ),
                title=None,
                legend=charts.series_legend(),
            ),
            tooltip=[
                f"{year_field}:O",
                f"{measure_field}:N",
                f"{count_field}:Q",
                f"{venues_field}:N",
            ],
        )
        .properties(height=280)
    )


def _render_trajectory(db_path: Path, author: str) -> None:
    st.caption(t("Publication trajectory — {author}", author=author))
    series = [t("Papers"), t("First author"), t("Last author")]
    trajectory_frame = _trajectory_table(researcher_trajectory(db_path, author), series)
    if trajectory_frame.empty:
        return
    st.altair_chart(
        charts.apply_theme(
            _trajectory_chart(trajectory_frame, series), active_theme().chart, chart_number_locale()
        ),
        width="stretch",
        theme=None,
    )
    with st.expander(t("Trajectory evidence")):
        st.dataframe(trajectory_frame, width="stretch", hide_index=True)


def _render_collaborations(db_path: Path, author: str) -> None:
    collaborations = collaboration_network(db_path, author)
    collaboration_frame = pd.DataFrame(
        [
            {
                t("Collaborator"): item.collaborator,
                t("Joint papers"): item.joint_papers,
                t("Active"): f"{item.first_year}–{item.last_year}",
                t("Main venues"): ", ".join(item.venues),
            }
            for item in collaborations
        ]
    )
    st.caption(t("Direct collaboration evidence"))
    if collaboration_frame.empty:
        st.info(t("No direct coauthors in the selected corpus."))
    else:
        st.dataframe(collaboration_frame.head(10), width="stretch", hide_index=True)


def _watchlist(collector: Collector, author: str, scope: RadarScope) -> ResearchWatchlist:
    watchlist = ResearchWatchlist(
        profile_id=collector.config.profile_id or "unknown",
        name=t("Research watch — {subject}", subject=scope.topic or author),
        authors=[author],
        topics=[scope.topic] if scope.topic else [],
        tier_scope=scope.tier_scope,
    )
    watchlist.known_paper_ids = watchlist_matching_ids(collector.db.db_path, watchlist)
    return watchlist


def _render_author_evidence(collector: Collector, author: str, scope: RadarScope) -> None:
    st.markdown(f"#### {t('Follow the evidence forward')}")
    st.caption(
        t(
            "Trajectory and coauthorship use exact identities in this snapshot. The arXiv "
            "link is an external name search, not a verified cross-source identity match."
        )
    )
    trajectory_col, collaboration_col = st.columns(2)
    with trajectory_col:
        _render_trajectory(collector.db.db_path, author)
    with collaboration_col:
        _render_collaborations(collector.db.db_path, author)

    arxiv_col, watch_col = st.columns(2)
    with arxiv_col:
        st.link_button(
            t("Search this name on arXiv"),
            arxiv_author_search_url(author),
            width="stretch",
        )
    with watch_col:
        st.download_button(
            t("Download portable watchlist"),
            _watchlist(collector, author, scope).model_dump_json(indent=2).encode("utf-8"),
            file_name="topvenues-watchlist.json",
            mime="application/json",
            width="stretch",
        )


def _render_authorship_shifts(db_path: Path, scope: RadarScope) -> None:
    st.markdown(f"#### {t('Newly leading a group')}")
    st.caption(
        t(
            "Authors who used to publish in the first byline position and now publish in "
            "the last one, within the windows shown. Use it to shortlist names to look into, "
            "not as a finding: it reads byline position only, and cannot see appointments, "
            "seniority, group size, or a group's own authorship conventions."
        )
    )
    shifts = cached_authorship_shifts(
        str(db_path),
        scope.topic or None,
        scope.area_filter,
        scope.tier_scope,
        scope.limit,
    )
    if shifts:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        t("Author"): shift["author"],
                        t("First author ({window})", window=shift["early_window"]): shift[
                            "early_first"
                        ],
                        t("Last author ({window})", window=shift["recent_window"]): shift[
                            "recent_last"
                        ],
                        t("Leads at"): ", ".join(shift["venues"]),
                    }
                    for shift in shifts
                ]
            ),
            width="stretch",
            hide_index=True,
        )
    else:
        st.caption(t("No authorship shift meets the declared thresholds in this scope."))


def _emerging_table(emerging: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                t("Author"): item["author"],
                t(
                    "Recent papers ({since}–{through})",
                    since=item["recent_since"],
                    through=item["through_year"],
                ): item["recent_papers"],
                t("Earlier papers"): item["prior_papers"],
                t("Recent papers/year"): item["recent_rate"],
                t("Earlier papers/year"): item["prior_rate"],
                t("Rate change"): item["rate_change"],
                t("Observed"): f"{item['first_year']}–{item['last_year']}",
            }
            for item in emerging
        ]
    )


def _render_emerging_activity(db_path: Path, scope: RadarScope) -> None:
    st.markdown(f"#### {t('Emerging activity')}")
    st.caption(
        t(
            "Ranks the increase in annual paper rate during the latest three corpus years "
            "versus earlier years. This is a descriptive monitoring signal, not a forecast "
            "of impact."
        )
    )
    emerging = cached_emerging_researchers(
        str(db_path),
        scope.topic or None,
        scope.area_filter,
        scope.tier_scope,
        scope.limit,
    )
    emerging_frame = _emerging_table(emerging)
    st.dataframe(emerging_frame, width="stretch", hide_index=True)
    if not emerging_frame.empty:
        emerging_author = st.selectbox(
            t("Inspect emerging-activity evidence"),
            emerging_frame[t("Author")].tolist(),
            key="emerging_author",
        )
        st.button(
            t("Open emerging-author records"),
            key="open_emerging_author_records",
            on_click=open_search_from_insight,
            kwargs={
                "author": emerging_author,
                "topic": scope.topic or None,
                "area": scope.area_filter,
                "tier_scope": scope.tier_scope,
            },
        )


def render_researcher_radar(collector: Collector) -> None:
    st.subheader(t("Researcher Radar"))
    st.caption(
        t(
            "Discover researchers who recur in the selected corpus. Paper count is the "
            "transparent default; the optional tier-weighted view gives top-4 papers more "
            "weight. Neither view measures citations, quality, seniority, or authority. DBLP "
            "identity suffixes are preserved to avoid merging homonyms."
        )
    )
    st.caption(
        t(
            "Choose all, first, or last authorship position to answer different "
            "literature-review questions; none is a proxy for citation impact or seniority."
        )
    )
    scope = _choose_scope()
    ranked_authors = cached_reference_authors(
        str(collector.db.db_path),
        scope.topic or None,
        scope.area_filter,
        RADAR_POSITIONS[scope.position],
        scope.tier_scope,
        RANKING_METRICS[scope.metric],
        scope.limit,
    )
    if not ranked_authors:
        st.info(t("No authors match the current topic/area scope."))
        return
    selected_author = _render_ranking(ranked_authors, scope)
    _render_author_evidence(collector, selected_author, scope)
    _render_authorship_shifts(collector.db.db_path, scope)
    _render_emerging_activity(collector.db.db_path, scope)
