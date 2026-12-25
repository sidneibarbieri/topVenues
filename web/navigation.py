"""Moves from a chart or a ranking to the matching search."""

import streamlit as st

from src.tiers import ALL_TIERS_SCOPE
from web.options import (
    ALL_AREAS,
    ALL_VENUES,
    ALL_YEARS,
    ANY_ABSTRACT,
    ANY_POSITION,
    RADAR_POSITIONS,
    SEARCH_PAGE,
    SEARCH_POSITIONS,
)


def reset_search_state() -> None:
    """Restore every search widget to a coherent default state."""
    defaults = {
        "search_ranked": "",
        "search_title": "",
        "search_abstract": "",
        "search_author": "",
        "search_author_position": ANY_POSITION,
        "search_topic": "",
        "search_area": ALL_AREAS,
        "search_tier_scope": ALL_TIERS_SCOPE,
        "search_venue": ALL_VENUES,
        "search_year": ALL_YEARS,
        "search_class": [],
        "search_abstract_scope": ANY_ABSTRACT,
        "search_bibtex": False,
        "search_awards": False,
    }
    for key, value in defaults.items():
        st.session_state[key] = value
    st.session_state.pop("search_signature", None)
    st.session_state["page_no"] = 1


def open_search_from_insight(
    venue: str | None = None,
    year: int | None = None,
    topic: str | None = None,
    author: str | None = None,
    author_position: str | None = None,
    area: str | None = None,
    paper_class: str | None = None,
    tier_scope: str | None = None,
) -> None:
    """Transfer one insight dimension into the search workflow."""
    reset_search_state()
    st.session_state["search_venue"] = venue or ALL_VENUES
    st.session_state["search_year"] = year or ALL_YEARS
    st.session_state["search_topic"] = topic or ""
    st.session_state["search_author"] = author or ""
    st.session_state["search_author_position"] = author_position or ANY_POSITION
    st.session_state["search_area"] = area or ALL_AREAS
    st.session_state["search_class"] = [paper_class] if paper_class else []
    st.session_state["search_tier_scope"] = tier_scope or ALL_TIERS_SCOPE
    st.session_state["page"] = SEARCH_PAGE


def search_position_for(radar_position: str) -> str:
    """The Search filter option meaning the same byline position as a Radar option."""
    code = RADAR_POSITIONS[radar_position]
    return next(label for label, value in SEARCH_POSITIONS.items() if value == code)


def queue_search_from_chart(**filters: str | int | None) -> None:
    """Navigate after a chart event without mutating an instantiated widget."""
    st.session_state["pending_search_navigation"] = filters
    st.rerun()
