"""Streamlit web interface for the bibliographic corpus explorer."""

import sys
from pathlib import Path

import streamlit as st

# `streamlit run web/app.py` puts web/ on sys.path rather than the repository
# root, so every first-party import below depends on this running first.
ARTIFACT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ARTIFACT_ROOT))

from web.corpus import load_collector
from web.i18n import (
    choose_language,
    marked,
    t,
)
from web.navigation import open_search_from_insight
from web.options import SEARCH_PAGE
from web.theme import detect_theme
from web.views.early_signal import page_radar
from web.views.evidence import page_evidence
from web.views.insights import page_insights
from web.views.lifecycle import page_pipeline
from web.views.overview import page_artifact
from web.views.research_intelligence import page_surfaces
from web.views.search import page_search

BRAND_DIR = Path(__file__).resolve().parents[1] / "docs" / "brand"
BRAND_WORDMARK = BRAND_DIR / "topvenues-wordmark.svg"
BRAND_MARK = BRAND_DIR / "topvenues-mark.svg"
BRAND_ICON = BRAND_DIR / "mark-32.png"
STYLESHEET = Path(__file__).resolve().parent / "styles.css"

st.set_page_config(
    page_title="TopVenues",
    page_icon=str(BRAND_ICON),
    layout="wide",
    initial_sidebar_state="expanded",
)
THEME = detect_theme()
st.logo(str(BRAND_DIR / THEME.wordmark), size="large", icon_image=str(BRAND_DIR / THEME.mark))


# ── Styles ────────────────────────────────────────────────────────────────

st.markdown(
    f"<style>{THEME.interface.as_css()}\n{STYLESHEET.read_text(encoding='utf-8')}</style>",
    unsafe_allow_html=True,
)


# ── Main ───────────────────────────────────────────────────────────────────


def main() -> None:
    with st.sidebar:
        choose_language()
    pending = st.session_state.pop("pending_search_navigation", None)
    if pending:
        open_search_from_insight(**pending)
    with st.spinner(t("Loading dataset…")):
        load_collector()
    pages = {
        marked("Overview"): page_artifact,
        SEARCH_PAGE: page_search,
        marked("Insights"): page_insights,
        marked("Early signal"): page_radar,
        marked("Research intelligence"): page_surfaces,
        marked("Evidence"): page_evidence,
        marked("Dataset lifecycle"): page_pipeline,
    }
    with st.sidebar:
        page = st.radio(
            t("Navigate"), tuple(pages), format_func=t, label_visibility="collapsed", key="page"
        )
        st.markdown("<br>", unsafe_allow_html=True)

    pages[page]()

    footer = t(
        "TopVenues — bibliographic explorer · data sourced from DBLP, Semantic Scholar, "
        "OpenAlex, CrossRef"
    )
    st.markdown(f'<div class="footer">{footer}</div>', unsafe_allow_html=True)


if __name__ == "__main__":
    main()
