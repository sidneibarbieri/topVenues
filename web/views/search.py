"""Search page."""

from collections.abc import Iterable
from dataclasses import astuple, dataclass

import pandas as pd
import streamlit as st

from src.analytics import authors_at_position
from src.areas import area_for
from src.collector import Collector
from src.models import Paper, PaperClass, SearchFilters
from src.tiers import tier_for, tier_scope_options, tiers_in_scope
from web.annotation_editor import render_annotation_editor
from web.components import (
    award_label,
    class_badge,
    corpus_cards,
    render_card_row,
    render_header,
    safe_html,
    truncate,
)
from web.corpus import (
    ABSTRACT_COVERAGE_FLOOR,
    abstract_coverage_by_venue,
    corpus_award_map,
    load_collector,
    reader_label,
    release_identity,
)
from web.i18n import number, option_label, percent, t
from web.navigation import reset_search_state
from web.options import (
    ABSTRACT_SCOPES,
    ALL_AREAS,
    ALL_VENUES,
    ALL_YEARS,
    ANY_POSITION,
    AREA_OPTIONS,
    SEARCH_POSITIONS,
    SORT_ORDERS,
)

PAGE_SIZE_OPTIONS = (25, 50, 100, 200)


def _venue_options(collector: Collector, allowed_tiers: frozenset[str] | None = None) -> list[str]:
    venues = sorted(
        {
            paper.event
            for paper in collector.papers
            if paper.event and (allowed_tiers is None or tier_for(paper.event) in allowed_tiers)
        }
    )
    return [ALL_VENUES, *venues]


def _abstract_scope_predicate(papers, choice: str):
    keeps = ABSTRACT_SCOPES[choice]
    return [paper for paper in papers if keeps(paper)]


def _bibtex_predicate(papers, only_with_bibtex: bool):
    return [paper for paper in papers if paper.bibtex] if only_with_bibtex else papers


def _selected_result_index(selected_rows: list[int], result_count: int) -> int:
    """Resolve a single table selection, defaulting to the first visible result."""
    if selected_rows and 0 <= selected_rows[0] < result_count:
        return selected_rows[0]
    return 0


def _warn_about_abstract_coverage(db_path: str, venue_choice: str) -> None:
    """Say plainly which venues an abstract query cannot speak for."""
    coverage = abstract_coverage_by_venue(db_path)
    if not coverage:
        return

    if venue_choice != ALL_VENUES:
        entry = coverage.get(venue_choice)
        if not entry:
            return
        with_abstract, total = entry
        if with_abstract / total < ABSTRACT_COVERAGE_FLOOR:
            st.warning(
                t(
                    "**{venue}** stores an abstract for {with_abstract} of {total} records "
                    "({share}). This query cannot reach the other {missing}, so a small result "
                    "set here means missing text, not absent research.",
                    venue=venue_choice,
                    with_abstract=number(with_abstract),
                    total=number(total),
                    share=percent(with_abstract / total),
                    missing=number(total - with_abstract),
                )
            )
        return

    weak = sorted(
        (
            (venue, hit, total)
            for venue, (hit, total) in coverage.items()
            if hit / total < ABSTRACT_COVERAGE_FLOOR
        ),
        key=lambda item: item[1] / item[2],
    )
    if not weak:
        return
    unreachable = sum(total - hit for _, hit, total in weak)
    listed = ", ".join(f"{venue} {percent(hit / total, 0)}" for venue, hit, total in weak[:4])
    more = t(", and {count} more", count=len(weak) - 4) if len(weak) > 4 else ""
    st.warning(
        t(
            "Abstract coverage is uneven: {listed}{more}. This query cannot reach {unreachable} "
            "records that carry no abstract, so venue counts are not comparable without "
            "accounting for that gap.",
            listed=listed,
            more=more,
            unreachable=number(unreachable),
        )
    )


@dataclass(frozen=True)
class SearchChoices:
    """What the reader set in the sidebar."""

    rank_query: str
    title_query: str
    abstract_query: str
    author_query: str
    author_position: str
    tech_query: str
    area_choice: str
    venue_choice: str
    year_choice: int | str
    tier_scope: str
    class_choices: tuple[str, ...]
    abstract_scope: str
    only_with_bibtex: bool
    awards_only: bool
    page_size: int
    sort_choice: str


def _text_filters() -> dict[str, str]:
    with st.expander(t("Text"), expanded=True):
        rank_query = st.text_input(
            t("Ranked search (BM25)"),
            placeholder=t("e.g., memory corruption mitigations"),
            help=t(
                "Relevance-ranked full-text search over title, abstract and authors. "
                "Overrides the substring filters below."
            ),
            key="search_ranked",
        )
        title_query = st.text_input(
            t("Title contains"), placeholder=t("e.g., authentication"), key="search_title"
        )
        abstract_query = st.text_input(
            t("Abstract contains"), placeholder=t("e.g., LLM, SGX"), key="search_abstract"
        )
        author_query = st.text_input(
            t("Author contains"), placeholder=t("e.g., Sekar"), key="search_author"
        )
        author_position = st.selectbox(
            t("Author position"),
            tuple(SEARCH_POSITIONS),
            format_func=t,
            key="search_author_position",
            help=t("Applied only when Author contains is set."),
        )
        tech_query = st.text_input(
            t("Topic / tech"), placeholder=t("e.g., blockchain, 5G"), key="search_topic"
        )
    return {
        "rank_query": rank_query,
        "title_query": title_query,
        "abstract_query": abstract_query,
        "author_query": author_query,
        "author_position": author_position,
        "tech_query": tech_query,
    }


def _venue_and_year_filters(collector: Collector, years: Iterable[int]) -> dict[str, str | int]:
    with st.expander(t("Venue & year"), expanded=True):
        area_choice = st.selectbox(
            t("Research area"), AREA_OPTIONS, format_func=t, key="search_area"
        )
        tier_scope = st.selectbox(
            t("Venue tier scope"),
            tier_scope_options(),
            format_func=t,
            help=t("Security top-4: ACM CCS, IEEE S&P, USENIX Security, and NDSS."),
            key="search_tier_scope",
        )
        venue_options = _venue_options(collector, tiers_in_scope(tier_scope))
        if st.session_state.get("search_venue") not in venue_options:
            st.session_state["search_venue"] = ALL_VENUES
        venue_choice = st.selectbox(
            t("Venue"), venue_options, format_func=option_label, key="search_venue"
        )
        year_choice = st.selectbox(
            t("Year"),
            [ALL_YEARS, *sorted(years, reverse=True)],
            format_func=option_label,
            key="search_year",
        )
    return {
        "area_choice": area_choice,
        "tier_scope": tier_scope,
        "venue_choice": venue_choice,
        "year_choice": year_choice,
    }


def _record_filters() -> dict[str, tuple[str, ...] | str | bool]:
    with st.expander(t("Paper class"), expanded=False):
        class_choices = st.multiselect(
            t("Include"),
            [c.value for c in PaperClass],
            help=t("Filter by SoK, Survey, Poster, Workshop, Short, Journal or Article."),
            key="search_class",
        )

    with st.expander(t("Abstract & citation"), expanded=False):
        abstract_scope = st.selectbox(
            t("Abstract availability / length"),
            tuple(ABSTRACT_SCOPES),
            format_func=t,
            key="search_abstract_scope",
        )
        only_with_bibtex = st.checkbox(
            t("Has BibTeX"),
            help=t("Only include papers whose BibTeX entry has been fetched."),
            key="search_bibtex",
        )

    with st.expander(t("Awards"), expanded=False):
        awards_only = st.checkbox(
            t("Award winners only"),
            help=t("Only papers with a recorded Best or Distinguished Paper award."),
            key="search_awards",
        )
    return {
        "class_choices": tuple(class_choices),
        "abstract_scope": abstract_scope,
        "only_with_bibtex": only_with_bibtex,
        "awards_only": awards_only,
    }


def _display_choices() -> dict[str, int | str]:
    st.markdown(f"## {t('Display')}")
    page_size = st.select_slider(
        t("Results per page"), options=PAGE_SIZE_OPTIONS, value=50, key="search_page_size"
    )
    sort_choice = st.selectbox(
        t("Sort by"),
        tuple(SORT_ORDERS),
        format_func=t,
        help=t(
            "Relevance follows the ranked-search order and falls back to newest-first when "
            "no ranked query is set."
        ),
        key="search_sort",
    )
    return {"page_size": page_size, "sort_choice": sort_choice}


def _sidebar_choices(collector: Collector, years: Iterable[int]) -> SearchChoices:
    with st.sidebar:
        st.markdown(f"## {t('Filters')}")
        filters = {
            **_text_filters(),
            **_venue_and_year_filters(collector, years),
            **_record_filters(),
        }
        st.button(t("Reset all filters"), on_click=reset_search_state, width="stretch")
        return SearchChoices(**filters, **_display_choices())


def _database_filters(choices: SearchChoices) -> SearchFilters:
    filters = SearchFilters()
    if choices.title_query:
        filters.title_contains = choices.title_query
    if choices.abstract_query:
        filters.abstract_contains = choices.abstract_query
    if choices.author_query:
        filters.author_contains = choices.author_query
    if choices.tech_query:
        filters.technology = choices.tech_query
    if choices.venue_choice != ALL_VENUES:
        filters.event = choices.venue_choice
    if choices.year_choice != ALL_YEARS:
        filters.year = int(choices.year_choice)
    return filters


def _ranked_papers(collector: Collector, rank_query: str, filters: SearchFilters) -> list[Paper]:
    """BM25 over the FTS index, best match first. Venue and year go into the SQL."""
    ranked_rows = collector.db.search_ranked(
        rank_query, event=filters.event, year=filters.year, limit=None
    )
    return [
        Paper(
            **{
                field: row[field]
                for field in Paper.model_fields
                if field in row and row[field] is not None
            }
        )
        for row in ranked_rows
    ]


def _papers_with_author_at(papers: list[Paper], author: str, position: str) -> list[Paper]:
    position_key = SEARCH_POSITIONS[position]
    normalized_query = author.casefold()
    return [
        paper
        for paper in papers
        if any(
            normalized_query in listed.casefold()
            for listed in authors_at_position(paper.authors, position_key)
        )
    ]


def _matching_papers(
    collector: Collector, choices: SearchChoices, award_map: dict[str, list[str]]
) -> list[Paper]:
    filters = _database_filters(choices)
    if choices.rank_query:
        results = _ranked_papers(collector, choices.rank_query, filters)
    else:
        results = collector.search(filters, limit=None)
    allowed_tiers = tiers_in_scope(choices.tier_scope)
    if allowed_tiers is not None:
        results = [paper for paper in results if tier_for(paper.event) in allowed_tiers]
    if choices.area_choice != ALL_AREAS:
        results = [paper for paper in results if area_for(paper.event) == choices.area_choice]
    if choices.author_query and choices.author_position != ANY_POSITION:
        results = _papers_with_author_at(results, choices.author_query, choices.author_position)
    if choices.class_choices:
        wanted = {PaperClass(value) for value in choices.class_choices}
        results = [paper for paper in results if paper.paper_class in wanted]
    results = _abstract_scope_predicate(results, choices.abstract_scope)
    results = _bibtex_predicate(results, choices.only_with_bibtex)
    if choices.awards_only:
        results = [paper for paper in results if paper.paper_id in award_map]

    sort_key = SORT_ORDERS[choices.sort_choice]
    if sort_key is not None:
        results.sort(key=sort_key)
    return results


def _render_scope(collector: Collector, choices: SearchChoices) -> None:
    active_venue = (
        choices.venue_choice if choices.venue_choice != ALL_VENUES else t(choices.tier_scope)
    )
    release = release_identity(collector.config.profile_id or "")
    st.caption(
        t(
            "Active venue scope: {scope}. Corpus: {corpus}.",
            scope=active_venue,
            corpus=reader_label(release),
        )
    )


def _keep_page_in_range(choices: SearchChoices, total_pages: int) -> None:
    """Any change of filter goes back to the first page."""
    search_signature = astuple(choices)
    if st.session_state.get("search_signature") != search_signature:
        st.session_state["page_no"] = 1
        st.session_state["search_signature"] = search_signature
    st.session_state["page_no"] = min(
        max(1, int(st.session_state.get("page_no", 1))),
        total_pages,
    )


def _page_selector(total_pages: int) -> int:
    if total_pages <= 1:
        return 1
    nav_prev, nav_next = st.columns(2)
    with nav_prev:
        if st.button("‹", disabled=st.session_state["page_no"] <= 1, width="stretch"):
            st.session_state["page_no"] -= 1
            st.rerun()
    with nav_next:
        if st.button("›", disabled=st.session_state["page_no"] >= total_pages, width="stretch"):
            st.session_state["page_no"] += 1
            st.rerun()
    return int(st.number_input(t("Page"), 1, total_pages, key="page_no"))


def _render_page_of_results(results: list[Paper], choices: SearchChoices) -> list[Paper]:
    """Show the pager and the count, and return the papers of the current page."""
    page_size = choices.page_size
    total_pages = max(1, (len(results) + page_size - 1) // page_size)
    _keep_page_in_range(choices, total_pages)
    col_count, col_page = st.columns([3, 1])
    with col_page:
        page = _page_selector(total_pages)
    start = (page - 1) * page_size
    end = min(len(results), start + page_size)
    found = t("{count} papers found", count=number(len(results)))
    showing = t(
        "showing {first}–{last} · page {page} of {pages} · {size} per page",
        first=number(start + 1),
        last=number(end),
        page=page,
        pages=total_pages,
        size=page_size,
    )
    with col_count:
        st.markdown(
            f'<div class="results-bar"><span class="count">{found}</span>'
            f'<span class="sub">{showing}</span></div>',
            unsafe_allow_html=True,
        )
    return results[start:end]


def _results_table(papers: list[Paper], award_map: dict[str, list[str]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Title": paper.title or "—",
                "Authors": (paper.authors or "—")[:90]
                + ("…" if paper.authors and len(paper.authors) > 90 else ""),
                "Venue": paper.event or "—",
                "Tier": tier_for(paper.event),
                "Year": paper.year,
                "Award": award_label(award_map.get(paper.paper_id)),
                "Class": paper.paper_class.value,
                "Words": paper.abstract_words,
                "Abstract": truncate(paper.abstract),
                "Cite": paper.cite_command or "—",
                "Link": paper.ee or paper.url or "",
            }
            for paper in papers
        ]
    )


def _select_result(papers: list[Paper], award_map: dict[str, list[str]]) -> int:
    df = _results_table(papers, award_map)
    table_event = st.dataframe(
        df,
        width="stretch",
        hide_index=True,
        height=min(700, 70 + len(df) * 56),
        column_config={
            "Title": st.column_config.TextColumn(t("Title"), width="medium"),
            "Authors": st.column_config.TextColumn(t("Authors"), width="small"),
            "Venue": st.column_config.TextColumn(t("Venue"), width="small"),
            "Tier": st.column_config.TextColumn(t("Tier"), width="small"),
            "Year": st.column_config.NumberColumn(t("Year"), format="%d", width="small"),
            "Award": st.column_config.TextColumn(t("Award"), width="small"),
            "Class": st.column_config.TextColumn(t("Class"), width="small"),
            "Words": st.column_config.NumberColumn(t("Words"), format="%d", width="small"),
            "Abstract": st.column_config.TextColumn(t("Abstract preview"), width="large"),
            "Cite": st.column_config.TextColumn("\\cite{…}", width="small"),
            "Link": st.column_config.LinkColumn("DOI / URL", width="small", display_text=t("open")),
        },
        key="search_results_table",
        on_select="rerun",
        selection_mode="single-row",
    )
    return _selected_result_index(table_event.selection.rows, len(papers))


def _export_table(papers: list[Paper]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "title": paper.title,
                "authors": paper.authors,
                "first_author": paper.first_author,
                "venue": paper.event,
                "tier": tier_for(paper.event),
                "year": paper.year,
                "class": paper.paper_class.value,
                "abstract_words": paper.abstract_words,
                "doi": paper.doi,
                "ee": paper.ee,
                "url": paper.url,
                "abstract": paper.abstract,
                "cite_key": paper.cite_key,
                "bibtex": paper.bibtex,
            }
            for paper in papers
        ]
    )


def _render_exports(results: list[Paper]) -> None:
    full_df = _export_table(results)
    bib_text = "\n\n".join(paper.bibtex for paper in results if paper.bibtex)
    col_csv, col_json, col_bib, _ = st.columns([1, 1, 1, 3])
    with col_csv:
        st.download_button(
            t("Export CSV"),
            full_df.to_csv(index=False).encode("utf-8"),
            "topvenues_results.csv",
            "text/csv",
            width="stretch",
        )
    with col_json:
        st.download_button(
            t("Export JSON"),
            full_df.to_json(orient="records", indent=2),
            "topvenues_results.json",
            "application/json",
            width="stretch",
        )
    with col_bib:
        st.download_button(
            t("Export BibTeX"),
            bib_text or "% no BibTeX entries available",
            "topvenues_results.bib",
            "application/x-bibtex",
            width="stretch",
            disabled=not bib_text,
            help=t("LaTeX bibliography file with one BibTeX entry per result.")
            if bib_text
            else t("BibTeX not yet fetched for any paper in this result set."),
        )


def _external_link(address: str | None, label: str | None) -> str:
    if not address:
        return "—"
    return f'<a href="{safe_html(address)}" target="_blank">{safe_html(label)}</a>'


def _render_paper_card(paper: Paper) -> None:
    link = paper.ee or paper.url
    link_html = _external_link(link, link)
    doi_html = _external_link(paper.doi and f"https://doi.org/{paper.doi}", paper.doi)
    abstract_html = (
        safe_html(paper.abstract) if paper.abstract else f"<i>{t('No abstract available.')}</i>"
    )
    st.markdown(
        '<div class="paper-card">'
        f"<h3>{safe_html(paper.title)}</h3>"
        '<div class="paper-meta">'
        f"<span><b>{t('Authors')}:</b> {safe_html(paper.authors)}</span>"
        f"<span><b>{t('Venue')}:</b> {safe_html(paper.event)}</span>"
        f"<span><b>{t('Tier')}:</b> {safe_html(tier_for(paper.event))}</span>"
        f"<span><b>{t('Year')}:</b> {safe_html(paper.year)}</span>"
        f"<span><b>{t('Words')}:</b> {number(paper.abstract_words)}</span>"
        f"<span><b>DOI:</b> {doi_html}</span>"
        f"<span><b>{t('Link')}:</b> {link_html}</span>"
        "</div>"
        f"<div>{class_badge(paper.paper_class)}</div>"
        '<hr style="border:none; border-top:1px solid var(--border); margin:1rem 0">'
        f'<div class="paper-abstract">{abstract_html}</div>'
        "</div>",
        unsafe_allow_html=True,
    )


def _render_citation(paper: Paper) -> None:
    if not paper.bibtex:
        st.caption(t("BibTeX not yet fetched. Run `python -m src.cli bibtex` to populate."))
        return
    st.markdown("**BibTeX**")
    st.code(paper.bibtex, language="bibtex")
    col_cite, _ = st.columns([1, 3])
    with col_cite:
        st.code(paper.cite_command or "", language="latex")


def page_search() -> None:
    collector = load_collector()
    stats = collector.db.get_statistics()
    choices = _sidebar_choices(collector, stats["by_year"])
    if choices.abstract_query:
        _warn_about_abstract_coverage(str(collector.db.db_path), choices.venue_choice)
    award_map = corpus_award_map()
    results = _matching_papers(collector, choices, award_map)

    render_header(
        t("Security Paper Explorer"),
        t("Search a curated dataset from the configured security literature scope."),
    )
    render_card_row(corpus_cards(stats, filtered_count=len(results)))
    _render_scope(collector, choices)
    if not results:
        st.info(t("No papers match the current filters. Try widening the search."))
        return

    papers = _render_page_of_results(results, choices)
    selected_index = _select_result(papers, award_map)
    _render_exports(results)

    st.divider()
    st.subheader(t("Paper details"))
    st.caption(t("Select a row above to inspect that paper."))
    paper = papers[selected_index]
    _render_paper_card(paper)
    _render_citation(paper)
    render_annotation_editor(paper.paper_id)
