"""Headers, cards and interactive charts shared by the pages."""

import html
from dataclasses import dataclass

import altair as alt
import pandas as pd
import streamlit as st

from src.chart_interactions import selected_chart_value
from src.models import PaperClass
from web import charts
from web.i18n import chart_number_locale, number, percent, t
from web.theme import active_theme


@dataclass(frozen=True)
class PageMovement:
    """One question a page answers, and the means it offers for answering it."""

    question: str
    answer: str


ABSTRACT_PREVIEW_CHARS = 280


def award_label(labels: list[str] | None) -> str:
    """Plain-text award label for the results table (no glyph, keeps sort/filter clean)."""
    return "; ".join(labels) if labels else ""


def safe_html(value: object) -> str:
    if value is None:
        return "—"
    return html.escape(str(value), quote=True)


def truncate(text: str | None, max_chars: int = ABSTRACT_PREVIEW_CHARS) -> str:
    if not text:
        return "—"
    text = text.strip()
    if len(text) <= max_chars:
        return text
    return text[:max_chars].rsplit(" ", 1)[0] + "…"


def class_badge(paper_class: PaperClass) -> str:
    return f'<span class="tag tag-{paper_class.value.lower()}">{paper_class.value}</span>'


def render_header(title: str, subtitle: str) -> None:
    st.markdown(
        f'<div class="app-header"><h1>{title}</h1><p>{subtitle}</p></div>',
        unsafe_allow_html=True,
    )


@dataclass(frozen=True)
class HeadlineCard:
    """One figure in a page's headline row.

    Every page builds these from live corpus counts, so a card cannot state a
    number the corpus no longer holds.
    """

    name: str
    value: str
    note: str


def _percentage(part: int, whole: int) -> str:
    return percent(part / whole) if whole else t("n/a")


def artifact_claims(stats: dict) -> tuple[HeadlineCard, ...]:
    """The headline row for the corpus as a whole."""
    total = stats["total_papers"]
    with_abstracts = stats["with_abstracts"]
    with_bibtex = stats.get("with_bibtex", 0)
    venues = len(stats.get("by_event", ()))
    years = sorted(year for year in stats.get("by_year", {}) if year)
    return (
        HeadlineCard(
            t("Corpus"),
            number(total),
            t("cybersecurity papers across {venues} venues", venues=venues),
        ),
        HeadlineCard(
            t("Abstracts"),
            _percentage(with_abstracts, total),
            t("{count} searchable abstracts", count=number(with_abstracts)),
        ),
        HeadlineCard(
            "BibTeX", _percentage(with_bibtex, total), t("records ready for citation export")
        ),
        HeadlineCard(
            t("Coverage"),
            f"{years[0]}\u2013{years[-1]}" if years else t("n/a"),
            t("publication years in this snapshot"),
        ),
    )


def render_movements(movements: tuple[PageMovement, ...]) -> None:
    """Name what a page is for before the reader meets its first chart."""
    for column, movement in zip(st.columns(len(movements)), movements, strict=True):
        with column:
            st.markdown(f"**{t(movement.question)}**  ")
            st.caption(t(movement.answer))


def render_card_row(cards: tuple[HeadlineCard, ...]) -> None:
    """Render a headline row. Every page uses this, so the rows stay identical.

    The HTML must stay flat: Streamlit runs markdown before inserting raw HTML,
    so any line indented four or more spaces becomes a code block.
    """
    markup = "".join(
        '<div class="claim">'
        f'<div class="name">{safe_html(card.name)}</div>'
        f'<div class="value">{safe_html(card.value)}</div>'
        f'<div class="note">{safe_html(card.note)}</div>'
        "</div>"
        for card in cards
    )
    st.markdown(f'<div class="claim-grid">{markup}</div>', unsafe_allow_html=True)


def corpus_cards(stats: dict, filtered_count: int | None = None) -> tuple[HeadlineCard, ...]:
    """The headline row for a page that filters the corpus.

    `filtered_count` adds a card naming how much of the corpus the current
    filters leave; it is omitted on pages that do not filter.
    """
    total = stats["total_papers"]
    with_abstracts = stats["with_abstracts"]
    with_bibtex = stats.get("with_bibtex", 0)
    venues = len(stats["by_event"])
    cards = (
        HeadlineCard(
            t("Papers indexed"), number(total), t("across {venues} venues", venues=venues)
        ),
        HeadlineCard(
            t("With abstract"),
            number(with_abstracts),
            t("{share} coverage", share=_percentage(with_abstracts, total)),
        ),
        HeadlineCard(
            t("With BibTeX"),
            number(with_bibtex),
            t("{share} coverage", share=_percentage(with_bibtex, total)),
        ),
    )
    if filtered_count is None:
        return cards
    return (
        *cards,
        HeadlineCard(
            t("Currently shown"),
            number(filtered_count),
            t("{share} of the corpus", share=_percentage(filtered_count, total)),
        ),
    )


def count_with_share(counts: pd.Series) -> list[str]:
    """Label each bar with its count and its share, so rare rows still read.

    A class holding 86 of 15,286 records draws a bar under a pixel wide. The
    share is what tells a reader whether that class is worth a protocol
    decision, and no bar length can carry it at this range.
    """
    total = counts.sum()
    return [
        f"{number(count)} ({percent(count / total)})" if total else number(count)
        for count in counts
    ]


def yearly_counts(counts_by_year: dict[int, int], partial_years: list[int]) -> pd.DataFrame:
    """Papers per year, with the unfinished years flagged so they read as partial."""
    partial = set(partial_years)
    rows = [
        {
            t("Year"): year,
            t("Papers"): count,
            "Partial": year in partial,
            "Label": t("{count} · partial", count=number(count))
            if year in partial
            else number(count),
        }
        for year, count in sorted(counts_by_year.items())
    ]
    return pd.DataFrame(rows)


def interactive_bar_chart(
    data: pd.DataFrame,
    category: str,
    value: str,
    key: str,
    height: int,
    *,
    horizontal: bool = True,
    sort: str | list | None = "-x",
    category_title: str | None = None,
    value_title: str | None = None,
    value_format: str = ",",
    value_scale: alt.Scale | None = None,
    label_field: str | None = None,
    whole: float | None = None,
    partial_field: str | None = None,
) -> object | None:
    """Render a selectable bar chart and return the category the reader picked."""
    selection_name = f"{key}_selection"
    selection = alt.selection_point(selection_name, fields=[category], on="click", clear="dblclick")
    chart = charts.apply_theme(
        charts.bar_chart(
            data,
            category,
            value,
            selection,
            active_theme().chart,
            horizontal=horizontal,
            sort=sort,
            category_title=category_title,
            value_title=value_title,
            value_format=value_format,
            height=height,
            value_scale=value_scale,
            label_field=label_field,
            whole=whole,
            partial_field=partial_field,
        ),
        active_theme().chart,
        chart_number_locale(),
    )
    event = st.altair_chart(
        chart, key=key, on_select="rerun", selection_mode=selection_name, theme=None
    )
    return selected_chart_value(event, selection_name, category)


def interactive_line_chart(
    data: pd.DataFrame,
    x_field: str,
    y_field: str,
    key: str,
    height: int,
    *,
    x_title: str | None = None,
    y_title: str | None = None,
    value_format: str = ",",
) -> object | None:
    """Render a selectable chronological chart and return the point picked."""
    selection_name = f"{key}_selection"
    selection = alt.selection_point(selection_name, fields=[x_field], on="click", clear="dblclick")
    chart = charts.apply_theme(
        charts.line_chart(
            data,
            x_field,
            y_field,
            selection,
            active_theme().chart,
            x_title=x_title,
            y_title=y_title,
            value_format=value_format,
            height=height,
        ),
        active_theme().chart,
        chart_number_locale(),
    )
    event = st.altair_chart(
        chart, key=key, on_select="rerun", selection_mode=selection_name, theme=None
    )
    return selected_chart_value(event, selection_name, x_field)
