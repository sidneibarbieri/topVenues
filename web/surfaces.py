"""Study comparisons and local mention screening use distinct populations."""

import json
from pathlib import Path
from urllib.parse import quote

import streamlit as st

from src.collector import Collector
from src.surface_report import MODELS, RECORDS, SURFACES, surface_report
from web import charts
from web.i18n import chart_number_locale, marked, number, percent, t
from web.theme import ChartPalette

LABELS = {
    "edge": marked("Edge appliances"),
    "iot": marked("IoT and firmware"),
    "browser": marked("Browsers"),
    "os": marked("OS kernels"),
    "mobile": marked("Mobile platforms"),
    "client": marked("Document clients"),
    "enterprise": marked("Enterprise servers"),
    "ics": marked("Industrial control"),
}
FIELDS = {
    "both": marked("Both fields"),
    "title": marked("Title only"),
    "abstract": marked("Abstract only"),
}


def _study(study: dict, surface: str, palette: ChartPalette) -> None:
    papers = study["paper_counts"][surface]
    entries = study["entry_counts"][surface]
    research, record, difference = st.columns(3)
    research.metric(t("Classified papers"), percent(papers / study["papers"]))
    research.caption(t("{hits} of {total}", hits=number(papers), total=number(study["papers"])))
    record.metric(t("Classified entries"), percent(entries / study["entries"]))
    record.caption(t("{hits} of {total}", hits=number(entries), total=number(study["entries"])))
    gap = study["gap_pp"][surface]
    difference.metric(t("Difference (pp)"), ("+" if gap > 0 else "") + number(gap, 1))
    difference.caption(t("Papers minus entries"))
    rows = [
        {
            "surface": t(LABELS[key]),
            "gap": value,
            "label": ("+" if value > 0 else "") + number(value, 1),
        }
        for key, value in study["gap_pp"].items()
    ]
    st.altair_chart(
        charts.apply_theme(charts.surface_gaps(rows, palette), palette, chart_number_locale()),
        width="stretch",
    )
    st.caption(
        t(
            "Share of papers minus share of entries, in percentage points. The records measure documented exploitation, not incident rates."
        )
    )
    st.caption(
        t(
            "Streetlight · 6,098 papers, 2019–2026. Shares exclude items outside the eight surfaces. Jensen–Shannon divergence: {bits} bits. [Study]({url})",
            bits=number(study["jsd_bits"], 3),
            url=study["source"],
        )
    )
    with st.expander(t("Gateway audit and early coverage")):
        audit = study["gateway_audit"]
        st.write(
            t(
                "Both models selected {shared} papers. Qwen alone selected {qwen} and Mistral alone {mistral}. Agreement does not establish accuracy.",
                shared=audit["shared"],
                qwen=audit["qwen_only"],
                mistral=audit["mistral_only"],
            )
        )
        window = audit["cs_cr_2024_2025"]
        st.write(
            t(
                "In the linked 2024–2025 subset, {hits} of {total} selected by either model and {both} of {shared} selected by both had a cs.CR match at least {days} days before the conference month. This is retrospective coverage, not a forecast.",
                hits=window["either"][0],
                total=window["either"][1],
                both=window["both"][0],
                shared=window["both"][1],
                days=window["days"],
            )
        )


def _reading_list(report: dict) -> None:
    years = report["years"]
    st.caption(
        t(
            "{profile} · {total} local top-4 records. A mention need not be the primary target.",
            profile=report["profile"],
            total=number(sum(row["papers"] for row in years.values())),
        )
    )
    if not years:
        st.info(t("No dated top-4 papers in this workspace."))
        return
    st.dataframe(
        [
            {
                t("Year"): t("{year} (partial)", year=year)
                if year in report["partial_years"]
                else str(year),
                t("Mentions"): row["matches"],
                t("Papers in scope"): row["papers"],
                t("Share of papers"): percent(row["matches"] / row["papers"]),
                t("Missing abstracts"): row["missing_abstract"],
            }
            for year, row in years.items()
        ],
        hide_index=True,
        width="stretch",
    )
    year_filter, evidence_filter = st.columns(2)
    selected = year_filter.multiselect(t("Publication years"), list(years))
    fields = evidence_filter.multiselect(
        t("Matched fields"), list(FIELDS), format_func=lambda key: t(FIELDS[key])
    )
    rows = [
        {
            t("Year"): str(row["year"]),
            t("Matched fields"): t(FIELDS[row["evidence"]]),
            t("Matched term"): row["term"],
            t("Title"): row["title"],
            t("Venue"): row["venue"],
            "DBLP": "https://dblp.org/rec/" + quote(row["key"]) if row["key"] else None,
        }
        for row in report["candidates"]
        if (not fields or row["evidence"] in fields) and (not selected or row["year"] in selected)
    ]
    st.caption(t("{count} candidates", count=number(len(rows))))
    if rows:
        st.dataframe(
            rows,
            column_order=["DBLP", *list(rows[0])[:-1]],
            hide_index=True,
            column_config={"DBLP": st.column_config.LinkColumn(display_text=t("Open record"))},
            width="stretch",
        )


def _preprints(feed: dict | None) -> None:
    if feed is None:
        st.info(t("No preprint snapshot available."))
        return
    st.caption(
        t(
            "{count} of {total} flagged preprints mention this surface. Radar snapshot: {date} · {profile}. These are separate from the proceedings.",
            count=number(len(feed["matches"])),
            total=number(feed["flagged"]),
            date=feed["retrieved_at"][:10],
            profile=feed["profile"],
        )
    )
    for item in feed["matches"]:
        st.link_button(item["title"], "https://arxiv.org/abs/" + quote(item["arxiv_id"]))
        st.caption(item["submitted"][:10] + " · " + item["term"])
    st.caption(t("Thank you to arXiv for use of its open access interoperability."))


def render_surfaces(collector: Collector, root: Path, palette: ChartPalette) -> None:
    topic, classifier, reference = st.columns([2, 1, 1])
    surface = topic.selectbox(t("Study surface"), SURFACES, format_func=lambda key: t(LABELS[key]))
    model = classifier.selectbox(t("Study model"), list(MODELS), format_func=str.title)
    record = reference.selectbox(
        t("Exploitation record"),
        list(RECORDS),
        format_func={"kev": "CISA KEV", "p0": "Project Zero"}.__getitem__,
    )
    result = surface_report(collector, root, surface, model, record)
    comparison, papers, radar = st.tabs(
        [t("Published comparison"), t("Local reading list"), t("Flagged preprints")]
    )
    with comparison:
        _study(result["study"], surface, palette)
    with papers:
        _reading_list(result["mentions"])
    with radar:
        _preprints(result["mentions"]["radar"])
    st.download_button(
        t("Full surface report (JSON)"),
        json.dumps(result, ensure_ascii=False),
        file_name=f"{surface}-{model}-{record}.json",
        mime="application/json",
    )
