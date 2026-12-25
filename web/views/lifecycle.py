"""Dataset lifecycle page."""

import asyncio

import pandas as pd
import streamlit as st

from src.abstract_fetcher import AbstractFetcher
from src.collector import Collector
from web.components import render_header
from web.corpus import load_collector, run_async
from web.i18n import t
from web.views.evidence import PROFILE_REFRESH_GUIDE


def page_pipeline() -> None:
    collector = load_collector()
    render_header(
        t("Pipeline"),
        t("Run the data collection pipeline. Each step is incremental and safe to repeat."),
    )

    if collector.config.immutable_snapshot:
        st.warning(
            t(
                "This is a released immutable profile. Interactive refresh controls are disabled "
                "so a live API run cannot alter the corpus shown in this release. Create, "
                "validate, and publish a separate successor profile for any refresh."
            )
        )
        st.markdown(
            t(
                "Refreshes are created as a new named profile through the [profile refresh "
                "procedure]({guide}). The current snapshot is never modified in place.",
                guide=PROFILE_REFRESH_GUIDE,
            )
        )
        gate_field, evidence_field = t("Gate"), t("Evidence")
        gates = (
            (t("1. Declare"), t("New profile ID, venues, years, and source policy")),
            (t("2. Collect"), t("Timestamped source logs and field provenance")),
            (t("3. Identify"), t("Exact-resource merges and manual adjudication queue")),
            (t("4. Enrich"), t("Abstract/BibTeX coverage and missing-data report")),
            (t("5. Compare"), t("Added, removed, retained, coverage, venue, and year deltas")),
            (t("6. Audit"), t("Automated tests plus a new snapshot-bound manual sample")),
            (
                t("7. Freeze"),
                t("Manifest, SHA-256, clean reviewer reproduction, and release tag"),
            ),
        )
        lifecycle = pd.DataFrame(
            [{gate_field: gate, evidence_field: evidence} for gate, evidence in gates]
        )
        st.dataframe(lifecycle, width="stretch", hide_index=True)
        st.code(
            "python scripts/compare_profiles.py PREVIOUS SUCCESSOR --output profile-diff.json",
            language="bash",
        )
        st.caption(
            t(
                "Historical snapshot binaries are fetched explicitly before comparison; they are "
                "not duplicated in every current release."
            )
        )
        return

    tab_dl, tab_cons, tab_extr = st.tabs([t("Download"), t("Consolidate"), t("Extract abstracts")])

    with tab_dl:
        st.write(
            t(
                "Fetches DBLP JSON files for every configured venue and year. Skips files that "
                "already exist and validate cleanly."
            )
        )
        if st.button(t("Run download"), type="primary", width="stretch", key="dl_btn"):
            with st.spinner(t("Downloading…")):
                run_async(Collector().run_download())
                st.success(t("Download complete."))
                st.cache_resource.clear()

    with tab_cons:
        st.write(
            t(
                "Merges downloaded JSON into the SQLite database. Existing abstracts are "
                "preserved (idempotent upsert with `COALESCE`)."
            )
        )
        if st.button(t("Run consolidate"), type="primary", width="stretch", key="cons_btn"):
            with st.spinner(t("Consolidating…")):
                run_async(Collector().run_consolidate())
                st.success(t("Consolidation complete."))
                st.cache_resource.clear()

    with tab_extr:
        st.warning(
            t(
                "Rate-limited. Open APIs (Semantic Scholar / OpenAlex / CrossRef) run in "
                "parallel; publisher scrapers run sequentially with throttling."
            )
        )
        col_a, col_b = st.columns(2)
        with col_a:
            batch_size = st.number_input(t("Batch size"), 1, 100, 10)
        with col_b:
            max_papers = st.number_input(t("Max papers (0 = all)"), 0, 10000, 0)

        if st.button(t("Run extraction"), type="primary", width="stretch", key="ext_btn"):
            collector = Collector()
            collector.config.batch_size = batch_size
            collector.papers = collector._load_papers_from_disk()
            to_process = [p for p in collector.papers if not p.abstract]
            if max_papers > 0:
                to_process = to_process[:max_papers]
            if not to_process:
                st.info(t("All papers already have abstracts."))
                return
            progress = st.progress(0.0)
            status = st.empty()
            total = len(to_process)
            status.text(t("{done} / {total} papers processed…", done=0, total=total))

            async def run_extraction():
                fetcher = AbstractFetcher(collector)
                for idx, paper in enumerate(to_process, 1):
                    await collector._extract_single_abstract(paper, fetcher)
                    progress.progress(idx / total)
                    status.text(t("{done} / {total} papers processed…", done=idx, total=total))
                    if idx % collector.config.batch_size == 0:
                        collector._save_dataset()
                        await asyncio.sleep(60)
                await fetcher.close()
                collector._save_dataset()

            run_async(run_extraction())
            st.success(t("Extraction complete."))
            st.cache_resource.clear()
