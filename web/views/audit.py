"""Manual abstract audit workbench."""

import html

import pandas as pd
import streamlit as st

from web.corpus import ARTIFACT_ROOT, cached_audit_sample, load_collector
from web.i18n import marked, percent, t

AUDIT_UNLABELLED = marked("Unlabelled")


AUDIT_YES = marked("Yes")


AUDIT_NO = marked("No")


AUDIT_CHOICES = (AUDIT_UNLABELLED, AUDIT_YES, AUDIT_NO)


def _audit_choice(value: object) -> str:
    normalized = str(value).strip().casefold()
    if normalized in {"yes", "true", "1", "y"}:
        return AUDIT_YES
    if normalized in {"no", "false", "0", "n"}:
        return AUDIT_NO
    return AUDIT_UNLABELLED


def _render_manual_audit(sample: pd.DataFrame, profile_id: str) -> None:
    from src.manual_audit import (
        append_audit_decision,
        load_audit_progress,
        save_audit_progress,
        summarize_audit,
    )

    progress_path = (
        ARTIFACT_ROOT / "output" / "manual_audit" / f"{profile_id}-{len(sample)}-progress.csv"
    )
    decision_log_path = progress_path.with_name(f"{profile_id}-{len(sample)}-decisions.jsonl")
    audit_frame = load_audit_progress(sample, progress_path)
    summary = summarize_audit(audit_frame)
    completion = summary.labelled / summary.sampled if summary.sampled else 0.0
    st.progress(
        completion,
        text=t("{done}/{total} records completed", done=summary.labelled, total=summary.sampled),
    )
    metric_columns = st.columns(3)
    metric_columns[0].metric(t("Completed"), summary.labelled)
    metric_columns[1].metric(t("Remaining"), summary.sampled - summary.labelled)
    metric_columns[2].metric(
        t("Usable among completed"),
        percent(summary.usable_rate) if summary.usable_rate is not None else "—",
    )
    st.caption(
        t(
            "Progress is saved atomically to `{progress}`; decision provenance is append-only "
            "in `{log}`.",
            progress=progress_path.relative_to(ARTIFACT_ROOT),
            log=decision_log_path.relative_to(ARTIFACT_ROOT),
        )
    )

    if "audit_position" not in st.session_state:
        labelled_mask = audit_frame[
            ["label_complete", "label_uncontaminated", "label_matches_paper"]
        ].apply(lambda column: column.map(_audit_choice).ne(AUDIT_UNLABELLED))
        incomplete = labelled_mask.all(axis=1).loc[lambda values: ~values].index.tolist()
        st.session_state.audit_position = int(incomplete[0]) if incomplete else 0

    position = min(max(int(st.session_state.audit_position), 0), len(audit_frame) - 1)
    navigation = st.columns([1, 2, 1])
    if navigation[0].button(t("← Previous"), disabled=position == 0, width="stretch"):
        st.session_state.audit_position = position - 1
        st.rerun()
    record_label = t("Record {position} of {total}", position=position + 1, total=len(audit_frame))
    navigation[1].markdown(
        f"<div style='text-align:center;padding:.45rem'><strong>{record_label}</strong></div>",
        unsafe_allow_html=True,
    )
    if navigation[2].button(
        t("Next →"), disabled=position == len(audit_frame) - 1, width="stretch"
    ):
        st.session_state.audit_position = position + 1
        st.rerun()

    row = audit_frame.iloc[position]
    st.markdown(f"#### {html.escape(str(row['title']))}")
    st.caption(
        t(
            "{venue} · {year} · paper_id {paper_id} · abstract present: {present}",
            venue=row["venue"],
            year=row["year"],
            paper_id=row["paper_id"],
            present=t("yes") if row["abstract_present"] else t("no"),
        )
    )
    if str(row["source_url"]).strip():
        st.link_button(t("Open publisher/source record"), str(row["source_url"]), width="stretch")
    st.text_area(
        t("Extracted abstract"),
        value=str(row["abstract"]),
        height=240,
        disabled=True,
        key=f"audit_abstract_{row['sample_id']}",
    )
    st.caption(
        t(
            "Complete = not truncated. Uncontaminated = no navigation, captions, or unrelated "
            "text. Matches paper = source title and abstract refer to this exact work."
        )
    )

    decision_mode_labels = {
        marked("Human only"): "human_only",
        marked("Human-supervised, Codex-assisted"): "human_supervised_codex_assisted",
    }
    prior_decisions = audit_frame.iloc[:position].loc[
        lambda frame: frame["decision_mode"].astype(str).str.strip().ne("")
    ]
    prior_reviewer = (
        str(prior_decisions.iloc[-1]["reviewer"]).strip()
        if not prior_decisions.empty
        else "Sidnei Barbieri"
    )
    # Provenance is a claim about who judged THIS record, so it is never carried
    # forward from the previous one. Letting it persist silently attributed 141
    # of 200 records to an assistant the operator had not selected for them.
    stored_mode = str(row["decision_mode"]).strip() or "human_only"
    selected_mode_label = next(
        label for label, value in decision_mode_labels.items() if value == stored_mode
    )
    with st.form(f"audit_form_{row['sample_id']}"):
        decision_mode_label = st.selectbox(
            t("Decision mode"),
            tuple(decision_mode_labels),
            format_func=t,
            index=tuple(decision_mode_labels).index(selected_mode_label),
            help=t(
                "Describes who judged this record. It resets to human-only for each record and "
                "is never inherited from the previous one."
            ),
        )
        reviewer = st.text_input(
            t("Reviewer"),
            value=str(row["reviewer"]).strip()
            or st.session_state.get("audit_reviewer")
            or prior_reviewer,
        )
        label_complete = st.radio(
            t("Is the abstract complete?"),
            AUDIT_CHOICES,
            format_func=t,
            index=AUDIT_CHOICES.index(_audit_choice(row["label_complete"])),
            horizontal=True,
        )
        label_uncontaminated = st.radio(
            t("Is the abstract uncontaminated?"),
            AUDIT_CHOICES,
            format_func=t,
            index=AUDIT_CHOICES.index(_audit_choice(row["label_uncontaminated"])),
            horizontal=True,
        )
        label_matches_paper = st.radio(
            t("Does the abstract match this exact paper?"),
            AUDIT_CHOICES,
            format_func=t,
            index=AUDIT_CHOICES.index(_audit_choice(row["label_matches_paper"])),
            horizontal=True,
        )
        notes = st.text_area(t("Notes (optional)"), value=str(row["notes"]), height=90)
        save_and_next = st.form_submit_button(t("Save decision and open next"), width="stretch")

    if save_and_next:
        selected_labels = (label_complete, label_uncontaminated, label_matches_paper)
        if not reviewer.strip():
            st.error(t("Enter the human reviewer's name before saving."))
        elif AUDIT_UNLABELLED in selected_labels:
            st.error(t("Answer all three questions before saving this record."))
        else:
            audit_frame.loc[position, "label_complete"] = label_complete.casefold()
            audit_frame.loc[position, "label_uncontaminated"] = label_uncontaminated.casefold()
            audit_frame.loc[position, "label_matches_paper"] = label_matches_paper.casefold()
            audit_frame.loc[position, "reviewer"] = reviewer.strip()
            audit_frame.loc[position, "decision_mode"] = decision_mode_labels[decision_mode_label]
            audit_frame.loc[position, "notes"] = notes.strip()
            save_audit_progress(audit_frame, progress_path)
            append_audit_decision(
                audit_frame.loc[position],
                profile_id=profile_id,
                sample_size=len(audit_frame),
                progress_path=progress_path.relative_to(ARTIFACT_ROOT),
                decision_log_path=decision_log_path,
            )
            st.session_state.audit_reviewer = reviewer.strip()
            st.session_state.audit_decision_mode = decision_mode_labels[decision_mode_label]
            st.session_state.audit_position = min(position + 1, len(audit_frame) - 1)
            st.rerun()

    st.download_button(
        t("Download current audit progress (CSV)"),
        audit_frame.to_csv(index=False).encode("utf-8"),
        file_name=progress_path.name,
        mime="text/csv",
        width="stretch",
    )
    if summary.labelled:
        st.caption(
            t(
                "{usable}/{labelled} completed records currently satisfy all three criteria. "
                "Partial rows are excluded from the estimate.",
                usable=summary.usable,
                labelled=summary.labelled,
            )
        )


def render_audit_workbench() -> None:
    """Render the optional annotation and import controls."""
    st.markdown(
        t(
            "TopVenues generates a deterministic, venue-stratified sample. Each extracted "
            "abstract must be compared with the linked source and labelled for completeness, "
            "contamination, and paper identity. Human-only and human-supervised assisted "
            "decisions are recorded separately; unsupervised automated labels do not satisfy "
            "this protocol."
        )
    )
    collector = load_collector()
    audit_size = st.number_input(
        t("Audit sample size"), min_value=20, max_value=500, value=200, step=20
    )
    sample = cached_audit_sample(str(collector.db.db_path), int(audit_size))
    _render_manual_audit(sample, collector.config.profile_id)
    with st.expander(t("Import an externally completed audit sheet")):
        uploaded_audit = st.file_uploader(
            t("Upload completed annotation sheet"),
            type=["csv"],
            help=t(
                "Accepted labels: yes/no, true/false, 1/0. Partially labelled rows are excluded."
            ),
        )
        if uploaded_audit is None:
            return

        from src.manual_audit import summarize_audit

        uploaded_frame = pd.read_csv(uploaded_audit, keep_default_na=False)
        uploaded_summary = summarize_audit(uploaded_frame)
        if uploaded_summary.labelled == 0:
            st.warning(t("The uploaded sheet contains no fully labelled rows."))
            return
        st.metric(
            t("Usable abstract rate among labelled records"),
            percent(uploaded_summary.usable_rate),
        )
        st.caption(
            t(
                "{usable}/{labelled} usable; 95% Wilson interval {low}–{high}.",
                usable=uploaded_summary.usable,
                labelled=uploaded_summary.labelled,
                low=percent(uploaded_summary.ci95_low),
                high=percent(uploaded_summary.ci95_high),
            )
        )
