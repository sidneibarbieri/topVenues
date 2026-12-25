"""Manual abstract audit workbench."""

import html
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import streamlit as st

from src.manual_audit import (
    append_audit_decision,
    load_audit_progress,
    save_audit_progress,
    summarize_audit,
)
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


DECISION_MODES = {
    marked("Human only"): "human_only",
    marked("Human-supervised, Codex-assisted"): "human_supervised_codex_assisted",
}


@dataclass(frozen=True)
class AuditFiles:
    """Where one audit keeps its progress and its append-only decision log."""

    profile_id: str
    progress: Path
    decision_log: Path

    @classmethod
    def for_sample(cls, profile_id: str, sample_size: int) -> "AuditFiles":
        progress = (
            ARTIFACT_ROOT / "output" / "manual_audit" / f"{profile_id}-{sample_size}-progress.csv"
        )
        return cls(
            profile_id=profile_id,
            progress=progress,
            decision_log=progress.with_name(f"{profile_id}-{sample_size}-decisions.jsonl"),
        )


@dataclass(frozen=True)
class AuditDecision:
    """What the reviewer answered about one record."""

    label_complete: str
    label_uncontaminated: str
    label_matches_paper: str
    reviewer: str
    decision_mode: str
    notes: str

    @property
    def is_fully_labelled(self) -> bool:
        return AUDIT_UNLABELLED not in (
            self.label_complete,
            self.label_uncontaminated,
            self.label_matches_paper,
        )


def _render_progress(audit_frame: pd.DataFrame, files: AuditFiles) -> None:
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
            progress=files.progress.relative_to(ARTIFACT_ROOT),
            log=files.decision_log.relative_to(ARTIFACT_ROOT),
        )
    )


def _first_incomplete_record(audit_frame: pd.DataFrame) -> int:
    labelled_mask = audit_frame[
        ["label_complete", "label_uncontaminated", "label_matches_paper"]
    ].apply(lambda column: column.map(_audit_choice).ne(AUDIT_UNLABELLED))
    incomplete = labelled_mask.all(axis=1).loc[lambda values: ~values].index.tolist()
    return int(incomplete[0]) if incomplete else 0


def _render_navigation(position: int, record_count: int) -> None:
    navigation = st.columns([1, 2, 1])
    if navigation[0].button(t("← Previous"), disabled=position == 0, width="stretch"):
        st.session_state.audit_position = position - 1
        st.rerun()
    record_label = t("Record {position} of {total}", position=position + 1, total=record_count)
    navigation[1].markdown(
        f"<div style='text-align:center;padding:.45rem'><strong>{record_label}</strong></div>",
        unsafe_allow_html=True,
    )
    if navigation[2].button(t("Next →"), disabled=position == record_count - 1, width="stretch"):
        st.session_state.audit_position = position + 1
        st.rerun()


def _render_record(record: pd.Series) -> None:
    st.markdown(f"#### {html.escape(str(record['title']))}")
    st.caption(
        t(
            "{venue} · {year} · paper_id {paper_id} · abstract present: {present}",
            venue=record["venue"],
            year=record["year"],
            paper_id=record["paper_id"],
            present=t("yes") if record["abstract_present"] else t("no"),
        )
    )
    if str(record["source_url"]).strip():
        st.link_button(
            t("Open publisher/source record"), str(record["source_url"]), width="stretch"
        )
    st.text_area(
        t("Extracted abstract"),
        value=str(record["abstract"]),
        height=240,
        disabled=True,
        key=f"audit_abstract_{record['sample_id']}",
    )
    st.caption(
        t(
            "Complete = not truncated. Uncontaminated = no navigation, captions, or unrelated "
            "text. Matches paper = source title and abstract refer to this exact work."
        )
    )


def _previous_reviewer(audit_frame: pd.DataFrame, position: int) -> str:
    prior_decisions = audit_frame.iloc[:position].loc[
        lambda frame: frame["decision_mode"].astype(str).str.strip().ne("")
    ]
    return (
        str(prior_decisions.iloc[-1]["reviewer"]).strip()
        if not prior_decisions.empty
        else "Sidnei Barbieri"
    )


def _label_question(question: str, stored_label: object) -> str:
    return st.radio(
        question,
        AUDIT_CHOICES,
        format_func=t,
        index=AUDIT_CHOICES.index(_audit_choice(stored_label)),
        horizontal=True,
    )


def _decision_form(record: pd.Series, previous_reviewer: str) -> AuditDecision | None:
    """The answers when the reviewer submits the form, None otherwise."""
    # Provenance is a claim about who judged THIS record, so it is never carried
    # forward from the previous one. Letting it persist silently attributed 141
    # of 200 records to an assistant the operator had not selected for them.
    stored_mode = str(record["decision_mode"]).strip() or "human_only"
    selected_mode_label = next(
        label for label, value in DECISION_MODES.items() if value == stored_mode
    )
    with st.form(f"audit_form_{record['sample_id']}"):
        decision_mode_label = st.selectbox(
            t("Decision mode"),
            tuple(DECISION_MODES),
            format_func=t,
            index=tuple(DECISION_MODES).index(selected_mode_label),
            help=t(
                "Describes who judged this record. It resets to human-only for each record and "
                "is never inherited from the previous one."
            ),
        )
        reviewer = st.text_input(
            t("Reviewer"),
            value=str(record["reviewer"]).strip()
            or st.session_state.get("audit_reviewer")
            or previous_reviewer,
        )
        label_complete = _label_question(t("Is the abstract complete?"), record["label_complete"])
        label_uncontaminated = _label_question(
            t("Is the abstract uncontaminated?"), record["label_uncontaminated"]
        )
        label_matches_paper = _label_question(
            t("Does the abstract match this exact paper?"), record["label_matches_paper"]
        )
        notes = st.text_area(t("Notes (optional)"), value=str(record["notes"]), height=90)
        submitted = st.form_submit_button(t("Save decision and open next"), width="stretch")
    if not submitted:
        return None
    return AuditDecision(
        label_complete=label_complete,
        label_uncontaminated=label_uncontaminated,
        label_matches_paper=label_matches_paper,
        reviewer=reviewer.strip(),
        decision_mode=DECISION_MODES[decision_mode_label],
        notes=notes.strip(),
    )


def _record_decision(
    audit_frame: pd.DataFrame, position: int, decision: AuditDecision, files: AuditFiles
) -> None:
    audit_frame.loc[position, "label_complete"] = decision.label_complete.casefold()
    audit_frame.loc[position, "label_uncontaminated"] = decision.label_uncontaminated.casefold()
    audit_frame.loc[position, "label_matches_paper"] = decision.label_matches_paper.casefold()
    audit_frame.loc[position, "reviewer"] = decision.reviewer
    audit_frame.loc[position, "decision_mode"] = decision.decision_mode
    audit_frame.loc[position, "notes"] = decision.notes
    save_audit_progress(audit_frame, files.progress)
    append_audit_decision(
        audit_frame.loc[position],
        profile_id=files.profile_id,
        sample_size=len(audit_frame),
        progress_path=files.progress.relative_to(ARTIFACT_ROOT),
        decision_log_path=files.decision_log,
    )


def _submit_decision(
    audit_frame: pd.DataFrame, position: int, decision: AuditDecision, files: AuditFiles
) -> None:
    if not decision.reviewer:
        st.error(t("Enter the human reviewer's name before saving."))
        return
    if not decision.is_fully_labelled:
        st.error(t("Answer all three questions before saving this record."))
        return
    _record_decision(audit_frame, position, decision, files)
    st.session_state.audit_reviewer = decision.reviewer
    st.session_state.audit_decision_mode = decision.decision_mode
    st.session_state.audit_position = min(position + 1, len(audit_frame) - 1)
    st.rerun()


def _render_progress_download(audit_frame: pd.DataFrame, files: AuditFiles) -> None:
    st.download_button(
        t("Download current audit progress (CSV)"),
        audit_frame.to_csv(index=False).encode("utf-8"),
        file_name=files.progress.name,
        mime="text/csv",
        width="stretch",
    )
    summary = summarize_audit(audit_frame)
    if summary.labelled:
        st.caption(
            t(
                "{usable}/{labelled} completed records currently satisfy all three criteria. "
                "Partial rows are excluded from the estimate.",
                usable=summary.usable,
                labelled=summary.labelled,
            )
        )


def _render_manual_audit(sample: pd.DataFrame, profile_id: str) -> None:
    files = AuditFiles.for_sample(profile_id, len(sample))
    audit_frame = load_audit_progress(sample, files.progress)
    _render_progress(audit_frame, files)

    if "audit_position" not in st.session_state:
        st.session_state.audit_position = _first_incomplete_record(audit_frame)
    position = min(max(int(st.session_state.audit_position), 0), len(audit_frame) - 1)
    _render_navigation(position, len(audit_frame))
    record = audit_frame.iloc[position]
    _render_record(record)
    decision = _decision_form(record, _previous_reviewer(audit_frame, position))
    if decision is not None:
        _submit_decision(audit_frame, position, decision, files)
    _render_progress_download(audit_frame, files)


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
