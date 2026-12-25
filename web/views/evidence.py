"""Evidence page."""

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from web.components import render_header
from web.corpus import ARTIFACT_ROOT, load_collector, reader_label, release_identity
from web.i18n import number, percent, t
from web.views.audit import render_audit_workbench

FROZEN_EVALUATION_PACKAGE = (
    "https://github.com/sidneibarbieri/topVenues/tree/"
    "07674480ff3172f4b195387438ab3af3c9c5655f/evaluation/baseline_validation"
)


PROFILE_REFRESH_GUIDE = (
    "https://github.com/sidneibarbieri/topVenues/blob/main/docs/PROFILE_REFRESH.md"
)


EVALUATION_ROOT = ARTIFACT_ROOT / "evaluation"
AUDIT_SUMMARY = EVALUATION_ROOT / "security-20-v3" / "manual_abstract_audit_summary.json"
AUDIT_TRANSFER = EVALUATION_ROOT / "security-20-v5" / "audit_transfer.json"
AUDIT_ADDITIONS_SUMMARY = (
    EVALUATION_ROOT / "security-20-v5" / "manual_abstract_audit_additions_summary.json"
)


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _render_release() -> None:
    release = release_identity(load_collector().config.profile_id or "")
    st.subheader(t("Current release: {release}", release=reader_label(release)))
    st.caption(
        t(
            "Snapshot identifier for citation and audit: `{snapshot}`",
            snapshot=release.auditor_label,
        )
    )
    st.markdown(
        t(
            "This interface verifies the manifest, exact-resource identity policy, coverage, "
            "search, exports, and platform reproduction for the selected snapshot. Abstract "
            "quality was evaluated separately with a deterministic, venue-stratified manual "
            "audit."
        )
    )


def _render_audit_result(audit_summary: dict) -> None:
    st.subheader(t("Manual abstract audit"))
    metric_columns = st.columns(4)
    metric_columns[0].metric(t("Human-reviewed records"), audit_summary["labelled"])
    metric_columns[1].metric(t("Usable abstracts"), audit_summary["usable"])
    metric_columns[2].metric(t("Usable rate"), percent(audit_summary["usable_rate"]))
    interval_low, interval_high = audit_summary["wilson_95_ci"]
    metric_columns[3].metric(
        t("95% Wilson interval"),
        f"{number(interval_low * 100, 1)}–{percent(interval_high)}",
    )
    st.markdown(
        t(
            "All 200 final decisions were recorded as **human-only** by Sidnei Barbieri. A record "
            "was counted as usable only when its abstract was complete, uncontaminated, and "
            "matched the sampled paper. The append-only decision log retains superseded "
            "provenance events."
        )
    )


def _render_audit_transfer(audit_transfer: dict, additions_summary: dict) -> None:
    additions_low, additions_high = additions_summary["wilson_95_ci"]
    st.info(
        t(
            "The audit was executed on the v3 snapshot and holds for the {retained} records "
            "this release keeps unchanged in every field. The {added} records it adds were "
            "audited separately, also human-only: {usable} of {labelled} usable ({rate}; 95% "
            "Wilson interval {low}–{high}). The one failure, an abstract whose collection had "
            "failed, is now filled from the publisher record.",
            retained=number(audit_transfer["retained_records"]),
            added=number(audit_transfer["added_records"]),
            usable=additions_summary["usable"],
            labelled=additions_summary["labelled"],
            rate=percent(additions_summary["usable_rate"]),
            low=percent(additions_low),
            high=percent(additions_high),
        )
    )


def _render_audit_criteria(criteria: dict) -> None:
    criterion_field, yes_field = t("Criterion"), t("Yes")
    st.dataframe(
        pd.DataFrame(
            [
                {criterion_field: t("Complete"), yes_field: criteria["complete_yes"]},
                {
                    criterion_field: t("Uncontaminated"),
                    yes_field: criteria["uncontaminated_yes"],
                },
                {
                    criterion_field: t("Matches sampled paper"),
                    yes_field: criteria["matches_paper_yes"],
                },
            ]
        ),
        hide_index=True,
        width="stretch",
    )
    st.caption(
        t(
            "Primary evidence: evaluation/security-20-v3/manual_abstract_audit.csv and "
            "manual_abstract_audit_decisions.jsonl. Transfer verification: "
            "evaluation/security-20-v5/audit_transfer.json. Additions audit: "
            "evaluation/security-20-v5/manual_abstract_audit_additions.csv."
        )
    )


def _render_companion_study() -> None:
    st.subheader(t("Companion full-paper evaluation"))
    st.markdown(
        t(
            "The published full-paper protocol is bound to a different frozen 9,925-record "
            "snapshot (SHA-256 `0f4dbaa9…ef64cd`): a venue-stratified 200-record live comparison "
            "and a 200-record manual publisher-source audit. Its data, instrument, labels, and "
            "offline summarizer are available in the [frozen evaluation package]({package}).",
            package=FROZEN_EVALUATION_PACKAGE,
        )
    )
    st.warning(
        t(
            "The companion paper's baseline-comparison results remain bound to its 9,925-record "
            "snapshot. They are not transferred to this release."
        )
    )


def _render_identity_policy() -> None:
    st.subheader(t("Identity policy"))
    st.markdown(
        t(
            "This release applies exact-resource deduplication, enforces the declared 2019–2026 "
            "window, and merges DOI aliases confirmed by Crossref. Same-metadata pairs stay "
            "distinct where the publisher resources are distinct. Ten titles truncated at inline "
            "markup were repaired against their DBLP records. Every decision is disclosed in the "
            "adjudication and repair logs shipped with the release."
        )
    )


def page_evidence() -> None:
    """Keep released-profile claims separate from companion-study evidence."""
    render_header(
        t("Evidence and claim boundaries"),
        t("What this snapshot verifies, and what requires a separate empirical protocol."),
    )
    _render_release()

    audit_summary = _read_json(AUDIT_SUMMARY)
    audit_transfer = _read_json(AUDIT_TRANSFER)
    _render_audit_result(audit_summary)
    if audit_transfer["transfer_valid"]:
        _render_audit_transfer(audit_transfer, _read_json(AUDIT_ADDITIONS_SUMMARY))
    with st.expander(t("Inspect audit criteria and provenance")):
        _render_audit_criteria(audit_summary["criteria"])

    _render_companion_study()
    with st.expander(t("Repeat or extend the manual audit")):
        render_audit_workbench()
    _render_identity_policy()
