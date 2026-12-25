"""The reader's notes and reading status, kept in the session."""

import streamlit as st

from src.annotations import (
    PaperAnnotation,
    dump_annotation_bundle,
    load_annotation_bundle,
    merge_bundle,
    normalize_tags,
)
from web.i18n import marked, t

ANNOTATION_IMPORT_KEY = "annotation_import_applied"


READING_STATUSES = (
    marked("unread"),
    marked("reading"),
    marked("read"),
    marked("excluded"),
)


def _annotations() -> dict[str, PaperAnnotation]:
    """Return the current session's validated, corpus-independent annotations."""
    stored = st.session_state.setdefault("paper_annotations", {})
    return {
        paper_id: annotation
        if isinstance(annotation, PaperAnnotation)
        else PaperAnnotation.model_validate(annotation)
        for paper_id, annotation in stored.items()
    }


def _editor_key(field: str, paper_id: str) -> str:
    return f"annotation_{field}_{paper_id}"


def _seed_editor(annotation: PaperAnnotation, *, overwrite: bool) -> None:
    """Put a note into the editor widgets through session state.

    A keyed Streamlit widget ignores its ``value`` argument after the first
    render, so session state is the only way an imported note reaches the screen.
    """
    values = {
        "status": annotation.status,
        "tags": ", ".join(annotation.tags),
        "notes": annotation.notes,
    }
    for field, value in values.items():
        key = _editor_key(field, annotation.paper_id)
        if overwrite or key not in st.session_state:
            st.session_state[key] = value


def _apply_annotation_import(uploaded) -> None:
    """Merge an uploaded bundle once.

    The uploader keeps its file across reruns, so without the file id guard the
    same import would run again on every interaction and overwrite notes saved
    after it.
    """
    if uploaded is None or uploaded.file_id == st.session_state.get(ANNOTATION_IMPORT_KEY):
        return
    bundle = load_annotation_bundle(uploaded.getvalue())
    st.session_state["paper_annotations"] = merge_bundle(_annotations(), bundle)
    st.session_state[ANNOTATION_IMPORT_KEY] = uploaded.file_id
    for annotation in bundle.annotations:
        _seed_editor(annotation, overwrite=True)


def render_annotation_editor(paper_id: str) -> None:
    """Edit a user-owned note without writing to the bibliographic database."""
    st.markdown(f"**{t('Your notes')}**")
    st.caption(t("Notes stay separate from the read-only corpus."))
    _apply_annotation_import(
        st.file_uploader(
            t("Import notes"),
            type="json",
            key="annotation_import",
            help=t("Load a TopVenues annotation JSON file."),
        )
    )
    annotations = _annotations()
    _seed_editor(annotations.get(paper_id, PaperAnnotation(paper_id=paper_id)), overwrite=False)

    status = st.selectbox(
        t("Reading status"),
        READING_STATUSES,
        format_func=t,
        key=_editor_key("status", paper_id),
    )
    tags = st.text_input(
        t("Tags"),
        help=t("Separate tags with commas."),
        key=_editor_key("tags", paper_id),
    )
    notes = st.text_area(t("Notes"), key=_editor_key("notes", paper_id))
    if st.button(t("Save note"), key=f"annotation_save_{paper_id}"):
        annotations[paper_id] = PaperAnnotation(
            paper_id=paper_id,
            status=status,
            tags=normalize_tags(tags),
            notes=notes.strip(),
        )
        st.session_state["paper_annotations"] = annotations
        st.success(t("Note saved in this browser session."))

    st.download_button(
        t("Export notes"),
        dump_annotation_bundle(annotations),
        "topvenues-annotations.json",
        "application/json",
        help=t("Download the parallel annotation dataset for reuse or backup."),
        key=f"annotation_export_{paper_id}",
    )
