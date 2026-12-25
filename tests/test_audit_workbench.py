"""Saving a decision in the audit workbench must record exactly what was chosen."""

import json

import pandas as pd
import pytest

pytest.importorskip("streamlit")

from streamlit.testing.v1 import AppTest

from web.views import audit

SAMPLE_SIZE = 20


def _workbench():
    from web.views.audit import render_audit_workbench

    render_audit_workbench()


@pytest.fixture
def workbench(tmp_path, monkeypatch):
    monkeypatch.setattr(audit, "ARTIFACT_ROOT", tmp_path)
    app = AppTest.from_function(_workbench, default_timeout=120).run()
    app.number_input[0].set_value(SAMPLE_SIZE).run()
    assert not app.exception
    return app


def _save(app):
    next(button for button in app.button if "Save decision" in button.label).click()
    return app.run()


def _answer(app, *answers):
    for radio, answer in zip(app.radio, answers, strict=True):
        radio.set_value(answer)


def test_a_saved_decision_reaches_both_files_and_opens_the_next_record(workbench, tmp_path):
    _answer(workbench, "Yes", "No", "Yes")
    workbench.text_input[0].set_value("Reviewer One")
    app = _save(workbench)

    assert not app.exception
    assert app.session_state["audit_position"] == 1
    folder = tmp_path / "output" / "manual_audit"
    (progress_path,) = folder.glob("*-progress.csv")
    first, second = pd.read_csv(progress_path, keep_default_na=False).iloc[:2].to_dict("records")
    assert [first[f"label_{name}"] for name in ("complete", "uncontaminated", "matches_paper")] == [
        "yes",
        "no",
        "yes",
    ]
    assert (first["reviewer"], first["decision_mode"]) == ("Reviewer One", "human_only")
    assert second["reviewer"] == ""
    (log_path,) = folder.glob("*-decisions.jsonl")
    (event,) = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    assert "Reviewer One" in json.dumps(event)


def test_an_incomplete_decision_is_refused_and_nothing_is_written(workbench, tmp_path):
    _answer(workbench, "Yes", "Unlabelled", "Yes")
    app = _save(workbench)

    assert len(app.error) == 1
    assert app.session_state["audit_position"] == 0
    assert not list(tmp_path.rglob("*-decisions.jsonl"))


def test_provenance_is_not_inherited_by_the_next_record(workbench):
    workbench.selectbox[0].set_value("Human-supervised, Codex-assisted")
    _answer(workbench, "Yes", "Yes", "Yes")
    app = _save(workbench)

    assert app.session_state["audit_position"] == 1
    assert app.selectbox[0].value == "Human only"
