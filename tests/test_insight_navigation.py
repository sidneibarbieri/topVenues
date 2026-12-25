"""A button on the Insights page must land on the search it promises.

Its arguments are only used when a reader clicks, so rendering the page never
checks them.
"""

import pytest

pytest.importorskip("streamlit")

from streamlit.testing.v1 import AppTest

from web.options import SEARCH_PAGE


@pytest.mark.parametrize(
    ("button", "author"),
    [
        ("open_author_records", "radar_author"),
        ("open_emerging_author_records", "emerging_author"),
    ],
)
def test_opening_an_author_searches_for_that_author(button, author):
    app = AppTest.from_file("web/app.py", default_timeout=300)
    app.session_state["page"] = "Insights"
    app.run()
    chosen = app.session_state[author]
    app.button(key=button).click().run()

    assert not app.exception
    assert app.session_state["page"] == SEARCH_PAGE
    assert app.session_state["search_author"] == chosen
