"""Research intelligence page."""

from web.components import render_header
from web.corpus import ARTIFACT_ROOT, load_collector
from web.i18n import t
from web.surfaces import render_surfaces
from web.theme import active_theme


def page_surfaces() -> None:
    render_header(
        t("Research intelligence"),
        t("Compare research with exploitation records, then build a reading list."),
    )
    render_surfaces(load_collector(), ARTIFACT_ROOT, active_theme().chart)
