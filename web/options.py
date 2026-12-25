"""Choices the selectors offer and what each one means to the corpus queries."""

from web.i18n import marked

# Option values stay in English, so session state, links between pages and
# filters never depend on the reader's language; widgets translate them on screen.
SEARCH_PAGE = marked("Search")


ALL_VENUES = marked("All venues")


ALL_YEARS = marked("All years")


ALL_AREAS = marked("All areas")


AREA_OPTIONS = (
    ALL_AREAS,
    marked("security"),
    marked("ai"),
    marked("networks"),
    marked("mobile"),
    marked("systems"),
    marked("cross-area"),
)


ANY_POSITION = marked("Any position")


SEARCH_POSITIONS = {
    ANY_POSITION: "any",
    marked("First author"): "first",
    marked("Last author"): "last",
}


RADAR_POSITIONS = {
    marked("Any author"): "any",
    marked("First author"): "first",
    marked("Last author"): "last",
}


RANKING_METRICS = {
    marked("Paper count"): "paper_count",
    marked("Tier-weighted visibility"): "tier_weighted",
    marked("Top-4 concentration"): "top4_concentration",
}


ANY_ABSTRACT = marked("Any")


ABSTRACT_SCOPES = {
    ANY_ABSTRACT: lambda paper: True,
    marked("Has abstract"): lambda paper: bool(paper.abstract),
    marked("Missing abstract"): lambda paper: not paper.abstract,
    marked("Short (≤ 150 words)"): lambda paper: 0 < paper.abstract_words <= 150,
    marked("Medium (151–300 words)"): lambda paper: 151 <= paper.abstract_words <= 300,
    marked("Long (> 300 words)"): lambda paper: paper.abstract_words > 300,
}


# Relevance keeps the ranked order, or the newest-first order search returns.
RELEVANCE = marked("Relevance")


SORT_ORDERS = {
    RELEVANCE: None,
    marked("Year (newest first)"): lambda paper: (-(paper.year or 0), paper.title or ""),
    marked("Year (oldest first)"): lambda paper: (paper.year or 0, paper.title or ""),
    marked("Title (A–Z)"): lambda paper: (paper.title or "").lower(),
    marked("Venue"): lambda paper: (paper.event or "", -(paper.year or 0)),
}
