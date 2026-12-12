from app.connectors.github import parse_link_header
from app.connectors.stripe import next_page_token


def test_parse_link_header_returns_next_url():
    header = (
        '<https://api.github.com/repos/o/r/issues?page=2>; rel="next", '
        '<https://api.github.com/repos/o/r/issues?page=5>; rel="last"'
    )
    assert (
        parse_link_header(header)
        == "https://api.github.com/repos/o/r/issues?page=2"
    )


def test_parse_link_header_without_next():
    assert parse_link_header(None) is None
    assert parse_link_header('<https://x?page=5>; rel="last"') is None


def test_stripe_next_page_token_uses_last_object_id():
    payload = {"data": [{"id": "ch_1"}, {"id": "ch_2"}], "has_more": True}
    assert next_page_token(payload) == "ch_2"


def test_stripe_next_page_token_stops_when_no_more():
    assert next_page_token({"data": [{"id": "ch_2"}], "has_more": False}) is None
    assert next_page_token({"data": [], "has_more": True}) is None
