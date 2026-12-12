import httpx
from sqlalchemy import create_engine, text

from app.core.base_connector import BaseConnector
from app.core.state_manager import StateManager
from app.db.loader import Loader


class DummyHttp:
    def __init__(self) -> None:
        self.closed = False

    def request(self, *args, **kwargs):  # pragma: no cover - not used by fake connector
        raise AssertionError("FakeConnector builds responses directly")

    def close(self) -> None:
        self.closed = True


class FakeConnector(BaseConnector):
    source_name = "fake"
    streams = ("items",)

    def __init__(self, http, state_manager, loader, pages):
        self.pages = pages
        super().__init__(http, state_manager, loader)

    def authenticate(self):
        return {}

    def fetch_page(self, stream, cursor, page_token):
        page = self.pages[page_token]
        return httpx.Response(200, json=page)

    def get_records(self, stream, response):
        return response.json()["records"]

    def extract_next_page_token(self, stream, response):
        return response.json()["next"]

    def get_primary_key(self, stream):
        return "id"

    def get_record_cursor_value(self, stream, record):
        return record.get("updated_at")


def _build():
    engine = create_engine("sqlite://")
    state = StateManager(engine)
    state.init_schema()
    loader = Loader(engine, batch_size=100)
    pages = {
        None: {
            "records": [
                {"id": 1, "updated_at": "2026-01-01T00:00:01Z"},
                {"id": 2, "updated_at": "2026-01-01T00:00:02Z"},
            ],
            "next": "page-2",
        },
        "page-2": {
            "records": [{"id": 3, "updated_at": "2026-01-01T00:00:03Z"}],
            "next": None,
        },
    }
    return engine, FakeConnector(DummyHttp(), state, loader, pages)


def test_run_sync_paginates_loads_and_saves_cursor():
    engine, connector = _build()

    result = connector.run_sync("items")

    assert result.status == "success"
    assert result.pages == 2
    assert result.records_fetched == 3
    assert result.rows_loaded == 3
    assert result.cursor_after == "2026-01-01T00:00:03Z"

    state = connector.state.get_state("fake", "items")
    assert state["status"] == "success"
    assert state["last_cursor"] == "2026-01-01T00:00:03Z"

    with engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM fake_items")).scalar_one()
    assert count == 3


def test_run_sync_is_idempotent_on_rerun():
    engine, connector = _build()

    connector.run_sync("items")
    connector.run_sync("items")

    with engine.connect() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM fake_items")).scalar_one()
    assert count == 3


def test_run_sync_rejects_unknown_stream():
    _, connector = _build()

    try:
        connector.run_sync("nope")
    except ValueError as exc:
        assert "does not support stream" in str(exc)
    else:  # pragma: no cover - defensive
        raise AssertionError("expected ValueError")
