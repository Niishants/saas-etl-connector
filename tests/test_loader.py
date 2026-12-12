from sqlalchemy import create_engine, text

from app.core.normalizer import normalize_record
from app.db.loader import Loader


def _engine_and_loader():
    engine = create_engine("sqlite://")
    return engine, Loader(engine, batch_size=100)


def _rows(engine, table: str) -> list[dict]:
    with engine.connect() as conn:
        return [
            dict(row._mapping)
            for row in conn.execute(text(f"SELECT * FROM {table}")).fetchall()
        ]


def test_load_batch_creates_parent_and_child_tables():
    engine, loader = _engine_and_loader()
    record = {
        "id": 1,
        "updated_at": "2026-01-01T00:00:00Z",
        "title": "Bug",
        "labels": [{"id": 10, "name": "bug"}, {"id": 11, "name": "p1"}],
        "user": {"login": "ada"},
    }
    normalized = [normalize_record(record, "github_issues")]

    loaded = loader.load_batch("github_issues", normalized, "id")

    assert loaded == 3
    parents = _rows(engine, "github_issues")
    assert len(parents) == 1
    assert parents[0]["user_login"] == "ada"

    labels = _rows(engine, "github_issues_labels")
    assert len(labels) == 2
    assert {row["github_issues_id"] for row in labels} == {1}


def test_load_batch_is_idempotent_on_rerun():
    engine, loader = _engine_and_loader()
    record = {
        "id": 1,
        "title": "Bug",
        "labels": [{"id": 10, "name": "bug"}],
    }
    normalized = [normalize_record(record, "github_issues")]

    loader.load_batch("github_issues", normalized, "id")
    loader.load_batch("github_issues", normalized, "id")

    assert len(_rows(engine, "github_issues")) == 1
    assert len(_rows(engine, "github_issues_labels")) == 1


def test_load_batch_updates_changed_columns():
    engine, loader = _engine_and_loader()
    first = [normalize_record({"id": 1, "title": "Bug"}, "github_issues")]
    second = [normalize_record({"id": 1, "title": "Bug fixed"}, "github_issues")]

    loader.load_batch("github_issues", first, "id")
    loader.load_batch("github_issues", second, "id")

    parents = _rows(engine, "github_issues")
    assert len(parents) == 1
    assert parents[0]["title"] == "Bug fixed"


def test_new_columns_are_added_on_later_batches():
    engine, loader = _engine_and_loader()
    first = [normalize_record({"id": 1, "title": "Bug"}, "github_issues")]
    second = [
        normalize_record({"id": 1, "title": "Bug", "state": "open"}, "github_issues")
    ]

    loader.load_batch("github_issues", first, "id")
    loader.load_batch("github_issues", second, "id")

    parents = _rows(engine, "github_issues")
    assert parents[0]["state"] == "open"


def test_long_strings_are_widened_not_truncated():
    engine, loader = _engine_and_loader()
    first = [normalize_record({"id": 1, "message": "short"}, "github_commits")]
    long_message = "x" * 1000
    second = [
        normalize_record({"id": 1, "message": long_message}, "github_commits")
    ]

    loader.load_batch("github_commits", first, "id")
    loader.load_batch("github_commits", second, "id")

    rows = _rows(engine, "github_commits")
    assert rows[0]["message"] == long_message


def test_child_rows_without_id_are_preserved():
    engine, loader = _engine_and_loader()
    record = {
        "sha": "abc",
        "parents": [{"sha": "parent-1"}, {"sha": "parent-2"}],
    }
    normalized = [normalize_record(record, "github_commits")]

    loader.load_batch("github_commits", normalized, "sha")
    loader.load_batch("github_commits", normalized, "sha")

    parents = _rows(engine, "github_commits_parents")
    assert len(parents) == 2
    assert {row["sha"] for row in parents} == {"parent-1", "parent-2"}
    assert {row["_etl_row_index"] for row in parents} == {0, 1}

