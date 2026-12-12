from app.core.normalizer import flatten, normalize_record, sanitize_identifier


def test_flatten_nested_dicts():
    record = {
        "id": 1,
        "user": {"name": "Ada", "address": {"city": "London"}},
    }
    assert flatten(record) == {
        "id": 1,
        "user_name": "Ada",
        "user_address_city": "London",
    }


def test_scalar_lists_are_preserved():
    flat = flatten({"id": 1, "tags": ["a", "b"]})
    assert flat["tags"] == ["a", "b"]


def test_child_arrays_become_relational_tables():
    record = {
        "id": 42,
        "title": "Bug",
        "labels": [
            {"id": 1, "name": "bug", "color": "f00"},
            {"id": 2, "name": "p1", "color": "0f0"},
        ],
        "assignees": [{"id": 9, "login": "octo"}],
        "user": {"id": 7, "login": "ada"},
    }

    normalized = normalize_record(record, "github_issues")

    assert normalized.parent["user_login"] == "ada"
    assert "labels" not in normalized.parent
    assert set(normalized.children) == {
        "github_issues_labels",
        "github_issues_assignees",
    }
    labels = normalized.children["github_issues_labels"]
    assert labels[0]["name"] == "bug"
    assert labels[1]["id"] == 2


def test_nested_child_array_uses_path_in_table_name():
    record = {"id": 1, "invoice": {"line_items": [{"id": 10, "amount": 100}]}}

    normalized = normalize_record(record, "stripe_invoices")

    assert list(normalized.children) == ["stripe_invoices_invoice_line_items"]
    assert normalized.children["stripe_invoices_invoice_line_items"][0]["amount"] == 100


def test_sanitize_identifier():
    assert sanitize_identifier("created[gte]") == "created_gte"
    assert sanitize_identifier("1st value") == "_1st_value"
