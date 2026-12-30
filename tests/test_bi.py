"""Metabase: the dashboard file fits the grid, and provisioning is repeatable. The API is a small fake."""

import itertools
import json

import pytest
import yaml

from olist_dagster import bi
from olist_dagster.settings import CONFIG, ROOT

SPEC = yaml.safe_load((ROOT / CONFIG["metabase"]["dashboard_file"]).read_text(encoding="utf-8"))


def test_cards_fit_the_grid_and_do_not_overlap():
    cells = [
        (row + r, col + c)
        for row, col, width, height in (card["place"] for card in SPEC["cards"])
        for r, c in itertools.product(range(height), range(width))
    ]
    assert len(cells) == len(set(cells))
    assert max(col for _, col in cells) < 24
    assert len({card["name"] for card in SPEC["cards"]}) == len(SPEC["cards"])  # cards are found by name


def test_named_columns_exist_in_the_sql():
    for card in SPEC["cards"]:
        for axis in ("x", "y"):
            assert axis not in card or f'as "{card[axis]}"' in card["sql"], card["name"]


@pytest.fixture
def metabase(monkeypatch):
    """Answers like Metabase and keeps what was created."""
    for key in ("CLICKHOUSE_INTERNAL_HOST", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD", "CLICKHOUSE_DATABASE"):
        monkeypatch.setenv(key, "x")
    env = {"CLICKHOUSE_INTERNAL_HTTP_PORT": "8123", "METABASE_HOST": "localhost", "METABASE_PORT": "1"}
    env |= {"METABASE_ADMIN_EMAIL": "a@example.com", "METABASE_ADMIN_PASSWORD": "pass-1"}
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    state = {"user": False, "database": {}, "card": {}, "dashboard": {}, "layout": [], "rows": 1}
    ids = itertools.count(1)

    def api(method, path, body=None, session=""):
        kind = path.split("/")[2]
        if path == "/api/session/properties":
            return {"has-user-setup": state["user"], "setup-token": "t"}
        if path in ("/api/setup", "/api/session"):
            state["user"] = True
            return {"id": "s"}
        assert session == "s"
        if path == "/api/database" and method == "GET":
            return {"data": [{"id": i, "name": n} for n, i in state["database"].items()]}
        if kind == "collection":
            return {"data": [{"model": m, "name": n, "id": i} for m in ("card", "dashboard") for n, i in state[m].items()]}
        if path.endswith("/query"):
            return {"status": "completed", "row_count": state["rows"]}
        if path.endswith("/public_link"):
            return {"uuid": "u"}
        if method == "POST":
            state[kind][body["name"]] = next(ids)
            return {"id": state[kind][body["name"]]}
        assert int(path.rsplit("/", 1)[1]) == state[kind][body["name"]]
        state["layout"] = body.get("dashcards", state["layout"])
        return {"id": state[kind][body["name"]]}

    monkeypatch.setattr(bi, "_api", api)
    return state


def test_second_run_updates_and_creates_nothing(metabase):
    links = bi.provision()
    created = json.dumps([metabase[k] for k in ("database", "card", "dashboard")])
    assert links["cards"] == len(metabase["card"]) == len(metabase["layout"]) == len(SPEC["cards"])
    assert links["dashboard"].endswith("/public/dashboard/u")
    assert bi.provision() == links
    assert json.dumps([metabase[k] for k in ("database", "card", "dashboard")]) == created


def test_card_without_rows_fails_and_is_named(metabase):
    metabase["rows"] = 0
    with pytest.raises(RuntimeError, match=SPEC["cards"][0]["name"]):
        bi.provision()
