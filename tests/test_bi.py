"""Metabase: the dashboard file fits the grid, and provisioning is repeatable. The API is a small fake."""

import io
import itertools
import json
import urllib.error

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
    state = {"user": False, "database": {}, "card": {}, "dashboard": {}, "collection": {}, "layout": [], "rows": 1}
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
        if path == "/api/collection" and method == "GET":
            return [{"id": "root", "name": "Our analytics"}, *({"id": i, "name": n} for n, i in state["collection"].items())]
        if path.endswith("/items?models=card&models=dashboard"):
            assert path.split("/")[3] == str(state["collection"][CONFIG["metabase"]["collection_name"]])
            return {"data": [{"model": m, "name": n, "id": i} for m in ("card", "dashboard") for n, i in state[m].items()]}
        if path.endswith("/query"):
            return {"status": "completed", "row_count": state["rows"]}
        if path.endswith("/public_link"):
            return {"uuid": "u"}
        if kind in ("card", "dashboard"):
            assert body["collection_id"] in state["collection"].values()  # never in the shared root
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


def test_error_does_not_repeat_the_passwords(monkeypatch):
    monkeypatch.setenv("METABASE_HOST", "localhost")
    monkeypatch.setenv("METABASE_PORT", "1")
    monkeypatch.setenv("METABASE_ADMIN_PASSWORD", 'pä"ss')
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "click-1")

    def urlopen(request, timeout):
        answer = json.dumps({"value": 'pä"ss'}) + json.dumps({"value": 'pä"ss', "x": "click-1"}, ensure_ascii=False)
        raise urllib.error.HTTPError(request.full_url, 400, "", {}, io.BytesIO(answer.encode()))

    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    with pytest.raises(RuntimeError, match="400") as caught:
        bi._api("POST", "/api/setup", {})
    assert str(caught.value).count("***") == 3 and "ss" not in str(caught.value).split("400")[1]
