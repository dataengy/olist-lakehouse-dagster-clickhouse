"""Metabase through its REST API: first setup, the ClickHouse connection and the dashboard of config/dashboard.yaml.

    python -m olist_dagster.bi   # bring Metabase up to date and open the dashboard in the browser
"""

import json
import sys
import urllib.error
import urllib.request
import webbrowser

import yaml

from olist_dagster.settings import CONFIG, ROOT, env

BI = CONFIG["metabase"]


def _url(path: str) -> str:
    return f"http://{env('METABASE_HOST')}:{env('METABASE_PORT')}{path}"


def _api(method: str, path: str, body: dict | None = None, session: str = "") -> dict:
    """Call the API; a failure is a RuntimeError with Metabase's answer, without the passwords it may repeat."""
    headers = {"Content-Type": "application/json", "X-Metabase-Session": session}
    data = None if body is None else json.dumps(body, default=str).encode()
    request = urllib.request.Request(_url(path), data, headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=BI["timeout_s"]) as response:
            return json.loads(response.read() or "null")
    except urllib.error.HTTPError as error:
        answer = error.read().decode()
        for key in ("METABASE_ADMIN_PASSWORD", "CLICKHOUSE_PASSWORD"):
            for secret in (env(key), json.dumps(env(key))[1:-1], json.dumps(env(key), ensure_ascii=False)[1:-1]):
                answer = answer.replace(secret, "***")
        raise RuntimeError(f"Metabase: {method} {path}: {error.code} {answer}") from error
    except OSError as error:
        raise RuntimeError(f"Metabase не отвечает: {method} {_url(path)}: {error}") from error


def _login() -> str:
    """Session id; the first call creates the administrator from .env."""
    email, password = env("METABASE_ADMIN_EMAIL"), env("METABASE_ADMIN_PASSWORD")
    properties = _api("GET", "/api/session/properties")
    if not properties["has-user-setup"]:
        user = {"email": email, "password": password, "first_name": "Olist", "last_name": "Admin"}
        prefs = {"site_name": BI["site_name"], "site_locale": BI["site_locale"]}
        return _api("POST", "/api/setup", {"token": properties["setup-token"], "user": user, "prefs": prefs})["id"]
    try:
        return _api("POST", "/api/session", {"username": email, "password": password})["id"]
    except RuntimeError as error:
        raise RuntimeError(
            f"{error}\nПароль в METABASE_ADMIN_PASSWORD (.env) должен быть тем, с которым Metabase запускался впервые."
        ) from error


def card_payload(card: dict, database_id: int, collection_id: int) -> dict:
    """A card of dashboard.yaml as Metabase takes it. `x` and `y` name the columns of its SQL."""
    settings: dict = {"column_settings": {json.dumps(["name", card["y"]]): card.get("format", {})}} if "y" in card else {}
    if "x" in card:
        settings |= {"graph.dimensions": [card["x"]], "graph.metrics": [card["y"]]}
        settings["graph.show_values"] = card["display"] == "row"  # over the months the numbers cover the bars
    return {
        "name": card["name"],
        "description": card.get("description"),
        "display": card["display"],
        "collection_id": collection_id,
        "dataset_query": {"type": "native", "database": database_id, "native": {"query": card["sql"]}},
        "visualization_settings": settings,
    }


def provision() -> dict:
    """Create or update everything by name, run every card, and return the links; safe to repeat.

    Only in the collection of this project: cards of the same name elsewhere in Metabase stay as they are.
    """
    spec = yaml.safe_load((ROOT / BI["dashboard_file"]).read_text(encoding="utf-8"))
    session = _login()

    def call(method: str, path: str, body: dict | None = None) -> dict:
        return _api(method, path, body, session)

    def upsert(path: str, id_: int | None, body: dict) -> int:
        return (call("PUT", f"{path}/{id_}", body) if id_ else call("POST", path, body))["id"]

    databases = {d["name"]: d["id"] for d in call("GET", "/api/database")["data"]}
    connection = {
        "host": env("CLICKHOUSE_INTERNAL_HOST"),
        "port": int(env("CLICKHOUSE_INTERNAL_HTTP_PORT")),
        "user": env("CLICKHOUSE_USER"),
        "password": env("CLICKHOUSE_PASSWORD"),
        "dbname": env("CLICKHOUSE_DATABASE"),
    }
    database_id = upsert(
        "/api/database",
        databases.get(BI["database_name"]),
        {"engine": "clickhouse", "name": BI["database_name"], "details": connection},
    )

    collections = {c["name"]: c["id"] for c in call("GET", "/api/collection")}
    name = BI["collection_name"]
    collection_id = collections.get(name) or call("POST", "/api/collection", {"name": name})["id"]
    items = call("GET", f"/api/collection/{collection_id}/items?models=card&models=dashboard")["data"]
    existing = {(i["model"], i["name"]): i["id"] for i in items}
    dashcards = []
    for number, card in enumerate(spec["cards"], start=1):
        card_id = upsert("/api/card", existing.get(("card", card["name"])), card_payload(card, database_id, collection_id))
        result = call("POST", f"/api/card/{card_id}/query", {})
        if result["status"] != "completed" or not result["row_count"]:
            raise RuntimeError(f"Metabase: карточка «{card['name']}» без данных: {result.get('error') or 'ни одной строки'}")
        row, col, width, height = card["place"]
        # a negative id is a new place on the dashboard; the places of the earlier run are not in the list and go
        dashcards.append(
            {"id": -number, "card_id": card_id, "row": row, "col": col, "size_x": width, "size_y": height}
        )
    dashboard = {"name": spec["name"], "description": spec["description"], "collection_id": collection_id}
    dashboard_id = existing.get(("dashboard", spec["name"])) or call("POST", "/api/dashboard", dashboard)["id"]
    call("PUT", f"/api/dashboard/{dashboard_id}", {**dashboard, "dashcards": dashcards})
    public = call("POST", f"/api/dashboard/{dashboard_id}/public_link")["uuid"]
    return {
        "dashboard": _url(f"/public/dashboard/{public}"),  # opens without a login
        "metabase": _url(f"/dashboard/{dashboard_id}"),
        "cards": len(dashcards),
    }


def show(links: dict) -> None:
    print(f"Дашборд: {links['dashboard']}")
    print(f"Он же в Metabase (вход: {env('METABASE_ADMIN_EMAIL')}, пароль в .env): {links['metabase']}")
    if not webbrowser.open(links["dashboard"]):
        print("Браузер не открылся: перейдите по ссылке сами")


if __name__ == "__main__":
    try:
        show(provision())
    except (RuntimeError, ValueError) as error:
        sys.exit(str(error))
