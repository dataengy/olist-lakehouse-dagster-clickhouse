"""Change data capture: the Debezium connector in Kafka Connect and the objects it needs in both databases.

    python -m olist_dagster.cdc setup   # start the stream, or repair and continue an existing one
    python -m olist_dagster.cdc reset   # remove connector, slot, publication and ClickHouse objects
"""

import argparse
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable

from olist_core import Table
from olist_dagster import ch, pg
from olist_dagster.settings import CONFIG, TABLES, env

CDC = CONFIG["cdc"]
DEBEZIUM = CDC["connector_config"]
CONNECTOR = f"/connectors/{CDC['connector_name']}"


def keyed_tables() -> list[Table]:
    """Contract tables with a primary key: without one an update or a delete cannot be matched to a row."""
    return [t for t in TABLES.values() if t.primary_key]


def topic(table: Table) -> str:
    """Topic Debezium writes the table's changes to."""
    return f"{DEBEZIUM['topic.prefix']}.{CONFIG['postgres']['schema']}.{table.name}"


def connector_config(tables: list[Table]) -> dict[str, str]:
    schema = CONFIG["postgres"]["schema"]
    return {
        **DEBEZIUM,
        "schema.include.list": schema,
        "table.include.list": ",".join(f"{schema}.{t.name}" for t in tables),
    }


def _api(method: str, path: str, body: dict | None = None) -> dict | None:
    """Call the Kafka Connect REST API; None for 404 and for an empty answer. Any other failure is a RuntimeError."""
    url = f"http://{env('CONNECT_HOST')}:{env('CONNECT_PORT')}{path}"
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    deadline = time.monotonic() + CDC["ready_timeout_s"]
    while True:
        try:
            with urllib.request.urlopen(request, timeout=CDC["ready_timeout_s"]) as response:
                return json.loads(response.read() or "null")
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            # 409: the workers are rebalancing, which every connector change causes
            if error.code != 409 or time.monotonic() > deadline:
                raise RuntimeError(f"Kafka Connect: {method} {path}: {error.code} {error.read().decode()}") from error
        except OSError as error:
            raise RuntimeError(f"Kafka Connect does not answer: {method} {url}: {error}") from error
        time.sleep(CDC["poll_interval_s"])


def _wait(check: Callable[[], bool], goal: str) -> None:
    deadline = time.monotonic() + CDC["ready_timeout_s"]
    while not check():
        if time.monotonic() > deadline:
            raise TimeoutError(f"not reached in {CDC['ready_timeout_s']} s (cdc.ready_timeout_s): {goal}")
        time.sleep(CDC["poll_interval_s"])


def _in_state(state: str, tasks: int) -> bool:
    """Whether the connector and all its tasks are in `state`; a failed one raises with its trace."""
    status = _api("GET", f"{CONNECTOR}/status")
    if not status:
        return False  # just created: the status comes a moment later
    parts = [status["connector"], *status["tasks"]]
    failed = [p.get("trace", "no trace") for p in parts if p["state"] == "FAILED"]
    if failed:
        raise RuntimeError(f"connector {CDC['connector_name']} failed: " + "\n".join(failed))
    return len(status["tasks"]) == tasks and all(p["state"] == state for p in parts)


def register_connector(tables: list[Table]) -> str:
    """Create or update the connector and wait until it and its task run."""
    _api("PUT", f"{CONNECTOR}/config", connector_config(tables))
    _api("PUT", f"{CONNECTOR}/resume")
    # an unchanged config does not restart a task that failed earlier
    _api("POST", f"{CONNECTOR}/restart?includeTasks=true&onlyFailed=true")
    time.sleep(CDC["poll_interval_s"])  # until then the status can still be the one from before the restart
    _wait(lambda: _in_state("RUNNING", tasks=1), "connector and task are RUNNING")
    return "RUNNING"


def _forget_offsets(tables: list[Table]) -> None:
    """Remove offsets that an earlier connector of this name left in Redpanda: with them Debezium skips the snapshot.

    Connect gives access to offsets only through an existing, stopped connector, so it is created in that state.
    """
    body = {"name": CDC["connector_name"], "config": connector_config(tables), "initial_state": "STOPPED"}
    _api("POST", "/connectors", body)
    _wait(lambda: _in_state("STOPPED", tasks=0), "connector is STOPPED")
    if (_api("GET", f"{CONNECTOR}/offsets") or {}).get("offsets"):
        _api("DELETE", f"{CONNECTOR}/offsets")


def _can_continue() -> bool:
    """Whether connector and slot are both there. With one of them gone, changes were missed for good."""
    if not _api("GET", CONNECTOR):
        return False
    with pg.connect() as conn:
        # lost: the slot fell behind max_slot_wal_keep_size and Postgres removed the log it needs
        return bool(
            conn.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s AND wal_status <> 'lost'",
                [DEBEZIUM["slot.name"]],
            ).fetchone()
        )


def setup() -> dict:
    """Start the stream for all tables with a key; safe to repeat.

    A stream that cannot continue is removed and starts over with a snapshot: its ClickHouse tables could hold rows
    that were deleted in Postgres meanwhile. The connector goes first and ClickHouse waits for the topics: Connect then
    creates them with its own settings, and no event is lost, since a new consumer group reads from the beginning.
    """
    tables = keyed_tables()
    fresh = not _can_continue()
    if fresh:
        reset()
        _forget_offsets(tables)
    state = register_connector(tables)
    topics = {topic(t) for t in tables}

    def topics_exist() -> bool:
        used = _api("GET", f"{CONNECTOR}/topics") or {}
        return _in_state("RUNNING", tasks=1) and topics <= set(used.get(CDC["connector_name"], {}).get("topics", []))

    _wait(topics_exist, "every table has a topic (an empty Postgres table gets none: load the data first)")
    ch.create_cdc_objects(tables)
    return {"connector": state, "tables": [t.name for t in tables], "new_snapshot": fresh}


def reset() -> None:
    """Remove everything the stream created in both databases, and the connector; safe to repeat.

    Topics and Connect's own state are in the Redpanda volume, which `just cdc-reset` removes.
    """
    slot, publication = DEBEZIUM["slot.name"], DEBEZIUM["publication.name"]
    try:
        found = _api("GET", CONNECTOR)
        _api("DELETE", CONNECTOR)
        print(f"Коннектор {CDC['connector_name']}: {'удалён' if found else 'не найден'}")
    except RuntimeError as error:
        # The slot must go even so: it is what fills the disk of Postgres.
        print(
            f"Коннектор {CDC['connector_name']} не удалён: {error}\n"
            "  Его настройки остались в томе Redpanda: удалите том (`just cdc-reset`) до запуска Kafka Connect,"
            " иначе коннектор снова создаст слот."
        )
    with pg.connect() as conn:
        conn.autocommit = True  # no open transaction while waiting
        _wait(
            lambda: not conn.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s AND active", [slot]
            ).fetchone(),
            f"replication slot {slot} is free; a Kafka Connect worker still reads it, stop the worker and reset again",
        )
        dropped = conn.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", [slot]
        ).rowcount
        print(f"Слот репликации {slot}: {'удалён' if dropped else 'не найден'}")
        found = conn.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", [publication]).fetchone()
        conn.execute(f"DROP PUBLICATION IF EXISTS {pg.q(publication)}")
        print(f"Публикация {publication}: {'удалена' if found else 'не найдена'}")
    tables = keyed_tables()
    ch.drop_cdc_objects(tables)
    print(f"Объекты CDC в ClickHouse удалены, таблиц: {len(tables)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CDC Postgres → ClickHouse")
    parser.add_argument("command", choices=["setup", "reset"], help="setup — запустить поток, reset — удалить всё")
    if parser.parse_args().command == "setup":
        print(json.dumps(setup(), ensure_ascii=False))
    else:
        reset()
