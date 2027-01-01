"""Change data capture: the Debezium connector in Kafka Connect and the objects it needs in both databases.

    python -m olist_dagster.cdc setup   # start the stream, or repair and continue an existing one
    python -m olist_dagster.cdc reset   # remove slot, publication and ClickHouse objects; see `just cdc-reset`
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
# Slot names are common to the whole server: one of another database is not ours to drop.
OUR_SLOT = "FROM pg_replication_slots WHERE slot_name = %s AND database = current_database()"


def keyed_tables() -> list[Table]:
    """Contract tables with a primary key: without one an update or a delete cannot be matched to a row."""
    return [t for t in TABLES.values() if t.primary_key]


def topic(table: Table, prefix: str) -> str:
    """Topic Debezium writes the table's changes to."""
    return f"{prefix}.{CONFIG['postgres']['schema']}.{table.name}"


def connector_config(tables: list[Table], prefix: str) -> dict[str, str]:
    schema = CONFIG["postgres"]["schema"]
    return {
        **DEBEZIUM,
        "topic.prefix": prefix,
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


def _running() -> bool:
    """Whether the connector and its task run; a failed one raises with its trace."""
    status = _api("GET", f"{CONNECTOR}/status")
    if not status:
        return False  # just created: the status comes a moment later
    parts = [status["connector"], *status["tasks"]]
    failed = [p.get("trace", "no trace") for p in parts if p["state"] == "FAILED"]
    if failed:
        raise RuntimeError(f"connector {CDC['connector_name']} failed: " + "\n".join(failed))
    return len(status["tasks"]) == 1 and all(p["state"] == "RUNNING" for p in parts)


def register_connector(tables: list[Table], prefix: str) -> str:
    """Create or update the connector and wait until it and its task run."""
    _api("PUT", f"{CONNECTOR}/config", connector_config(tables, prefix))
    _api("PUT", f"{CONNECTOR}/resume")
    # an unchanged config does not restart a task that failed earlier
    _api("POST", f"{CONNECTOR}/restart?includeTasks=true&onlyFailed=true")
    time.sleep(CDC["poll_interval_s"])  # until then the status can still be the one from before the restart
    _wait(_running, "connector and task are RUNNING")
    return "RUNNING"


def _current_prefix(tables: list[Table]) -> str | None:
    """Topic prefix of the stream that can continue. None: a part of it is gone, so changes were missed for good."""
    connector = _api("GET", CONNECTOR)
    if not connector:
        return None
    with pg.connect() as conn:
        # lost: the slot fell behind max_slot_wal_keep_size and Postgres removed the log it needs
        slot = conn.execute(f"SELECT 1 {OUR_SLOT} AND wal_status <> 'lost'", [DEBEZIUM["slot.name"]]).fetchone()
    prefix = connector["config"]["topic.prefix"]
    # The topics too: after a change of databases and back, the tables still read those of an earlier stream.
    return prefix if slot and ch.cdc_objects_exist(tables, {t.name: topic(t, prefix) for t in tables}) else None


def setup() -> dict:
    """Start the stream for all tables with a key; safe to repeat.

    A stream that cannot continue is removed and starts over with a snapshot: its ClickHouse tables could hold rows
    that were deleted in Postgres meanwhile. The connector goes first and ClickHouse waits for the topics: Connect then
    creates them with its own settings, and no event is lost, since a new consumer group reads from the beginning.
    Every snapshot gets topics of its own: Debezium has no offsets for them, and events that ClickHouse had not read
    from the old ones cannot bring deleted rows back. `just cdc-reset` frees the space of the old topics.
    """
    tables = keyed_tables()
    prefix = _current_prefix(tables)
    fresh = prefix is None
    if fresh:
        _api("DELETE", CONNECTOR)
        reset()
        prefix = f"{DEBEZIUM['topic.prefix']}_{time.time_ns()}"
    state = register_connector(tables, prefix)
    topics = {t.name: topic(t, prefix) for t in tables}

    def topics_exist() -> bool:
        used = _api("GET", f"{CONNECTOR}/topics") or {}
        return _running() and set(topics.values()) <= set(used.get(CDC["connector_name"], {}).get("topics", []))

    _wait(topics_exist, "every table has a topic (an empty Postgres table gets none: load the data first)")
    ch.create_cdc_objects(tables, topics)
    return {"connector": state, "tables": [t.name for t in tables], "new_snapshot": fresh}


def reset() -> None:
    """Remove everything the stream created in both databases; safe to repeat.

    Kafka Connect must not run the connector any more. `just cdc-reset` stops it first, also when it does not answer,
    and then removes the Redpanda volume with the topics and the connector's configuration.
    """
    tables, schema = keyed_tables(), CONFIG["postgres"]["schema"]
    slot, publication = DEBEZIUM["slot.name"], DEBEZIUM["publication.name"]
    with pg.connect() as conn:
        conn.autocommit = True  # no open transaction while waiting
        # before the first removal: a name may be taken by something that is not ours
        ch.check_cdc_objects_are_ours(tables)
        if conn.execute(
            "SELECT 1 FROM pg_publication_tables WHERE pubname = %s AND schemaname <> %s", [publication, schema]
        ).fetchone():
            raise RuntimeError(f"Postgres: публикацию {publication} создал не этот проект: в ней таблицы не из схемы {schema}")
        _wait(
            lambda: not conn.execute(f"SELECT 1 {OUR_SLOT} AND active", [slot]).fetchone(),
            f"replication slot {slot} is free; a Kafka Connect worker still reads it: run `just cdc-reset`",
        )
        dropped = conn.execute(f"SELECT pg_drop_replication_slot(slot_name) {OUR_SLOT}", [slot]).rowcount
        print(f"Слот репликации {slot}: {'удалён' if dropped else 'не найден'}")
        found = conn.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", [publication]).fetchone()
        conn.execute(f"DROP PUBLICATION IF EXISTS {pg.q(publication)}")
        print(f"Публикация {publication}: {'удалена' if found else 'не найдена'}")
    ch.drop_cdc_objects(tables)
    print(f"Объекты CDC в ClickHouse удалены, таблиц: {len(tables)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CDC Postgres → ClickHouse")
    parser.add_argument("command", choices=["setup", "reset"], help="setup — запустить поток, reset — удалить всё")
    if parser.parse_args().command == "setup":
        print(json.dumps(setup(), ensure_ascii=False))
    else:
        reset()
