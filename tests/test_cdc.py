"""The CDC life cycle against a fake Kafka Connect and a fake Postgres catalog; no service needed."""

import io
import json
import urllib.error
from types import SimpleNamespace

import pytest

from olist_dagster import cdc
from olist_dagster.settings import CONFIG

NAME = CONFIG["cdc"]["connector_name"]
OLD = {"topic.prefix": "olist_old"}


class World:
    """Kafka Connect (as `urlopen`) and Postgres (as `connect`) with just the behaviour cdc.py relies on."""

    def __init__(self):
        self.up, self.config, self.state, self.trace = True, None, None, None
        self.busy = 0  # answers with 409 before the next request succeeds
        self.slot: dict | None = None
        self.publication = False
        self.calls: list[tuple[str, str, dict | None]] = []

    def urlopen(self, request, timeout):
        assert timeout > 0
        method, path = request.method, request.selector.split("?")[0]
        body = json.loads(request.data) if request.data else None
        self.calls.append((method, path, body))
        if not self.up:
            raise urllib.error.URLError("Connection refused")
        if self.busy:
            self.busy -= 1
            self.fail(request, 409)
        return io.BytesIO(json.dumps(self.answer(request, method, path, body)).encode())

    @staticmethod
    def fail(request, code):
        raise urllib.error.HTTPError(request.full_url, code, "", {}, io.BytesIO(b"details"))

    def answer(self, request, method, path, body):
        action = path.removeprefix(f"/connectors/{NAME}").strip("/")
        if (method, action) == ("PUT", "config"):
            self.config, self.state = body, self.state or "RUNNING"
        elif self.config is None:
            self.fail(request, 404)
        elif (method, action) == ("GET", ""):
            return {"name": NAME, "config": self.config}
        elif (method, action) == ("PUT", "resume"):
            self.state, self.slot, self.publication = "RUNNING", self.slot or {"active": True}, True
        elif (method, action) == ("GET", "status"):
            task = {"state": "FAILED", "trace": self.trace} if self.trace else {"state": self.state}
            return {"connector": {"state": self.state}, "tasks": [task]}
        elif (method, action) == ("GET", "topics"):
            return {NAME: {"topics": [cdc.topic(t, self.config["topic.prefix"]) for t in cdc.keyed_tables()]}}
        elif (method, action) == ("DELETE", ""):
            self.config = self.state = None
            if self.slot:
                self.slot["active"] = False
        return {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, params=()):
        rows = []
        if "pg_replication_slots" in sql:
            assert "database = current_database()" in sql  # the names are common to the whole server
        if "pg_drop_replication_slot" in sql:
            rows, self.slot = [1] if self.slot else [], None
        elif "AND active" in sql:
            rows = [1] if self.slot and self.slot["active"] else []
        elif "wal_status" in sql:
            rows = [1] if self.slot and not self.slot.get("lost") else []
        elif sql.startswith("DROP PUBLICATION"):
            self.publication = False
        elif "pg_publication_tables" in sql:
            rows = [1] if self.publication == "foreign" else []
        elif "pg_publication" in sql:
            rows = [1] if self.publication else []
        else:
            raise AssertionError(sql)
        return SimpleNamespace(rowcount=len(rows), fetchone=lambda: rows[0] if rows else None)


@pytest.fixture
def world(monkeypatch):
    world = World()
    world.clickhouse = []
    monkeypatch.setenv("CONNECT_HOST", "connect.test")
    monkeypatch.setenv("CONNECT_PORT", "1")
    monkeypatch.setitem(cdc.CDC, "poll_interval_s", 0)
    monkeypatch.setitem(cdc.CDC, "ready_timeout_s", 0.05)
    monkeypatch.setattr("urllib.request.urlopen", world.urlopen)
    monkeypatch.setattr(cdc.pg, "connect", lambda: world)
    monkeypatch.setattr(cdc.ch, "create_cdc_objects", lambda tables, topics: world.clickhouse.append("create"))
    monkeypatch.setattr(cdc.ch, "cdc_objects_exist", lambda tables, topics: world.clickhouse[-1:] == ["create"])
    monkeypatch.setattr(cdc.ch, "check_cdc_objects_are_ours", lambda tables: None)
    monkeypatch.setattr(cdc.ch, "drop_cdc_objects", lambda tables: world.clickhouse.append("drop"))
    return world


def test_only_tables_with_a_key_are_captured():
    names = [t.name for t in cdc.keyed_tables()]
    assert len(names) == 8 and "geolocation" not in names
    assert cdc.topic(cdc.keyed_tables()[0], "olist_1") == "olist_1.olist.orders"


def test_connector_config_names_the_tables_and_holds_no_password(world, monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cret-value")
    world.busy = 2  # a rebalance is waited out
    assert cdc.register_connector(cdc.keyed_tables(), "olist_1") == "RUNNING"
    body = next(b for m, p, b in world.calls if m == "PUT" and p.endswith("/config"))
    assert body["table.include.list"].startswith("olist.orders,olist.order_items,")
    assert "geolocation" not in body["table.include.list"]
    assert body["database.password"] == "${env:POSTGRES_PASSWORD}"
    assert "s3cret-value" not in json.dumps(world.calls)


def test_failed_task_raises_with_its_trace(world):
    world.trace = "PSQLException: no such database"
    with pytest.raises(RuntimeError, match="PSQLException: no such database"):
        cdc.register_connector(cdc.keyed_tables(), "olist_1")


def test_first_setup_and_a_repeated_one(world):
    assert cdc.setup()["new_snapshot"] is True
    assert world.clickhouse == ["drop", "create"]
    prefix = world.config["topic.prefix"]
    assert cdc.setup()["new_snapshot"] is False
    assert world.clickhouse == ["drop", "create", "create"]
    assert world.config["topic.prefix"] == prefix


@pytest.mark.parametrize(
    ("connector", "slot", "clickhouse"),
    [
        (True, None, "create"),
        (True, {"active": False, "lost": True}, "create"),
        (False, {"active": False}, "create"),
        (True, {"active": True}, "drop"),  # only the ClickHouse tables are gone
    ],
)
def test_stream_with_a_lost_part_starts_over_with_topics_of_its_own(world, connector, slot, clickhouse):
    """In the old topics Debezium would skip the snapshot, and unread events would bring deleted rows back."""
    if connector:
        world.config, world.state = OLD, "RUNNING"
    world.slot, world.clickhouse = slot, [clickhouse]
    assert cdc.setup()["new_snapshot"] is True
    assert world.config["topic.prefix"] != OLD["topic.prefix"]
    assert world.slot == {"active": True}  # a new one
    assert world.clickhouse == [clickhouse, "drop", "create"]


def test_setup_needs_kafka_connect(world):
    world.up, world.slot = False, {"active": False}
    with pytest.raises(RuntimeError, match="does not answer"):
        cdc.setup()
    assert world.slot and not world.clickhouse  # nothing was removed


def test_reset_removes_everything_and_can_be_repeated(world, capsys):
    """`just cdc-reset` has stopped Kafka Connect by then."""
    world.up, world.slot, world.publication = False, {"active": False}, True
    cdc.reset()
    assert (world.slot, world.publication, world.clickhouse) == (None, False, ["drop"])
    assert "не найден" not in capsys.readouterr().out
    cdc.reset()
    assert capsys.readouterr().out.count("не найден") == 2


def test_reset_fails_while_a_worker_holds_the_slot(world):
    world.up, world.slot = False, {"active": True}
    with pytest.raises(TimeoutError, match="olist_debezium.*just cdc-reset"):
        cdc.reset()


def test_objects_of_others_stop_the_reset_before_it_removes_anything(world, monkeypatch):
    world.slot, world.publication = {"active": False}, "foreign"
    with pytest.raises(RuntimeError, match="olist_cdc"):
        cdc.setup()
    world.publication = True
    ddl = {"`c`.`cdc_orders`": "CREATE TABLE c.cdc_orders (`id` String)", "`c`.`kafka_orders`": "... `__lsn` UInt64"}
    monkeypatch.undo()
    monkeypatch.setattr(cdc.pg, "connect", lambda: world)
    monkeypatch.setattr(cdc.ch, "_cdc_found", lambda tables: ddl)
    with pytest.raises(RuntimeError, match="`c`.`cdc_orders` создал не этот проект"):
        cdc.reset()
    assert world.slot and world.publication and not world.clickhouse


def test_tables_that_read_the_topics_of_an_earlier_stream_do_not_count(monkeypatch):
    monkeypatch.setenv("OLIST_CDC_SCHEMA", "c")
    tables = cdc.keyed_tables()[:1]
    ddl = {cdc.ch.cdc_name(kind, "orders"): "kafka_topic_list = 'olist_1.olist.orders'" for kind in ("cdc", "kafka", "mv")}
    monkeypatch.setattr(cdc.ch, "_cdc_found", lambda tables: ddl)
    assert cdc.ch.cdc_objects_exist(tables, {"orders": "olist_1.olist.orders"})
    assert not cdc.ch.cdc_objects_exist(tables, {"orders": "olist_2.olist.orders"})
    ddl.popitem()
    assert not cdc.ch.cdc_objects_exist(tables, {"orders": "olist_1.olist.orders"})


def test_slot_moves_while_the_tables_are_quiet_and_lost_changes_stay_an_error():
    """Without the query the log of the whole Postgres server piles up behind the slot."""
    assert "pg_logical_emit_message" in cdc.DEBEZIUM["heartbeat.action.query"]
    assert int(cdc.DEBEZIUM["heartbeat.interval.ms"]) > 0
    assert cdc.DEBEZIUM["offset.mismatch.strategy"] == "trust_offset"
