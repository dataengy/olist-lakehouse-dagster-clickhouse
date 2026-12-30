"""The CDC life cycle against a fake Kafka Connect and a fake Postgres catalog; no service needed."""

import io
import json
import urllib.error
from types import SimpleNamespace

import pytest

from olist_dagster import cdc
from olist_dagster.settings import CONFIG

NAME = CONFIG["cdc"]["connector_name"]
OLD_OFFSETS = [{"partition": {"server": "olist"}, "offset": {"lsn": 1}}]


class World:
    """Kafka Connect (as `urlopen`) and Postgres (as `connect`) with just the behaviour cdc.py relies on."""

    def __init__(self):
        self.up, self.config, self.state, self.trace = True, None, None, None
        self.offsets: list = []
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
        if (method, path) == ("POST", "/connectors"):
            self.config, self.state = body["config"], body["initial_state"]
            return {}
        action = path.removeprefix(f"/connectors/{NAME}").strip("/")
        if (method, action) == ("PUT", "config"):
            self.config, self.state = body, self.state or "RUNNING"
        elif self.config is None:
            self.fail(request, 404)
        elif (method, action) == ("GET", ""):
            return {"name": NAME}
        elif (method, action) == ("PUT", "resume"):
            self.state, self.slot, self.publication = "RUNNING", self.slot or {"active": True}, True
        elif (method, action) == ("GET", "status"):
            task = {"state": "FAILED", "trace": self.trace} if self.trace else {"state": self.state}
            return {"connector": {"state": self.state}, "tasks": [] if self.state == "STOPPED" else [task]}
        elif (method, action) == ("GET", "offsets"):
            return {"offsets": self.offsets}
        elif (method, action) == ("DELETE", "offsets"):
            assert self.state == "STOPPED"  # Connect refuses it otherwise
            self.offsets = []
        elif (method, action) == ("GET", "topics"):
            return {NAME: {"topics": [cdc.topic(t) for t in cdc.keyed_tables()]}}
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
        if "pg_drop_replication_slot" in sql:
            rows, self.slot = [1] if self.slot else [], None
        elif "AND active" in sql:
            rows = [1] if self.slot and self.slot["active"] else []
        elif "wal_status" in sql:
            rows = [1] if self.slot and not self.slot.get("lost") else []
        elif sql.startswith("DROP PUBLICATION"):
            self.publication = False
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
    monkeypatch.setattr(cdc.ch, "create_cdc_objects", lambda tables: world.clickhouse.append("create"))
    monkeypatch.setattr(cdc.ch, "drop_cdc_objects", lambda tables: world.clickhouse.append("drop"))
    return world


def test_only_tables_with_a_key_are_captured():
    names = [t.name for t in cdc.keyed_tables()]
    assert len(names) == 8 and "geolocation" not in names
    assert cdc.topic(cdc.keyed_tables()[0]) == "olist.olist.orders"


def test_connector_config_names_the_tables_and_holds_no_password(world, monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cret-value")
    world.busy = 2  # a rebalance is waited out
    assert cdc.register_connector(cdc.keyed_tables()) == "RUNNING"
    body = next(b for m, p, b in world.calls if m == "PUT" and p.endswith("/config"))
    assert body["table.include.list"].startswith("olist.orders,olist.order_items,")
    assert "geolocation" not in body["table.include.list"]
    assert body["database.password"] == "${env:POSTGRES_PASSWORD}"
    assert "s3cret-value" not in json.dumps(world.calls)


def test_failed_task_raises_with_its_trace(world):
    world.trace = "PSQLException: no such database"
    with pytest.raises(RuntimeError, match="PSQLException: no such database"):
        cdc.register_connector(cdc.keyed_tables())


def test_first_setup_and_a_repeated_one(world):
    assert cdc.setup()["new_snapshot"] is True
    assert world.clickhouse == ["drop", "create"]
    world.offsets = OLD_OFFSETS  # written by the running connector
    assert cdc.setup()["new_snapshot"] is False
    assert world.clickhouse == ["drop", "create", "create"]
    assert world.offsets == OLD_OFFSETS


@pytest.mark.parametrize("connector", [True, False])
@pytest.mark.parametrize("slot", [None, {"active": False, "lost": True}])
def test_offsets_without_a_usable_slot_do_not_suppress_the_snapshot(world, connector, slot):
    if connector:
        world.config, world.state = {}, "RUNNING"
    world.slot, world.offsets = slot, OLD_OFFSETS
    assert cdc.setup()["new_snapshot"] is True
    assert world.offsets == []
    assert world.slot == {"active": True}  # a new one
    assert world.clickhouse == ["drop", "create"]


def test_setup_needs_kafka_connect(world):
    world.up, world.slot = False, {"active": False}
    with pytest.raises(RuntimeError, match="does not answer"):
        cdc.setup()
    assert world.slot and not world.clickhouse  # nothing was removed


def test_reset_removes_everything_and_can_be_repeated(world, capsys):
    cdc.setup()
    capsys.readouterr()
    cdc.reset()
    assert (world.config, world.slot, world.publication, world.clickhouse[-1]) == (None, None, False, "drop")
    assert "не найден" not in capsys.readouterr().out
    cdc.reset()
    assert capsys.readouterr().out.count("не найден") == 3


def test_reset_without_kafka_connect_still_drops_the_slot(world, capsys):
    world.up, world.slot, world.publication = False, {"active": False}, True
    cdc.reset()
    assert (world.slot, world.publication, world.clickhouse) == (None, False, ["drop"])
    assert "cdc-reset" in capsys.readouterr().out


def test_reset_fails_while_an_unreachable_worker_holds_the_slot(world):
    world.up, world.slot = False, {"active": True}
    with pytest.raises(TimeoutError, match="olist_debezium"):
        cdc.reset()


def test_slot_moves_while_the_tables_are_quiet_and_lost_changes_stay_an_error():
    """Without the query the log of the whole Postgres server piles up behind the slot."""
    assert "pg_logical_emit_message" in cdc.DEBEZIUM["heartbeat.action.query"]
    assert int(cdc.DEBEZIUM["heartbeat.interval.ms"]) > 0
    assert cdc.DEBEZIUM["offset.mismatch.strategy"] == "trust_offset"
