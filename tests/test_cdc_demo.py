"""The CDC demo against a fake source and a fake ClickHouse that gets the source's changes one poll later each."""

from types import SimpleNamespace

import pytest

from olist_dagster import cdc_demo
from olist_dagster.settings import CONFIG, TABLES

DEMO = CONFIG["cdc"]["demo"]
ORDER = DEMO["row"]["order_id"]
CREATED, UPDATED = DEMO["row"]["order_status"], DEMO["status_updated"]


class Source:
    """Postgres: the demo order's status, a WAL position and the changes not delivered yet."""

    def __init__(self):
        self.status, self.wal, self.pending, self.others = None, 100, [], 5

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, params=()):
        if "pg_current_wal_insert_lsn" in sql:
            return SimpleNamespace(fetchone=lambda: (self.wal,))
        if sql.startswith("SELECT count"):
            rows = self.others + (self.status is not None)
            return SimpleNamespace(fetchone=lambda: (rows,))
        if sql.startswith("DELETE"):
            assert list(params) == [ORDER, DEMO["row"]["customer_id"]]  # never a real order with the same id
            if self.status is not None:
                self.change(None)
        else:
            self.change(CREATED if sql.startswith("INSERT") else params[0])

    def change(self, status):
        self.status = status
        self.pending.append((status or "", self.wal, int(status is None)))
        self.wal += 10


class ClickHouse:
    def __init__(self, versions=(), exists=1):
        self.versions, self.exists, self.others = list(versions), exists, 5

    def command(self, _sql):
        return self.exists

    def query(self, sql, parameters=None):
        latest = max(self.versions, key=lambda v: v[1], default=("", 0, 1))
        current = [] if latest[2] else [(latest[0],)]
        if "count()" in sql:
            rows = [(self.others + len(current),)]
        elif "FINAL" in sql:
            rows = current
        else:
            rows = [v for v in self.versions if v[1] >= parameters["since"]]
        return SimpleNamespace(result_rows=rows)


@pytest.fixture(autouse=True)
def cdc_schema(monkeypatch):
    monkeypatch.setenv("OLIST_CDC_SCHEMA", "db")


@pytest.fixture
def run(monkeypatch):
    def _run(source, clickhouse, delivers=lambda version: True):
        clock = SimpleNamespace(now=0.0)

        def sleep(seconds):
            clock.now += seconds
            if source.pending and delivers(source.pending[0]):
                clickhouse.versions.append(source.pending.pop(0))

        monkeypatch.setattr(cdc_demo, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
        monkeypatch.setattr(cdc_demo.pg, "connect", lambda: source)
        monkeypatch.setattr(cdc_demo.ch, "client", lambda: clickhouse)
        cdc_demo.main()

    return _run


def test_insert_is_built_from_the_config_row():
    assert cdc_demo.insert_sql("orders", {"order_id": "x", "order_status": "y"}) == (
        'INSERT INTO "orders" ("order_id", "order_status") VALUES (%s, %s)'
    )


def test_config_row_fills_the_required_columns():
    cdc_demo.check_row(TABLES["orders"], DEMO["row"])
    with pytest.raises(ValueError, match="customer_id, order_status"):
        cdc_demo.check_row(TABLES["orders"], DEMO["row"] | {"customer_id": "", "order_status": None})


def test_each_step_is_shown_and_the_order_is_gone(run, capsys):
    source, clickhouse = Source(), ClickHouse()
    run(source, clickhouse)
    assert source.status is None
    assert [v[0] for v in clickhouse.versions] == [CREATED, UPDATED, ""]
    out = capsys.readouterr().out
    assert out.index("Вставка") < out.index("Изменение") < out.index("Удаление") < out.index("Готово")
    assert out.count(f"через {CONFIG['cdc']['poll_interval_s']:.1f} с") == 3  # one poll of lag for each step


@pytest.mark.parametrize(
    "old",
    [
        [(CREATED, 10, 0), (UPDATED, 20, 0), ("", 30, 1)],  # a finished run
        [(CREATED, 10, 0)],  # interrupted: its delete has not arrived
    ],
)
def test_versions_of_an_earlier_run_do_not_finish_a_step(old):
    clickhouse = ClickHouse(old)
    status = CREATED if len(old) == 1 else None
    assert not cdc_demo.arrived(clickhouse, ORDER, status, since=100)[0]


def test_leftovers_of_an_interrupted_run_are_removed_first(run):
    source, clickhouse = Source(), ClickHouse([(UPDATED, 10, 0)])
    source.status = UPDATED
    run(source, clickhouse)
    assert [(v[0], v[2]) for v in clickhouse.versions] == [
        (UPDATED, 0), ("", 1), (CREATED, 0), (UPDATED, 0), ("", 1),
    ]  # fmt: skip


def test_timeout_names_the_step_and_deletes_the_order(run):
    source = Source()
    with pytest.raises(RuntimeError, match=f"не дождались.*изменение, статус {UPDATED}"):
        run(source, ClickHouse(), delivers=lambda version: version[0] != UPDATED)
    assert source.status is None


def test_changed_row_count_is_an_error(run):
    source, clickhouse = Source(), ClickHouse()

    def another_order(version):
        source.others += version[2]  # appears together with the demo's delete
        return True

    with pytest.raises(RuntimeError, match="Число заказов изменилось"):
        run(source, clickhouse, delivers=another_order)


def test_missing_cdc_tables_point_to_materialize(run):
    source = Source()
    with pytest.raises(RuntimeError, match="make materialize"):
        run(source, ClickHouse(exists=0))
    assert not source.pending
