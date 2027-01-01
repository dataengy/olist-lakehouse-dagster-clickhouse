"""CDC demo: insert, update and delete one order in Postgres and watch each step arrive in ClickHouse.

    python -m olist_dagster.cdc_demo

The order comes from cdc.demo in config.yaml; the source has the same rows afterwards.
"""

import sys
import time
from collections.abc import Callable

import psycopg
from clickhouse_connect.driver.client import Client

from olist_core import Table
from olist_dagster import ch, pg
from olist_dagster.settings import CONFIG, TABLES


def check_row(table: Table, row: dict) -> None:
    """Raise when the configured row leaves a required column of the contract empty."""
    missing = [c.name for c in table.columns if c.required and row.get(c.name) in (None, "")]
    if missing:
        raise ValueError(
            f"config/config.yaml, cdc.demo.row: не заполнены обязательные колонки {table.name}: {', '.join(missing)}"
        )


def insert_sql(table: str, row: dict) -> str:
    columns = ", ".join(pg.q(c) for c in row)
    values = ", ".join(["%s"] * len(row))
    return f"INSERT INTO {pg.q(table)} ({columns}) VALUES ({values})"


def wait_for(check: Callable[[], tuple[bool, object]], what: str) -> object:
    """Poll `check` until its first item is true and return the second one; a timeout error shows it."""
    deadline = time.monotonic() + CONFIG["cdc"]["ready_timeout_s"]
    while True:
        done, seen = check()
        if done:
            return seen
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"CDC: не дождались за {CONFIG['cdc']['ready_timeout_s']} с: {what}; сейчас {seen}."
                " Проверьте, что коннектор Debezium работает."
            )
        time.sleep(CONFIG["cdc"]["poll_interval_s"])


def counts(conn: psycopg.Connection, clickhouse: Client) -> dict[str, int]:
    return {
        "postgres": conn.execute("SELECT count(*) FROM orders").fetchone()[0],
        "cdc": clickhouse.query(
            f"SELECT count() FROM {ch.cdc_name('cdc', 'orders')} FINAL WHERE _deleted = 0"
        ).result_rows[0][0],
    }


def arrived(clickhouse: Client, order_id: str, status: str | None, since: int) -> tuple[bool, dict]:
    """Whether the current status in ClickHouse is `status` (None: no such order), and what is there now.

    Only versions written from WAL position `since` on count: an earlier run leaves versions of the same
    order behind, and some of them may still be on their way.
    A background merge may already have dropped all versions but the last.
    """
    target, params = ch.cdc_name("cdc", "orders"), {"id": order_id, "since": since}
    current = clickhouse.query(
        f"SELECT order_status FROM {target} FINAL WHERE order_id = {{id:String}} AND _deleted = 0", parameters=params
    ).result_rows
    versions = clickhouse.query(
        f"SELECT order_status, _lsn, _deleted FROM {target}"
        " WHERE order_id = {id:String} AND _lsn >= {since:UInt64} ORDER BY _lsn",
        parameters=params,
    ).result_rows
    expected = [] if status is None else [(status,)]
    return bool(versions) and list(current) == expected, {"current": current, "versions": versions}


def main() -> None:
    demo = CONFIG["cdc"]["demo"]
    row, updated = demo["row"], demo["status_updated"]
    check_row(TABLES["orders"], row)
    order_id = row["order_id"]
    # the customer too: a real order with this id would stay, and the insert would fail on it
    delete, demo_order = "DELETE FROM orders WHERE order_id = %s AND customer_id = %s", [order_id, row["customer_id"]]
    steps = [
        ("Вставка", insert_sql("orders", row), list(row.values()), row["order_status"]),
        ("Изменение", "UPDATE orders SET order_status = %s WHERE order_id = %s", [updated, order_id], updated),
        ("Удаление", delete, demo_order, None),
    ]

    clickhouse = ch.client()
    if not clickhouse.command(f"EXISTS TABLE {ch.cdc_name('cdc', 'orders')}"):
        raise RuntimeError("В ClickHouse ещё нет таблиц CDC: сначала выполните `make materialize`")

    with pg.connect() as conn:
        conn.autocommit = True  # each step is its own transaction: CDC sees committed changes only
        conn.execute(delete, demo_order)  # left by an interrupted run

        def in_sync() -> tuple[bool, dict[str, int]]:
            rows = counts(conn, clickhouse)
            return rows["postgres"] == rows["cdc"], rows

        print("Жду, пока CDC догонит Postgres…", flush=True)
        before = wait_for(in_sync, "число заказов в ClickHouse сравняется с Postgres")
        print(f"Заказов до начала: {before['postgres']}", flush=True)

        # the same number that Debezium puts into _lsn
        since = conn.execute("SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint").fetchone()[0]
        try:
            for label, sql, params, status in steps:
                started = time.monotonic()
                conn.execute(sql, params)
                state = f"статус {status}" if status else "заказа нет"
                seen = wait_for(lambda: arrived(clickhouse, order_id, status, since), f"{label.lower()}, {state}")
                print(f"{label}: в ClickHouse {state}, через {time.monotonic() - started:.1f} с. Версии:")
                for version_status, lsn, deleted in seen["versions"]:
                    print(f"  _lsn={lsn} _deleted={deleted} order_status={version_status or '—'}", flush=True)
        finally:
            conn.execute(delete, demo_order)

        after = counts(conn, clickhouse)
    if after != before:
        raise RuntimeError(f"Число заказов изменилось: было {before}, стало {after}")
    print(f"Готово: все три шага дошли до ClickHouse, заказов снова {after['postgres']}")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError) as error:
        sys.exit(str(error))
