"""Compare every stage of the ingest: CSV file, Postgres, ClickHouse raw tables, ClickHouse state from CDC.

python -m olist_dagster.verify   # exit code 1 if a table differs
"""

import csv
import io
import re
import string
import sys
import time
from contextlib import nullcontext

import psycopg
from clickhouse_connect.driver.exceptions import ClickHouseError

from olist_core import Table, csv_path
from olist_dagster import ch, pg
from olist_dagster.settings import CONFIG, TABLES, env, through_postgres

Counts = dict[str, int]
Result = dict[str, dict[str, Counts | None]]

# Blank = not empty and only ASCII whitespace (space, \t, \n, \r, \v, \f). NBSP is text: Unicode-aware
# functions disagree on it between Python and the databases, an explicit list of characters does not.
BLANK_CHARS = string.whitespace
QUOTED = re.compile(r'"((?:[^"]|"")*)"')  # a whole quoted field, with its doubled quotes
LABELS = {"rows": "строк", "null": "нет значения", "blank": "только пробелы"}


def _optional_text(table: Table) -> list[str]:
    return [c.name for c in table.columns if c.type == "string" and not c.required]


def _metrics(table: Table) -> list[str]:
    return ["rows", *(f"{name}:{kind}" for name in _optional_text(table) for kind in ("null", "blank"))]


def csv_counts(table: Table) -> Counts:
    """An empty field counts as NULL, and a quoted empty one as text, as COPY reads them."""
    header = [c.name for c in table.columns]
    positions = [(name, header.index(name)) for name in _optional_text(table)]
    counts = dict.fromkeys(_metrics(table), 0)
    with csv_path(env("OLIST_DATA_DIR"), table).open(newline="", encoding="utf-8-sig") as f:
        # the csv module does not tell the two apart; only the counts matter, so any text can stand for ""
        text = QUOTED.sub(lambda field: field[0] if field[1] else "-", f.read())
        reader = csv.reader(io.StringIO(text, newline=""))
        next(reader)
        for row in reader:
            counts["rows"] += 1
            for name, i in positions:
                if not row[i]:
                    counts[f"{name}:null"] += 1
                elif not row[i].strip(BLANK_CHARS):
                    counts[f"{name}:blank"] += 1
    return counts


def counts_sql(table: Table, source: str) -> str:
    """The same text runs in Postgres and ClickHouse; BLANK_CHARS go in as they are, so no escape rules apply."""
    parts = ["count(*)"]
    for name in map(pg.q, _optional_text(table)):
        parts.append(f"count(CASE WHEN {name} IS NULL THEN 1 END)")
        parts.append(f"count(CASE WHEN {name} <> '' AND trim(BOTH '{BLANK_CHARS}' FROM {name}) = '' THEN 1 END)")
    return f"SELECT {', '.join(parts)} FROM {source}"


def postgres_counts(conn: psycopg.Connection, table: Table) -> Counts:
    try:
        row = conn.execute(counts_sql(table, pg.q(table.name))).fetchone()
    except psycopg.errors.UndefinedTable:
        raise RuntimeError(f"в Postgres нет таблицы {table.name}: сначала загрузите в него CSV") from None
    return dict(zip(_metrics(table), row, strict=True))


def clickhouse_counts(client, table: Table, name: str, where: str = "") -> Counts:
    if not int(client.command(f"EXISTS TABLE {name}")):
        raise RuntimeError(f"в ClickHouse нет таблицы {name}: её создаёт загрузка сырых таблиц или настройка CDC")
    row = client.query(counts_sql(table, name + where)).result_rows[0]
    return dict(zip(_metrics(table), row, strict=True))


def _batch_stages(client) -> Result:
    """Every stage except CDC, which stays None; so does Postgres when the files go straight to ClickHouse."""
    result: Result = {}
    with pg.connect() if through_postgres() else nullcontext() as conn:
        for table in TABLES.values():
            result[table.name] = {
                "csv": csv_counts(table),
                "postgres": postgres_counts(conn, table) if conn else None,
                "raw": clickhouse_counts(client, table, f"`{env('OLIST_RAW_SCHEMA')}`.`{table.name}`"),
                "cdc": None,
            }
    return result


def _add_cdc(client, result: Result) -> None:
    for table in TABLES.values():
        if table.primary_key:
            name = ch.cdc_name("cdc", table.name)
            result[table.name]["cdc"] = clickhouse_counts(client, table, name, " FINAL WHERE _deleted = 0")


def differences(result: Result) -> list[str]:
    """One message per table whose stages differ, with the values of every stage."""
    messages = []
    for table, stages in result.items():
        present = {stage: counts for stage, counts in stages.items() if counts is not None}
        details = [
            f"{_label(metric)}: " + ", ".join(f"{stage} {counts[metric]}" for stage, counts in present.items())
            for metric in next(iter(present.values()))
            if len({counts[metric] for counts in present.values()}) > 1
        ]
        if details:
            messages.append(f"{table}: " + "; ".join(details))
    return messages


def wait_in_sync() -> tuple[list[str], Result]:
    """Poll CDC, which is asynchronous, until it catches up with Postgres or cdc.ready_timeout_s runs out.

    The other stages do not change by waiting: they are read once, and a difference between them is not waited for.
    """
    client = ch.client()
    result = _batch_stages(client)
    if not through_postgres():
        return differences(result), result
    deadline = time.monotonic() + CONFIG["cdc"]["ready_timeout_s"]
    while True:
        _add_cdc(client, result)
        behind = any(stages["cdc"] not in (None, stages["postgres"]) for stages in result.values())
        if not behind or time.monotonic() > deadline:
            return differences(result), result
        time.sleep(CONFIG["cdc"]["poll_interval_s"])


def _label(metric: str) -> str:
    column, _, kind = metric.rpartition(":")
    return f"{column}, {LABELS[kind]}" if column else LABELS[kind]


def _print_table(result: Result) -> None:
    stages = ["csv", "postgres", "raw", "cdc"]
    print(f"{'таблица':<44}" + "".join(f"{s:>10}" for s in stages))
    for table, by_stage in result.items():
        for metric in by_stage["csv"]:
            title = f"{table}, строк" if metric == "rows" else f"  {_label(metric)}"
            values = ("-" if by_stage[s] is None else by_stage[s][metric] for s in stages)
            print(f"{title:<44}" + "".join(f"{v:>10}" for v in values))
    if not through_postgres():
        print("«-»: упрощённый режим, данные идут из CSV прямо в ClickHouse")
    else:
        print("«-»: таблица без ключа в CDC не участвует")


def main() -> None:
    try:
        found, result = wait_in_sync()
    except (RuntimeError, ValueError, OSError, psycopg.Error, ClickHouseError) as error:
        sys.exit(f"ОШИБКА: сверка не выполнена: {error}")
    _print_table(result)
    if found:
        sys.exit("ОШИБКА: стадии расходятся\n" + "\n".join(f"  {message}" for message in found))
    print("OK: все стадии совпали")


if __name__ == "__main__":
    main()
